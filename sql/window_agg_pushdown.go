package sql

import (
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"

	"treedb.dev/collections"
	"treedb.dev/internal/queryspill"
	"treedb.dev/query"
)

// Observability counters for CB1B-9 fused GroupRowSink -> Window Top-K paths.
var (
	windowAggTopKFusedHits    atomic.Int64
	windowAggTopKSpillEvents  atomic.Int64
	windowAggTopKSpillChunks  atomic.Int64
	windowAggTopKDeferredCTEs atomic.Int64
)

// tryEvalWindowOverNativeGroupBy splits a single-table SELECT that contains both
// GROUP BY / aggregates and window functions into:
//  1. A native columnar GROUP BY query (evalNativeSelect) honoring WHERE and
//     HAVING with zero raw-table loadCollectionToMemTable materialization.
//  2. Window evaluation (including rnHint Top-K via evalWindowTopK), final
//     SELECT projection, DISTINCT, ORDER BY, and LIMIT/OFFSET over the tiny
//     aggregated memTable.
//
// It returns (nil, false, nil) whenever the query shape is ineligible or the
// native compiler declines it, preserving full fallback compatibility.
func (ec *extendedExecCtx) tryEvalWindowOverNativeGroupBy(
	stmt *SelectStmt,
	preResolvedWhere Expr,
	preResolvedHaving Expr,
	rnHint *rowNumberTopKHint,
) (*memTable, bool, error) {
	if stmt == nil || ec == nil || ec.mgr == nil || ec.loadTable != nil {
		return nil, false, nil
	}
	if len(stmt.With) > 0 || stmt.setOp != nil || stmt.recursive != nil || stmt.Values != nil {
		return nil, false, nil
	}
	if stmt.From.TableFunc != nil || stmt.From.Lateral {
		return nil, false, nil
	}
	if stmt.Join != nil || len(stmt.ExtraJoins) > 0 || stmt.Unnest != nil {
		return nil, false, nil
	}

	// CB1B-9 (q047): derived-table From.Subquery wrapping a GROUP BY / aggregate
	// query under a bounded ROW_NUMBER/RANK/DENSE_RANK Top-K hint. Stream
	// inner grouped rows via query.GroupRowSink straight into the bounded Top-K
	// reducer with zero full memTable materialization of the inner subquery.
	if stmt.From.Subquery != nil {
		if rnHint == nil || rnHint.maxRN <= 0 {
			return nil, false, nil
		}
		if stmt.From.Subquery.With != nil || stmt.From.Subquery.setOp != nil || stmt.From.Subquery.recursive != nil || stmt.From.Subquery.Values != nil {
			return nil, false, nil
		}
		if !cb1b9IsGroupByOrAggStmt(stmt.From.Subquery) {
			return nil, false, nil
		}
		rnIdx, winExpr, ok := cb1b9MatchSimpleWindowSelect(stmt, rnHint)
		if !ok {
			return nil, false, nil
		}
		postFilter := stmt.Where
		if preResolvedWhere != nil {
			postFilter = preResolvedWhere
		}
		if cb1b9ExprHasSubquery(postFilter) || exprHasWindow(postFilter) || containsNonWindowAggregate(postFilter) {
			return nil, false, nil
		}
		return ec.cb1b9EvalNativeGroupByIntoTopK(
			stmt.From.Subquery,
			nil,
			nil,
			stmt.From.Alias,
			stmt.From.ColumnAliases,
			stmt,
			winExpr,
			rnIdx,
			rnHint,
			nil,
			postFilter,
		)
	}

	if stmt.From.Name == "" {
		return nil, false, nil
	}
	if _, isCTE := ec.ctes[stmt.From.Name]; isCTE {
		return nil, false, nil
	}

	// Must have at least one window expression in SELECT/ORDER BY, and none in
	// WHERE/GROUP BY/HAVING.
	hasWindow := false
	for _, item := range stmt.Select {
		if item.Star {
			return nil, false, nil
		}
		if exprHasWindow(item.Expr) {
			hasWindow = true
		}
	}
	if orderByHasWindow(stmt.OrderBy) {
		hasWindow = true
	}
	if !hasWindow {
		return nil, false, nil
	}
	if exprHasWindow(stmt.Where) || exprHasWindow(stmt.Having) {
		return nil, false, nil
	}
	for _, g := range stmt.GroupBy {
		if exprHasWindow(g) {
			return nil, false, nil
		}
	}

	// Must have GROUP BY, HAVING, or at least one non-window aggregate.
	hasAgg := len(stmt.GroupBy) > 0 || stmt.Having != nil
	if !hasAgg {
		for _, item := range stmt.Select {
			if containsNonWindowAggregate(item.Expr) {
				hasAgg = true
				break
			}
		}
	}
	if !hasAgg {
		for _, ob := range stmt.OrderBy {
			if containsNonWindowAggregate(ob.Expr) {
				hasAgg = true
				break
			}
		}
	}
	if !hasAgg {
		return nil, false, nil
	}

	whereExpr := stmt.Where
	if preResolvedWhere != nil {
		whereExpr = preResolvedWhere
	}
	havingExpr := stmt.Having
	if preResolvedHaving != nil {
		havingExpr = preResolvedHaving
	}
	needsSubqueryResolve := cb1b9ExprHasSubquery(whereExpr) || cb1b9ExprHasSubquery(havingExpr)
	for _, item := range stmt.Select {
		if cb1b9ExprHasSubquery(item.Expr) || exprHasAdvisoryLockFunc(item.Expr) {
			return nil, false, nil
		}
	}
	for _, g := range stmt.GroupBy {
		if cb1b9ExprHasSubquery(g) || exprHasAdvisoryLockFunc(g) {
			return nil, false, nil
		}
	}
	for _, ob := range stmt.OrderBy {
		if cb1b9ExprHasSubquery(ob.Expr) || exprHasAdvisoryLockFunc(ob.Expr) {
			return nil, false, nil
		}
	}

	selIsPart, pErr := selectInvolvesPartitionedParent(ec.mgr, stmt)
	if pErr != nil {
		return nil, false, pErr
	}
	if selIsPart {
		return nil, false, nil
	}

	col, err := ec.mgr.OpenCollection(stmt.From.Name)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	meta := col.Meta()
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled || meta.Options.DocumentFormat == collections.DocumentFormatBSON {
		return nil, false, nil
	}
	var (
		subqueryBudgetRestore bool
		savedBudgetUsed       int64
	)
	if needsSubqueryResolve {
		if ec.budget != nil {
			savedBudgetUsed = ec.budget.used
		}
		rw, rh, resOK, resErr := cb1b9ResolveSubqueriesForNative(ec, meta, stmt, preResolvedWhere, preResolvedHaving)
		if resErr != nil {
			return nil, false, resErr
		}
		if !resOK {
			return nil, false, nil
		}
		subqueryBudgetRestore = true
		whereExpr = rw
		havingExpr = rh
	}
	subqueryCommitted := false
	defer func() {
		if subqueryBudgetRestore && !subqueryCommitted && ec.budget != nil {
			ec.budget.used = savedBudgetUsed
		}
	}()
	schemaCols := collectionDeclaredColumnNames(meta)
	schemaColSet := make(map[string]bool, len(schemaCols))
	schemaColExact := make(map[string]bool, len(schemaCols))
	schemaColFoldCount := make(map[string]int, len(schemaCols))
	for _, cn := range schemaCols {
		schemaColSet[strings.ToLower(cn)] = true
		schemaColExact[cn] = true
		schemaColFoldCount[strings.ToLower(cn)]++
	}

	const synthCTEName = "__cb1b4_win_agg_src"
	if _, collides := ec.ctes[synthCTEName]; collides {
		return nil, false, nil
	}

	// Collect lowercased identifier heads referenced in HAVING so synthetic
	// __wg_N projection aliases can never capture a HAVING name reference.
	havingIdents := make(map[string]bool)
	if havingExpr != nil {
		_, _, _ = transformExpr(havingExpr, func(cur Expr) (Expr, bool, bool, error) {
			if id, ok := cur.(*IdentExpr); ok && len(id.Parts) > 0 {
				havingIdents[strings.ToLower(id.Parts[0])] = true
			}
			return cur, false, true, nil
		})
	}
	isInputColFold := func(low string) bool {
		return schemaColSet[low] || low == "_id" || low == "_doc"
	}

	// Build native GROUP BY SELECT list with collision-free synthetic aliases.
	type nativeSlot struct {
		expr  Expr
		alias string
	}
	var nativeSlots []nativeSlot
	var nativeSelect []SelectItem
	nextSlot := 0
	allocNativeSlot := func(e Expr) string {
		var alias string
		for {
			alias = fmt.Sprintf("__wg_%d", nextSlot)
			nextSlot++
			low := strings.ToLower(alias)
			if !havingIdents[low] && !isInputColFold(low) {
				break
			}
		}
		nativeSlots = append(nativeSlots, nativeSlot{expr: e, alias: alias})
		nativeSelect = append(nativeSelect, SelectItem{Expr: e, Alias: alias})
		return alias
	}
	findSlot := func(e Expr) (string, bool) {
		for _, sl := range nativeSlots {
			if reflect.DeepEqual(sl.expr, e) {
				return sl.alias, true
			}
		}
		return "", false
	}

	// Resolve GROUP BY expressions (supporting positional ints and exact
	// unambiguous SELECT aliases when not shadowed by a real table column).
	fromAlias := stmt.From.Alias
	if fromAlias == "" {
		fromAlias = stmt.From.Name
	}
	type colBinding struct {
		slot  string
		ambig bool
	}
	nativeGroupBy := make([]Expr, len(stmt.GroupBy))
	grpSlots := make([]nativeSlot, 0, len(stmt.GroupBy))
	grpByColExact := make(map[string]string, len(stmt.GroupBy))
	grpByColFold := make(map[string]colBinding, len(stmt.GroupBy))
	grpByAliasExact := make(map[string]string, len(stmt.GroupBy))
	grpByAliasExactAmbig := make(map[string]bool)
	matchesFromQualifier := func(q string) bool {
		return q == fromAlias
	}
	recordCol := func(id *IdentExpr, aliasName string) bool {
		if id == nil || len(id.Parts) == 0 {
			return true
		}
		if len(id.Parts) == 2 && !matchesFromQualifier(id.Parts[0]) {
			// Do not record JSON sub-paths (e.g. j.amount) as column bindings.
			return true
		}
		if len(id.Parts) > 2 {
			return true
		}
		leaf := id.Parts[len(id.Parts)-1]
		if prev, exists := grpByColExact[leaf]; exists && prev != aliasName {
			return false
		}
		grpByColExact[leaf] = aliasName
		low := strings.ToLower(leaf)
		if prev, exists := grpByColFold[low]; exists && prev.slot != aliasName {
			prev.ambig = true
			grpByColFold[low] = prev
		} else if !exists {
			grpByColFold[low] = colBinding{slot: aliasName}
		}
		return true
	}
	recordAlias := func(alias, slot string) {
		if prev, exists := grpByAliasExact[alias]; exists && prev != slot {
			grpByAliasExactAmbig[alias] = true
			return
		}
		grpByAliasExact[alias] = slot
	}
	isPartQuoted := func(id *IdentExpr, idx int) bool {
		return id != nil && idx >= 0 && idx < len(id.quotedParts) && id.quotedParts[idx]
	}
	lookupCol := func(name string, quoted bool) (string, bool) {
		if sl, ok := grpByColExact[name]; ok {
			return sl, true
		}
		// Never fold a quoted identifier (e.g. "K") onto a differently-cased
		// grouped column (k), never fold an exact ungrouped source column, and
		// never fold across multiple case-colliding source columns.
		if quoted || schemaColExact[name] {
			return "", false
		}
		low := strings.ToLower(name)
		if schemaColFoldCount[low] > 1 {
			return "", false
		}
		if b, ok := grpByColFold[low]; ok && !b.ambig {
			return b.slot, true
		}
		return "", false
	}
	for i, ge := range stmt.GroupBy {
		resolved := ge
		fromOrdinalOrAlias := false
		if lit, ok := ge.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
			pos := int(lit.Val.I64)
			if pos < 1 || pos > len(stmt.Select) {
				return nil, false, nil
			}
			target := stmt.Select[pos-1]
			if target.Star || exprHasWindow(target.Expr) || containsNonWindowAggregate(target.Expr) {
				return nil, false, nil
			}
			resolved = target.Expr
			fromOrdinalOrAlias = true
			// Never pass a resolved integer literal into native GROUP BY, where
			// the compiler would reinterpret it as a second SELECT-list ordinal.
			if rLit, isLit := resolved.(*LiteralExpr); isLit && rLit.Val.Kind == query.KindInt64 {
				return nil, false, nil
			}
			if target.Alias != "" {
				aliasName, exists := findSlot(resolved)
				if !exists {
					aliasName = allocNativeSlot(resolved)
				}
				// Only expose SELECT alias for bare lookup when it does not
				// shadow a real or implicit table column; never put aliases into grpByColExact.
				if !isInputColFold(strings.ToLower(target.Alias)) {
					recordAlias(target.Alias, aliasName)
				}
				grpSlots = append(grpSlots, nativeSlot{expr: resolved, alias: aliasName})
				nativeGroupBy[i] = resolved
				if id, ok := resolved.(*IdentExpr); ok {
					if !recordCol(id, aliasName) {
						return nil, false, nil
					}
				}
				continue
			}
		} else if id, ok := ge.(*IdentExpr); ok && len(id.Parts) == 1 {
			lower := strings.ToLower(id.Parts[0])
			if !isInputColFold(lower) {
				matchIdx := -1
				matchCount := 0
				for si, item := range stmt.Select {
					if item.Alias != "" && item.Alias == id.Parts[0] {
						matchIdx = si
						matchCount++
					}
				}
				if matchCount > 1 {
					return nil, false, nil
				}
				if matchCount == 1 {
					item := stmt.Select[matchIdx]
					if exprHasWindow(item.Expr) || containsNonWindowAggregate(item.Expr) {
						return nil, false, nil
					}
					resolved = item.Expr
					fromOrdinalOrAlias = true
					if rLit, isLit := resolved.(*LiteralExpr); isLit && rLit.Val.Kind == query.KindInt64 {
						return nil, false, nil
					}
					aliasName, exists := findSlot(resolved)
					if !exists {
						aliasName = allocNativeSlot(resolved)
					}
					recordAlias(item.Alias, aliasName)
					grpSlots = append(grpSlots, nativeSlot{expr: resolved, alias: aliasName})
					nativeGroupBy[i] = resolved
					continue
				}
			}
		}
		if fromOrdinalOrAlias {
			if rLit, isLit := resolved.(*LiteralExpr); isLit && rLit.Val.Kind == query.KindInt64 {
				return nil, false, nil
			}
		}
		aliasName, exists := findSlot(resolved)
		if !exists {
			aliasName = allocNativeSlot(resolved)
		}
		grpSlots = append(grpSlots, nativeSlot{expr: resolved, alias: aliasName})
		nativeGroupBy[i] = resolved
		if id, ok := resolved.(*IdentExpr); ok {
			if !recordCol(id, aliasName) {
				return nil, false, nil
			}
		}
	}

	// Build explicit SELECT alias maps:
	// - explicitSelAliases (lowercase -> exact) for conservative HAVING bail-out.
	// - exactSelAliasCounts (exact -> count) so ORDER BY never collides "Key" vs "key".
	explicitSelAliases := make(map[string]string, len(stmt.Select))
	exactSelAliasCounts := make(map[string]int, len(stmt.Select))
	for _, item := range stmt.Select {
		if item.Alias != "" {
			explicitSelAliases[strings.ToLower(item.Alias)] = item.Alias
			exactSelAliasCounts[item.Alias]++
		}
	}

	// Bail out if HAVING references an explicit SELECT alias (e.g. HAVING c > 1
	// where SELECT COUNT(*) AS c is renamed to __wg_N in nativeSelect).
	if havingExpr != nil && len(explicitSelAliases) > 0 {
		refsAlias := false
		_, _, _ = transformExpr(havingExpr, func(cur Expr) (Expr, bool, bool, error) {
			if refsAlias {
				return cur, false, false, nil
			}
			if id, ok := cur.(*IdentExpr); ok && len(id.Parts) == 1 {
				if _, isAlias := explicitSelAliases[strings.ToLower(id.Parts[0])]; isAlias {
					refsAlias = true
					return cur, false, false, nil
				}
			}
			return cur, false, true, nil
		})
		if refsAlias {
			return nil, false, nil
		}
	}

	var rewritePostGroup func(e Expr) (Expr, bool)
	rewritePostGroup = func(e Expr) (Expr, bool) {
		if e == nil {
			return nil, true
		}
		// Match an entire GROUP BY expression directly first.
		for _, gs := range grpSlots {
			if reflect.DeepEqual(gs.expr, e) {
				return &IdentExpr{Parts: []string{gs.alias}}, true
			}
		}
		switch n := e.(type) {
		case *LiteralExpr, *ParamExpr:
			return n, true
		case *IdentExpr:
			if len(n.Parts) == 1 {
				if sl, ok := lookupCol(n.Parts[0], isPartQuoted(n, 0)); ok {
					return &IdentExpr{Parts: []string{sl}}, true
				}
				if !isInputColFold(strings.ToLower(n.Parts[0])) {
					if grpByAliasExactAmbig[n.Parts[0]] {
						return nil, false
					}
					if sl, ok := grpByAliasExact[n.Parts[0]]; ok {
						return &IdentExpr{Parts: []string{sl}}, true
					}
				}
			} else if len(n.Parts) == 2 && matchesFromQualifier(n.Parts[0]) {
				// Qualified t.col only resolves against exact source qualifier and real GROUP BY columns.
				if sl, ok := lookupCol(n.Parts[1], isPartQuoted(n, 1)); ok {
					return &IdentExpr{Parts: []string{sl}}, true
				}
			}
			// Fail closed on ungrouped column references so the standard path
			// reports any grouping error or handles functional dependencies.
			return nil, false
		case *WindowExpr:
			if n.Func == nil || n.Over == nil {
				return nil, false
			}
			if n.Func.Distinct || len(n.Func.OrderBy) > 0 || len(n.Func.WithinGroup) > 0 {
				return nil, false
			}
			newArgs := make([]Expr, len(n.Func.Args))
			for i, a := range n.Func.Args {
				ra, ok := rewritePostGroup(a)
				if !ok {
					return nil, false
				}
				newArgs[i] = ra
			}
			newFunc := *n.Func
			newFunc.Args = newArgs

			newOver := *n.Over
			if len(n.Over.PartitionBy) > 0 {
				newPart := make([]Expr, len(n.Over.PartitionBy))
				for i, pe := range n.Over.PartitionBy {
					rp, ok := rewritePostGroup(pe)
					if !ok {
						return nil, false
					}
					newPart[i] = rp
				}
				newOver.PartitionBy = newPart
			}
			if len(n.Over.OrderBy) > 0 {
				newOB := make([]OrderByItem, len(n.Over.OrderBy))
				for i, ob := range n.Over.OrderBy {
					ro, ok := rewritePostGroup(ob.Expr)
					if !ok {
						return nil, false
					}
					newOB[i] = ob
					newOB[i].Expr = ro
				}
				newOver.OrderBy = newOB
			}
			if n.Over.Frame != nil {
				nf := *n.Over.Frame
				if nf.Start.Offset != nil {
					rs, ok := rewritePostGroup(nf.Start.Offset)
					if !ok {
						return nil, false
					}
					nf.Start.Offset = rs
				}
				if nf.End.Offset != nil {
					re, ok := rewritePostGroup(nf.End.Offset)
					if !ok {
						return nil, false
					}
					nf.End.Offset = re
				}
				newOver.Frame = &nf
			}
			return &WindowExpr{Func: &newFunc, Over: &newOver}, true
		case *FuncExpr:
			upper := strings.ToUpper(n.Name)
			// Fail closed on extended-only aggregates (and ordered-set / WITHIN GROUP
			// aggregates) that evalNativeSelect cannot compile directly.
			switch upper {
			case "JSONB_AGG", "JSON_AGG", "PERCENTILE_CONT", "PERCENTILE_DISC",
				"ARRAY_AGG", "STRING_AGG", "BOOL_AND", "BOOL_OR", "EVERY", "GROUP_CONCAT",
				"BIT_AND", "BIT_OR", "STDDEV", "STDDEV_POP", "STDDEV_SAMP",
				"VARIANCE", "VAR_POP", "VAR_SAMP":
				return nil, false
			}
			if len(n.WithinGroup) > 0 || len(n.OrderBy) > 0 {
				return nil, false
			}
			if isAggregateFuncName(upper) {
				sl, exists := findSlot(n)
				if !exists {
					sl = allocNativeSlot(n)
				}
				return &IdentExpr{Parts: []string{sl}}, true
			}
			if n.Distinct {
				return nil, false
			}
			newArgs := make([]Expr, len(n.Args))
			for i, a := range n.Args {
				ra, ok := rewritePostGroup(a)
				if !ok {
					return nil, false
				}
				newArgs[i] = ra
			}
			cp := *n
			cp.Args = newArgs
			return &cp, true
		case *BinaryExpr:
			l, lok := rewritePostGroup(n.Left)
			r, rok := rewritePostGroup(n.Right)
			if !lok || !rok {
				return nil, false
			}
			return &BinaryExpr{Op: n.Op, Left: l, Right: r}, true
		case *UnaryExpr:
			ch, ok := rewritePostGroup(n.Child)
			if !ok {
				return nil, false
			}
			return &UnaryExpr{Op: n.Op, Child: ch}, true
		case *CastExpr:
			ch, ok := rewritePostGroup(n.Expr)
			if !ok {
				return nil, false
			}
			return &CastExpr{Expr: ch, TargetType: n.TargetType}, true
		case *BetweenExpr:
			ch, ok1 := rewritePostGroup(n.Child)
			lo, ok2 := rewritePostGroup(n.Low)
			hi, ok3 := rewritePostGroup(n.High)
			if !ok1 || !ok2 || !ok3 {
				return nil, false
			}
			return &BetweenExpr{Child: ch, Low: lo, High: hi, Negated: n.Negated}, true
		case *InExpr:
			ch, ok := rewritePostGroup(n.Child)
			if !ok {
				return nil, false
			}
			list := make([]Expr, len(n.List))
			for i, item := range n.List {
				ri, ok := rewritePostGroup(item)
				if !ok {
					return nil, false
				}
				list[i] = ri
			}
			return &InExpr{Child: ch, List: list, Negated: n.Negated}, true
		case *LikeExpr:
			ch, ok1 := rewritePostGroup(n.Child)
			pat, ok2 := rewritePostGroup(n.Pattern)
			if !ok1 || !ok2 {
				return nil, false
			}
			return &LikeExpr{Child: ch, Pattern: pat, CaseInsensitive: n.CaseInsensitive, Negated: n.Negated}, true
		case *CaseExpr:
			op, ok := rewritePostGroup(n.Operand)
			if !ok {
				return nil, false
			}
			el, ok := rewritePostGroup(n.Else)
			if !ok {
				return nil, false
			}
			whens := make([]CaseWhen, len(n.Whens))
			for i, w := range n.Whens {
				c, ok1 := rewritePostGroup(w.Cond)
				r, ok2 := rewritePostGroup(w.Result)
				if !ok1 || !ok2 {
					return nil, false
				}
				whens[i] = CaseWhen{Cond: c, Result: r}
			}
			return &CaseExpr{Operand: op, Whens: whens, Else: el}, true
		case *ArrayExpr:
			elems := make([]Expr, len(n.Elements))
			for i, el := range n.Elements {
				rel, ok := rewritePostGroup(el)
				if !ok {
					return nil, false
				}
				elems[i] = rel
			}
			return &ArrayExpr{Elements: elems}, true
		case *SubscriptExpr:
			t, ok1 := rewritePostGroup(n.Target)
			idx, ok2 := rewritePostGroup(n.Index)
			if !ok1 || !ok2 {
				return nil, false
			}
			return &SubscriptExpr{Target: t, Index: idx}, true
		case *JSONPathExpr:
			t, ok := rewritePostGroup(n.Target)
			if !ok {
				return nil, false
			}
			return &JSONPathExpr{Target: t, Path: n.Path, AsText: n.AsText}, true
		default:
			return nil, false
		}
	}

	nameTbl := newMemTable(nil)
	outerSelect := make([]SelectItem, len(stmt.Select))
	for i, item := range stmt.Select {
		rewritten, ok := rewritePostGroup(item.Expr)
		if !ok {
			return nil, false, nil
		}
		alias := item.Alias
		if alias == "" {
			alias = nameTbl.defaultProjectionName(item.Expr, fmt.Sprintf("col%d", i))
		}
		outerSelect[i] = SelectItem{Expr: rewritten, Alias: alias}
	}

	outerOrderBy := make([]OrderByItem, len(stmt.OrderBy))
	for i, ob := range stmt.OrderBy {
		outerOrderBy[i] = ob
		if lit, ok := ob.Expr.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
			continue
		}
		if id, ok := ob.Expr.(*IdentExpr); ok && len(id.Parts) == 1 {
			if cnt := exactSelAliasCounts[id.Parts[0]]; cnt == 1 {
				// Preserve unambiguous exact explicit SELECT aliases without
				// case-folding collisions (e.g. "Key" vs "key").
				outerOrderBy[i].Expr = &IdentExpr{Parts: []string{id.Parts[0]}}
				continue
			} else if cnt > 1 {
				return nil, false, nil
			}
		}
		ro, ok := rewritePostGroup(ob.Expr)
		if !ok {
			return nil, false, nil
		}
		// Qualify rewritten synthetic source sort keys with synthCTEName so
		// evalSelectWithModeHint never rebinds them to a user output alias
		// (e.g. SELECT COUNT(*) AS __wg_0 ... ORDER BY t.k).
		isNativeAlias := func(name string) bool {
			for _, sl := range nativeSlots {
				if sl.alias == name {
					return true
				}
			}
			return false
		}
		ro, _, _ = transformExpr(ro, func(cur Expr) (Expr, bool, bool, error) {
			if id, isID := cur.(*IdentExpr); isID && len(id.Parts) == 1 && isNativeAlias(id.Parts[0]) {
				return &IdentExpr{Parts: []string{synthCTEName, id.Parts[0]}}, true, false, nil
			}
			return cur, false, true, nil
		})
		outerOrderBy[i].Expr = ro
	}

	if len(nativeSelect) == 0 {
		// Edge case: e.g. SELECT 1, ROW_NUMBER() OVER () FROM t HAVING ...
		// Fall back so we don't synthesize an empty projection list.
		return nil, false, nil
	}

	nativeStmt := &SelectStmt{
		From:    stmt.From,
		Select:  nativeSelect,
		Where:   whereExpr,
		GroupBy: nativeGroupBy,
		Having:  havingExpr,
	}
	if selectStmtNeedsExtended(nativeStmt) || selectHasMixedJSONWithLookup(nativeStmt, meta, nil) {
		return nil, false, nil
	}

	// CB1B-9: When a Top-K hint is active on a flat single-table GROUP BY +
	// window query, fuse native GROUP BY GroupRowSink straight into the bounded
	// Top-K reducer instead of materializing all groups into aggTbl.
	if rnHint != nil && rnHint.maxRN > 0 && !stmt.Distinct && stmt.Limit == nil && stmt.Offset == nil && len(stmt.OrderBy) == 0 {
		winProbe := &SelectStmt{
			From:   TableRef{Name: synthCTEName},
			Select: outerSelect,
		}
		if rnIdx, winExpr, ok := cb1b9MatchSimpleWindowSelect(winProbe, rnHint); ok {
			if fusedTbl, handled, fErr := ec.cb1b9EvalNativeGroupByIntoTopK(
				nativeStmt,
				whereExpr,
				havingExpr,
				synthCTEName,
				nil,
				winProbe,
				winExpr,
				rnIdx,
				rnHint,
				nil,
				nil,
			); fErr != nil {
				subqueryCommitted = true
				return nil, false, fErr
			} else if handled {
				subqueryCommitted = true
				return fusedTbl, true, nil
			}
		}
	}

	aggTbl, err := ec.evalNativeSelect(col, nativeStmt, meta.Options.RowSchema)
	if err != nil {
		if errors.Is(err, ErrUnsupportedSQL) || errors.Is(err, query.ErrUnsupportedPlan) {
			return nil, false, nil
		}
		subqueryCommitted = true
		return nil, false, err
	}
	subqueryCommitted = true

	// Validate OFFSET/LIMIT up front and apply them after outerStmt finishes
	// projecting all groups, so ungrouped pre-projection slicing in
	// sql/subquery.go never skips fallible/volatile grouped projections.
	postOffset := 0
	if stmt.Offset != nil {
		v, oErr := evalStaticParamExpr(stmt.Offset, ec.params)
		if oErr != nil || v.Kind != query.KindInt64 || v.I64 < 0 {
			return nil, false, nil
		}
		postOffset = int(v.I64)
	}
	hasPostLimit := false
	postLimit := 0
	if stmt.Limit != nil {
		v, lErr := evalStaticParamExpr(stmt.Limit, ec.params)
		if lErr != nil || v.Kind != query.KindInt64 || v.I64 < 0 {
			return nil, false, nil
		}
		hasPostLimit = true
		postLimit = int(v.I64)
	}

	// Execute window evaluation (including rnHint Top-K), projection, DISTINCT,
	// and ORDER BY against the small aggregated memTable without LIMIT/OFFSET.
	outerStmt := &SelectStmt{
		From:        TableRef{Name: synthCTEName},
		Select:      outerSelect,
		Distinct:    stmt.Distinct,
		OrderBy:     outerOrderBy,
		HasExtended: true,
	}
	if ec.ctes == nil {
		ec.ctes = make(map[string]*memTable, 1)
	}
	ec.ctes[synthCTEName] = aggTbl
	defer delete(ec.ctes, synthCTEName)

	res, err := ec.evalSelectWithModeHint(outerStmt, nil, false, rnHint)
	if err != nil {
		return nil, false, err
	}
	if postOffset >= len(res.rows) {
		res.rows = nil
	} else {
		rem := res.rows[postOffset:]
		if hasPostLimit && postLimit < len(rem) {
			rem = rem[:postLimit]
		}
		res.rows = rem
	}
	return res, true, nil
}

// --- CB1B-9: Fused GroupRowSink -> bounded Window Top-K engine ---

const cb1b9MaxSmallSemiJoinCTERows = 4096

func cb1b9ExprHasSubquery(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *SubqueryExpr, *ExistsExpr, *InSubqueryExpr,
		*resolvedInSubqueryExpr, *resolvedExistsExpr, *resolvedScalarAggSubqueryExpr:
		return true
	case *BinaryExpr:
		return cb1b9ExprHasSubquery(n.Left) || cb1b9ExprHasSubquery(n.Right)
	case *UnaryExpr:
		return cb1b9ExprHasSubquery(n.Child)
	case *BetweenExpr:
		return cb1b9ExprHasSubquery(n.Child) || cb1b9ExprHasSubquery(n.Low) || cb1b9ExprHasSubquery(n.High)
	case *InExpr:
		if cb1b9ExprHasSubquery(n.Child) {
			return true
		}
		for _, item := range n.List {
			if cb1b9ExprHasSubquery(item) {
				return true
			}
		}
		return false
	case *LikeExpr:
		return cb1b9ExprHasSubquery(n.Child) || cb1b9ExprHasSubquery(n.Pattern)
	case *CastExpr:
		return cb1b9ExprHasSubquery(n.Expr)
	case *JSONPathExpr:
		return cb1b9ExprHasSubquery(n.Target)
	case *SubscriptExpr:
		return cb1b9ExprHasSubquery(n.Target) || cb1b9ExprHasSubquery(n.Index)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if cb1b9ExprHasSubquery(el) {
				return true
			}
		}
		return false
	case *CaseExpr:
		if cb1b9ExprHasSubquery(n.Operand) || cb1b9ExprHasSubquery(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if cb1b9ExprHasSubquery(w.Cond) || cb1b9ExprHasSubquery(w.Result) {
				return true
			}
		}
		return false
	case *FuncExpr:
		for _, a := range n.Args {
			if cb1b9ExprHasSubquery(a) {
				return true
			}
		}
		for _, ob := range n.OrderBy {
			if cb1b9ExprHasSubquery(ob.Expr) {
				return true
			}
		}
		for _, ob := range n.WithinGroup {
			if cb1b9ExprHasSubquery(ob.Expr) {
				return true
			}
		}
		return false
	case *WindowExpr:
		if cb1b9ExprHasSubquery(n.Func) {
			return true
		}
		if n.Over != nil {
			for _, pe := range n.Over.PartitionBy {
				if cb1b9ExprHasSubquery(pe) {
					return true
				}
			}
			for _, ob := range n.Over.OrderBy {
				if cb1b9ExprHasSubquery(ob.Expr) {
					return true
				}
			}
			if n.Over.Frame != nil {
				if cb1b9ExprHasSubquery(n.Over.Frame.Start.Offset) || cb1b9ExprHasSubquery(n.Over.Frame.End.Offset) {
					return true
				}
			}
		}
		return false
	default:
		return false
	}
}

func cb1b9IsGroupByOrAggStmt(stmt *SelectStmt) bool {
	if stmt == nil {
		return false
	}
	if len(stmt.GroupBy) > 0 || stmt.Having != nil {
		return true
	}
	for _, item := range stmt.Select {
		if containsNonWindowAggregate(item.Expr) {
			return true
		}
	}
	return false
}

func cb1b9MatchSimpleWindowSelect(stmt *SelectStmt, rnHint *rowNumberTopKHint) (int, *WindowExpr, bool) {
	if stmt == nil || rnHint == nil || rnHint.maxRN <= 0 {
		return -1, nil, false
	}
	if len(stmt.With) > 0 || stmt.setOp != nil || stmt.recursive != nil || stmt.Values != nil {
		return -1, nil, false
	}
	if stmt.Join != nil || len(stmt.ExtraJoins) > 0 || stmt.Unnest != nil {
		return -1, nil, false
	}
	if stmt.Distinct || stmt.Limit != nil || stmt.Offset != nil || len(stmt.GroupBy) > 0 || stmt.Having != nil || len(stmt.OrderBy) > 0 {
		return -1, nil, false
	}
	rnIdx := -1
	var winExpr *WindowExpr
	for i, item := range stmt.Select {
		if item.Star || cb1b9ExprHasSubquery(item.Expr) || containsNonWindowAggregate(item.Expr) {
			return -1, nil, false
		}
		if we, isWin := item.Expr.(*WindowExpr); isWin {
			wk, matched := matchSimpleTopKWindow(we)
			if rnIdx >= 0 || !matched || wk != rnHint.kind {
				return -1, nil, false
			}
			rnIdx = i
			winExpr = we
			continue
		}
		if exprHasWindow(item.Expr) || !exprIsNonFallibleForTopK(item.Expr) {
			return -1, nil, false
		}
	}
	if rnIdx < 0 || winExpr == nil {
		return -1, nil, false
	}
	if rnHint.rnColIdx >= 0 && rnIdx != rnHint.rnColIdx {
		return -1, nil, false
	}
	return rnIdx, winExpr, true
}

func cb1b9InnerShapeEligible(stmt *SelectStmt) bool {
	if stmt == nil {
		return false
	}
	if len(stmt.With) > 0 || stmt.setOp != nil || stmt.recursive != nil || stmt.Values != nil {
		return false
	}
	if stmt.From.Name == "" || stmt.From.Subquery != nil || stmt.From.TableFunc != nil || stmt.From.Lateral {
		return false
	}
	if len(stmt.ExtraJoins) > 0 || stmt.Unnest != nil {
		return false
	}
	if stmt.Distinct || stmt.Limit != nil || stmt.Offset != nil || len(stmt.OrderBy) > 0 {
		return false
	}
	if !cb1b9IsGroupByOrAggStmt(stmt) {
		return false
	}
	if exprHasWindow(stmt.Where) || exprHasWindow(stmt.Having) {
		return false
	}
	for _, g := range stmt.GroupBy {
		if exprHasWindow(g) || cb1b9ExprHasSubquery(g) || exprHasAdvisoryLockFunc(g) {
			return false
		}
	}
	for _, item := range stmt.Select {
		if item.Star || exprHasWindow(item.Expr) || cb1b9ExprHasSubquery(item.Expr) || exprHasAdvisoryLockFunc(item.Expr) {
			return false
		}
	}
	if stmt.Join != nil {
		j := stmt.Join
		if j.Subquery != nil || j.TableFunc != nil || j.Lateral || j.IsRight || j.IsFull || j.IsCross || j.Kind != query.JoinInner {
			return false
		}
	}
	return true
}

type cb1b9JoinExtraCol struct {
	outColIdx int
	cteSlot   int
}

type cb1b9JoinExtraLookup struct {
	leftCol  string
	keyIsInt bool
	intMap   map[int64][]query.Value
	strMap   map[string][]query.Value
	extras   []cb1b9JoinExtraCol
}

func cb1b9CloneSelectForRewrite(src *SelectStmt) *SelectStmt {
	cp := *src
	cp.Select = append([]SelectItem(nil), src.Select...)
	cp.GroupBy = append([]Expr(nil), src.GroupBy...)
	cp.OrderBy = append([]OrderByItem(nil), src.OrderBy...)
	return &cp
}

func cb1b9PlainJoinKeyKind(meta collections.CollectionMeta, colName string, cteTbl *memTable, rightSlot int) (query.ValueKind, bool) {
	if meta.Options.RowSchema != nil {
		if colDef, ok := rowSchemaColumnByName(meta.Options.RowSchema, colName); ok && colDef.ArrayElementType == "" && !isUUIDDeclaredType(colDef.DeclaredType) {
			switch {
			case colDef.Type == collections.RowColInt64 && isPlainIntDeclaredType(colDef.DeclaredType):
				return query.KindInt64, true
			case colDef.Type == collections.RowColString && isPlainStringDeclaredType(colDef.DeclaredType):
				return query.KindString, true
			}
		}
		return 0, false
	}
	if meta.Options.DocumentConstraints != nil {
		if cc, _, ok := docConstraintsColumnByName(meta.Options.DocumentConstraints, colName); ok {
			colDef := cc.ToRowColumnDef()
			if colDef.ArrayElementType == "" && !isUUIDDeclaredType(colDef.DeclaredType) {
				switch {
				case colDef.Type == collections.RowColInt64 && isPlainIntDeclaredType(colDef.DeclaredType):
					return query.KindInt64, true
				case colDef.Type == collections.RowColString && isPlainStringDeclaredType(colDef.DeclaredType):
					return query.KindString, true
				}
			}
		}
		return 0, false
	}
	if layout, lErr := collections.ResolveTypedStorageLayout(meta); lErr == nil && layout.Enabled {
		for _, f := range layout.Fields {
			if f.Name != colName {
				continue
			}
			switch f.ValueType {
			case collections.ColumnStoreValueInt8, collections.ColumnStoreValueInt16,
				collections.ColumnStoreValueInt32, collections.ColumnStoreValueInt64:
				return query.KindInt64, true
			case collections.ColumnStoreValueString:
				if rightSlot >= len(cteTbl.scalarTypes) || isPlainStringDeclaredType(cteTbl.scalarTypes[rightSlot]) {
					return query.KindString, true
				}
			}
			break
		}
	}
	return 0, false
}

// cb1b9RewriteSmallCTEInnerJoinForGroupBy rewrites `FROM t INNER JOIN smallCTE ON
// t.k = smallCTE.k ... GROUP BY ...` into a native `WHERE t.k IN (...)` filter
// when smallCTE is already materialized, has <= cb1b9MaxSmallSemiJoinCTERows
// rows, and has strictly unique non-NULL join keys. It returns inBudget bytes
// charged to ec.budget so callers release them symmetrically on return.
func cb1b9RewriteSmallCTEInnerJoinForGroupBy(
	ec *extendedExecCtx,
	innerStmt *SelectStmt,
	meta collections.CollectionMeta,
	deferredCTEs map[string]*CTEDef,
) (rewritten *SelectStmt, extraLookup *cb1b9JoinExtraLookup, emptyJoin bool, inBudget int64, ok bool) {
	if innerStmt.Join == nil {
		return innerStmt, nil, false, 0, true
	}
	if len(innerStmt.ExtraJoins) > 0 || innerStmt.Unnest != nil {
		return nil, nil, false, 0, false
	}
	j := innerStmt.Join
	if j.Subquery != nil || j.TableFunc != nil || j.Lateral || j.IsRight || j.IsFull || j.IsCross || j.Kind != query.JoinInner {
		return nil, nil, false, 0, false
	}
	if len(j.ColumnAliases) > 0 {
		return nil, nil, false, 0, false
	}
	if deferredCTEs != nil {
		if _, isDef := deferredCTEs[j.Table]; isDef {
			return nil, nil, false, 0, false
		}
	}
	cteTbl, isCTE := ec.ctes[j.Table]
	if !isCTE || cteTbl == nil || len(cteTbl.rows) > cb1b9MaxSmallSemiJoinCTERows {
		return nil, nil, false, 0, false
	}
	// Preserve error ordering if inner WHERE contains a fallible expression.
	if innerStmt.Where != nil && !exprIsNonFallibleForTopK(innerStmt.Where) {
		return nil, nil, false, 0, false
	}

	var idA, idB *IdentExpr
	if j.OnExpr == nil {
		if j.leftIdent != nil && j.rightIdent != nil {
			idA, idB = j.leftIdent, j.rightIdent
		} else if j.LeftField != "" && j.RightField != "" {
			idA = &IdentExpr{Parts: strings.Split(j.LeftField, ".")}
			idB = &IdentExpr{Parts: strings.Split(j.RightField, ".")}
		}
	} else if bin, isBin := j.OnExpr.(*BinaryExpr); isBin && bin.Op == query.OpEq {
		l, lok := bin.Left.(*IdentExpr)
		r, rok := bin.Right.(*IdentExpr)
		if lok && rok {
			idA, idB = l, r
		}
	}
	if idA == nil || idB == nil {
		return nil, nil, false, 0, false
	}

	fromAlias := innerStmt.From.Alias
	if fromAlias == "" {
		fromAlias = innerStmt.From.Name
	}
	rightAlias := j.Alias
	if rightAlias == "" {
		rightAlias = j.Table
	}
	// Reject alias/name collision between left table and right CTE.
	if strings.EqualFold(fromAlias, rightAlias) || strings.EqualFold(fromAlias, j.Table) ||
		strings.EqualFold(innerStmt.From.Name, rightAlias) || strings.EqualFold(innerStmt.From.Name, j.Table) {
		return nil, nil, false, 0, false
	}

	resolvePair := func(leftID, rightID *IdentExpr) (leftCol, rightCol string, rightSlot int, matched bool) {
		if len(leftID.Parts) == 0 || len(leftID.Parts) > 2 || len(rightID.Parts) == 0 || len(rightID.Parts) > 2 {
			return "", "", -1, false
		}
		if len(leftID.Parts) == 2 && !sourceMatchesQualifier(leftID.Parts[0], fromAlias, innerStmt.From.Name) {
			return "", "", -1, false
		}
		if len(rightID.Parts) == 2 && !sourceMatchesQualifier(rightID.Parts[0], rightAlias, j.Table) {
			return "", "", -1, false
		}
		lc := leftID.Parts[len(leftID.Parts)-1]
		rc := rightID.Parts[len(rightID.Parts)-1]
		slot, found := cteTbl.colIndex[rc]
		if !found || slot < 0 {
			return "", "", -1, false
		}
		return lc, rc, slot, true
	}
	leftCol, rightCol, rightSlot, matched := resolvePair(idA, idB)
	if !matched {
		leftCol, rightCol, rightSlot, matched = resolvePair(idB, idA)
	}
	if !matched {
		return nil, nil, false, 0, false
	}
	wantKind, okKind := cb1b9PlainJoinKeyKind(meta, leftCol, cteTbl, rightSlot)
	if !okKind {
		return nil, nil, false, 0, false
	}
	if len(cteTbl.rows) == 0 {
		return nil, nil, true, 0, true
	}

	// Build uniqueness-checked key set (NULL/missing rows never match INNER JOIN).
	var (
		uniqInts []int64
		uniqStrs []string
		intMap   map[int64][]query.Value
		strMap   map[string][]query.Value
		extraB   int64
	)
	if wantKind == query.KindInt64 {
		intMap = make(map[int64][]query.Value, len(cteTbl.rows))
		for _, r := range cteTbl.rows {
			if rightSlot >= len(r) || r[rightSlot].IsNullOrMissing() {
				continue
			}
			v := r[rightSlot]
			if v.Kind != query.KindInt64 {
				return nil, nil, false, 0, false
			}
			if _, dup := intMap[v.I64]; dup {
				// Non-unique join key can multiply aggregates; fail closed.
				return nil, nil, false, 0, false
			}
			intMap[v.I64] = r
			uniqInts = append(uniqInts, v.I64)
		}
		if len(uniqInts) == 0 {
			return nil, nil, true, 0, true
		}
	} else {
		strMap = make(map[string][]query.Value, len(cteTbl.rows))
		for _, r := range cteTbl.rows {
			if rightSlot >= len(r) || r[rightSlot].IsNullOrMissing() {
				continue
			}
			v := r[rightSlot]
			if v.Kind != query.KindString {
				return nil, nil, false, 0, false
			}
			s := v.AsString()
			if _, dup := strMap[s]; dup {
				return nil, nil, false, 0, false
			}
			strMap[s] = r
			uniqStrs = append(uniqStrs, s)
			extraB += int64(len(s))
		}
		if len(uniqStrs) == 0 {
			return nil, nil, true, 0, true
		}
	}

	// Check every identifier referencing right CTE across WHERE, HAVING, GROUP BY, SELECT.
	leftSchemaCols := make(map[string]bool)
	for _, cn := range collectionDeclaredColumnNames(meta) {
		leftSchemaCols[cn] = true
		leftSchemaCols[strings.ToLower(cn)] = true
	}
	isRightRef := func(id *IdentExpr) (colName string, isRight bool, ambig bool) {
		if id == nil || len(id.Parts) == 0 {
			return "", false, false
		}
		if len(id.Parts) == 2 {
			if sourceMatchesQualifier(id.Parts[0], rightAlias, j.Table) {
				return id.Parts[1], true, false
			}
			return "", false, false
		}
		if len(id.Parts) == 1 {
			name := id.Parts[0]
			_, inRight := cteTbl.colIndex[name]
			inLeft := leftSchemaCols[name] || leftSchemaCols[strings.ToLower(name)]
			if inRight && inLeft {
				return "", false, name != leftCol && name != rightCol
			}
			if inRight && !inLeft {
				return name, true, false
			}
		}
		return "", false, false
	}

	// Fail closed on any right-CTE reference inside WHERE or HAVING (except join key -> leftCol).
	rewriteKeyOnly := func(e Expr) (Expr, bool) {
		if e == nil {
			return nil, true
		}
		fail := false
		out, _, err := transformExpr(e, func(cur Expr) (Expr, bool, bool, error) {
			if fail {
				return cur, false, false, nil
			}
			id, isID := cur.(*IdentExpr)
			if !isID {
				return cur, false, true, nil
			}
			rc, isR, ambig := isRightRef(id)
			if ambig {
				fail = true
				return cur, false, false, nil
			}
			if isR {
				if rc != rightCol {
					fail = true
					return cur, false, false, nil
				}
				return &IdentExpr{Parts: []string{fromAlias, leftCol}}, true, false, nil
			}
			return cur, false, true, nil
		})
		if err != nil || fail {
			return nil, false
		}
		return out, true
	}

	cp := cb1b9CloneSelectForRewrite(innerStmt)
	cp.Join = nil
	cp.HasExtended = false
	rwWhere, wOK := rewriteKeyOnly(cp.Where)
	if !wOK {
		return nil, nil, false, 0, false
	}
	rwHaving, hOK := rewriteKeyOnly(cp.Having)
	if !hOK {
		return nil, nil, false, 0, false
	}
	cp.Where = rwWhere
	cp.Having = rwHaving

	// Rewrite GROUP BY: join key -> leftCol; non-key right CTE columns are allowed
	// only when leftCol is also grouped (functional dependency preserves groups).
	leftKeyGrouped := false
	for _, ge := range cp.GroupBy {
		if id, isID := ge.(*IdentExpr); isID {
			if len(id.Parts) == 1 && (id.Parts[0] == leftCol || id.Parts[0] == rightCol) {
				leftKeyGrouped = true
			} else if len(id.Parts) == 2 && sourceMatchesQualifier(id.Parts[0], fromAlias, innerStmt.From.Name) && id.Parts[1] == leftCol {
				leftKeyGrouped = true
			} else if len(id.Parts) == 2 && sourceMatchesQualifier(id.Parts[0], rightAlias, j.Table) && id.Parts[1] == rightCol {
				leftKeyGrouped = true
			}
		}
	}
	newGroupBy := make([]Expr, 0, len(cp.GroupBy))
	for _, ge := range cp.GroupBy {
		if id, isID := ge.(*IdentExpr); isID {
			rc, isR, ambig := isRightRef(id)
			if ambig {
				return nil, nil, false, 0, false
			}
			if isR {
				if rc == rightCol {
					newGroupBy = append(newGroupBy, &IdentExpr{Parts: []string{fromAlias, leftCol}})
					continue
				}
				if !leftKeyGrouped {
					return nil, nil, false, 0, false
				}
				if _, found := cteTbl.colIndex[rc]; !found {
					return nil, nil, false, 0, false
				}
				// Functional dependency: rightCol -> rc, already grouped by leftCol.
				continue
			}
		}
		rge, gOK := rewriteKeyOnly(ge)
		if !gOK {
			return nil, nil, false, 0, false
		}
		newGroupBy = append(newGroupBy, rge)
	}
	cp.GroupBy = newGroupBy

	// Rewrite SELECT: join key -> leftCol; bare non-key right CTE columns become
	// extra lookup slots populated from the unique small-CTE map in GroupRowSink.
	var extras []cb1b9JoinExtraCol
	keyOutIdx := -1
	for i, item := range cp.Select {
		if id, isID := item.Expr.(*IdentExpr); isID {
			rc, isR, ambig := isRightRef(id)
			if ambig {
				return nil, nil, false, 0, false
			}
			if isR {
				if rc == rightCol {
					// Preserve original exposed column name when replacing an
					// unaliased right-CTE key projection with leftCol so it
					// cannot collide with an aggregate alias matching leftCol.
					if cp.Select[i].Alias == "" {
						cp.Select[i].Alias = rc
					}
					cp.Select[i].Expr = &IdentExpr{Parts: []string{fromAlias, leftCol}}
					if keyOutIdx < 0 {
						keyOutIdx = i
					}
					continue
				}
				if !leftKeyGrouped {
					return nil, nil, false, 0, false
				}
				slot, found := cteTbl.colIndex[rc]
				if !found {
					return nil, nil, false, 0, false
				}
				extras = append(extras, cb1b9JoinExtraCol{outColIdx: i, cteSlot: slot})
				// Preserve original exposed column name when replacing placeholder expr.
				if cp.Select[i].Alias == "" {
					cp.Select[i].Alias = rc
				}
				// Project leftCol temporarily as placeholder so native SELECT has exact arity.
				cp.Select[i].Expr = &IdentExpr{Parts: []string{fromAlias, leftCol}}
				continue
			}
			// Track if leftCol is already directly projected.
			if len(id.Parts) == 1 && id.Parts[0] == leftCol && keyOutIdx < 0 {
				keyOutIdx = i
			} else if len(id.Parts) == 2 && sourceMatchesQualifier(id.Parts[0], fromAlias, innerStmt.From.Name) && id.Parts[1] == leftCol && keyOutIdx < 0 {
				keyOutIdx = i
			}
		}
		re, sOK := rewriteKeyOnly(item.Expr)
		if !sOK {
			return nil, nil, false, 0, false
		}
		cp.Select[i].Expr = re
	}

	if len(extras) > 0 {
		if keyOutIdx < 0 {
			return nil, nil, false, 0, false
		}
		extraLookup = &cb1b9JoinExtraLookup{
			leftCol:  leftCol,
			keyIsInt: wantKind == query.KindInt64,
			intMap:   intMap,
			strMap:   strMap,
			extras:   extras,
		}
	}

	// Build IN predicate and charge ec.budget symmetrically.
	var list []Expr
	var charge int64
	if wantKind == query.KindInt64 {
		charge = int64(len(uniqInts))*96 + 64
		if err := ec.budget.addBytes(charge); err != nil {
			ec.budget.releaseBytes(charge)
			return nil, nil, false, 0, false
		}
		lits := make([]LiteralExpr, len(uniqInts))
		list = make([]Expr, len(uniqInts))
		for i, v := range uniqInts {
			lits[i].Val = query.Int64Value(v)
			list[i] = &lits[i]
		}
	} else {
		charge = int64(len(uniqStrs))*96 + extraB + 64
		if err := ec.budget.addBytes(charge); err != nil {
			ec.budget.releaseBytes(charge)
			return nil, nil, false, 0, false
		}
		lits := make([]LiteralExpr, len(uniqStrs))
		list = make([]Expr, len(uniqStrs))
		for i, s := range uniqStrs {
			lits[i].Val = query.StringValue(s)
			list[i] = &lits[i]
		}
	}
	inExpr := &InExpr{Child: &IdentExpr{Parts: []string{fromAlias, leftCol}}, List: list}
	if cp.Where != nil {
		cp.Where = &BinaryExpr{Op: query.OpAnd, Left: cp.Where, Right: inExpr}
	} else {
		cp.Where = inExpr
	}
	return cp, extraLookup, false, charge, true
}

// cb1b9ResolveSubqueriesForNative resolves uncorrelated WHERE / HAVING
// subqueries (e.g., q034's `URLRegionID IN (SELECT ... FROM regions)` and q047's
// `OS IN (SELECT ... LIMIT 5)`) without eagerly executing evalNativeSelect.
func cb1b9ResolveSubqueriesForNative(
	ec *extendedExecCtx,
	meta collections.CollectionMeta,
	stmt *SelectStmt,
	preWhere Expr,
	preHaving Expr,
) (resolvedWhere Expr, resolvedHaving Expr, ok bool, err error) {
	resolvedWhere = stmt.Where
	if preWhere != nil {
		resolvedWhere = preWhere
	}
	resolvedHaving = stmt.Having
	if preHaving != nil {
		resolvedHaving = preHaving
	}
	hasW := cb1b9ExprHasSubquery(resolvedWhere)
	hasH := cb1b9ExprHasSubquery(resolvedHaving)
	if !hasW && !hasH {
		return resolvedWhere, resolvedHaving, true, nil
	}
	schemaCols := collectionDeclaredColumnNames(meta)
	if len(schemaCols) == 0 {
		return nil, nil, false, nil
	}
	primaryAlias := stmt.From.Alias
	if primaryAlias == "" {
		primaryAlias = stmt.From.Name
	}
	if exprHasRootJSONExtract(resolvedWhere, primaryAlias, stmt.From.Name) ||
		exprHasRootJSONExtract(resolvedHaving, primaryAlias, stmt.From.Name) {
		return nil, nil, false, nil
	}
	curScope := &outerScope{
		aliases: make(map[string]bool, 4),
		columns: make(map[string]bool, len(schemaCols)+2),
	}
	registerScopeSourceAlias(curScope.aliases, stmt.From.Name, primaryAlias)
	curScope.columns["_id"] = true
	curScope.columns["_doc"] = true
	for _, cn := range schemaCols {
		curScope.columns[cn] = true
	}
	outerUUIDCol := cb1b5BuildOuterUUIDCol(meta, stmt.From.Name, primaryAlias)
	savedUsed := int64(0)
	if ec.budget != nil {
		savedUsed = ec.budget.used
	}
	restoreBudget := func() {
		if ec.budget != nil {
			ec.budget.used = savedUsed
		}
	}
	if hasW {
		if _, okW := exprHasNativeWhereSubqueryCandidates(resolvedWhere); !okW {
			return nil, nil, false, nil
		}
		sup, sErr := ec.exprHasSupportedNativeWhereSubqueries(resolvedWhere, curScope)
		if sErr != nil {
			return nil, nil, false, sErr
		}
		if !sup {
			return nil, nil, false, nil
		}
		rw, rErr := ec.resolveWhereSubqueriesForNative(resolvedWhere, curScope, outerUUIDCol)
		if rErr != nil {
			if isFatalNativeScalarSubqueryErr(rErr) {
				return nil, nil, false, rErr
			}
			restoreBudget()
			return nil, nil, false, nil
		}
		resolvedWhere = rw
	}
	if hasH {
		if _, okH := exprHasNativeScalarSubqueryCandidates(resolvedHaving); !okH {
			return nil, nil, false, nil
		}
		sup, sErr := ec.exprHasSupportedNativeScalarSubqueries(resolvedHaving, curScope)
		if sErr != nil {
			return nil, nil, false, sErr
		}
		if !sup {
			restoreBudget()
			return nil, nil, false, nil
		}
		rh, rErr := ec.resolveScalarSubqueriesForNative(resolvedHaving)
		if rErr != nil {
			if isFatalNativeScalarSubqueryErr(rErr) {
				return nil, nil, false, rErr
			}
			restoreBudget()
			return nil, nil, false, nil
		}
		resolvedHaving = rh
	}
	if exprHasCustomNode(resolvedWhere) || exprNeedsExtended(resolvedWhere) || exprNeedsExtended(resolvedHaving) {
		restoreBudget()
		return nil, nil, false, nil
	}
	return resolvedWhere, resolvedHaving, true, nil
}

// cb1b9EvalNativeGroupByIntoTopK streams innerStmt's native columnar GROUP BY
// directly through query.GroupRowSink into a bounded per-partition Top-K
// reducer (ROW_NUMBER / RANK / DENSE_RANK), spilling to internal/queryspill.Store
// if partition state approaches ec.budget.limit.
func (ec *extendedExecCtx) cb1b9EvalNativeGroupByIntoTopK(
	innerStmt *SelectStmt,
	preInnerWhere Expr,
	preInnerHaving Expr,
	innerAlias string,
	innerCTERename []string,
	winStmt *SelectStmt,
	winExpr *WindowExpr,
	rnIdx int,
	rnHint *rowNumberTopKHint,
	deferredCTEs map[string]*CTEDef,
	postFilter Expr,
) (*memTable, bool, error) {
	if ec == nil || ec.mgr == nil || ec.loadTable != nil || innerStmt == nil || winStmt == nil || winExpr == nil || rnHint == nil || rnHint.maxRN <= 0 {
		return nil, false, nil
	}
	if ec.opts.MaxResultBytes > 0 {
		return nil, false, nil
	}
	if !cb1b9InnerShapeEligible(innerStmt) {
		return nil, false, nil
	}
	if _, isCTE := ec.ctes[innerStmt.From.Name]; isCTE {
		return nil, false, nil
	}
	if deferredCTEs != nil {
		if _, isDef := deferredCTEs[innerStmt.From.Name]; isDef {
			return nil, false, nil
		}
	}

	selIsPart, pErr := selectInvolvesPartitionedParent(ec.mgr, innerStmt)
	if pErr != nil {
		return nil, false, pErr
	}
	if selIsPart {
		return nil, false, nil
	}

	col, err := ec.mgr.OpenCollection(innerStmt.From.Name)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	meta := col.Meta()
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled || meta.Options.DocumentFormat == collections.DocumentFormatBSON {
		return nil, false, nil
	}

	// Track whether we mutated innerStmt via join rewrite so we restore budget cleanly.
	nativeStmt := innerStmt
	var extraLookup *cb1b9JoinExtraLookup
	var joinKeyOutIdx int = -1
	if innerStmt.Join != nil {
		var (
			emptyJoin bool
			inCharge  int64
			jOK       bool
		)
		nativeStmt, extraLookup, emptyJoin, inCharge, jOK = cb1b9RewriteSmallCTEInnerJoinForGroupBy(ec, innerStmt, meta, deferredCTEs)
		if !jOK {
			return nil, false, nil
		}
		if inCharge > 0 {
			defer ec.budget.releaseBytes(inCharge)
		}
		if emptyJoin {
			// Decline the empty-join shortcut so the standard executor runs full
			// schema/column-count, HAVING subquery, and ungrouped aggregate validation.
			return nil, false, nil
		}
		// Locate the projected join key column index when extraLookup is active.
		if extraLookup != nil {
			targetCol := extraLookup.leftCol
			for i, item := range nativeStmt.Select {
				isExtra := false
				for _, ex := range extraLookup.extras {
					if ex.outColIdx == i {
						isExtra = true
						break
					}
				}
				if isExtra {
					continue
				}
				if id, isID := item.Expr.(*IdentExpr); isID && len(id.Parts) > 0 && id.Parts[len(id.Parts)-1] == targetCol {
					joinKeyOutIdx = i
					break
				}
			}
			if joinKeyOutIdx < 0 {
				return nil, false, nil
			}
		}
	}

	// Resolve uncorrelated WHERE / HAVING subqueries (q034, q047) without
	// invoking evalNativeSelect. Track only the delta charged by subquery
	// resolution so declining later releases it without double-releasing inCharge.
	beforeSubqUsed := int64(0)
	if ec.budget != nil {
		beforeSubqUsed = ec.budget.used
	}
	rw, rh, resOK, resErr := cb1b9ResolveSubqueriesForNative(ec, meta, nativeStmt, preInnerWhere, preInnerHaving)
	if resErr != nil {
		return nil, false, resErr
	}
	if !resOK {
		if ec.budget != nil && ec.budget.used > beforeSubqUsed {
			ec.budget.releaseBytes(ec.budget.used - beforeSubqUsed)
		}
		return nil, false, nil
	}
	subqCharged := int64(0)
	if ec.budget != nil && ec.budget.used > beforeSubqUsed {
		subqCharged = ec.budget.used - beforeSubqUsed
	}
	subqCommitted := false
	defer func() {
		if subqCharged > 0 && !subqCommitted && ec.budget != nil {
			ec.budget.releaseBytes(subqCharged)
		}
	}()
	if rw != nativeStmt.Where || rh != nativeStmt.Having || nativeStmt.HasExtended {
		cp := *nativeStmt
		cp.Where = rw
		cp.Having = rh
		cp.HasExtended = false
		nativeStmt = &cp
	}

	if selectStmtNeedsExtended(nativeStmt) || selectHasMixedJSONWithLookup(nativeStmt, meta, nil) {
		return nil, false, nil
	}

	probeOpts := ec.opts
	if ec.budget != nil && ec.budget.limit > 0 {
		rem := ec.budget.limit - ec.budget.used
		if rem <= 0 {
			subqCommitted = true
			return nil, true, fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, ec.budget.used, ec.budget.limit)
		}
		probeOpts.MaxMemoryBytes = rem
	}
	if !selectStmtReferencesIDOrDoc(nativeStmt) {
		probeOpts.OmitRowID = true
		probeOpts.SkipOrderByDocIDTieBreak = true
	}

	var (
		sinkRows atomic.Int64
		sinkErr  error
		feedFn   func([]query.Value) error
	)
	probeOpts.GroupRowSink = func(r query.Row) error {
		if sinkErr != nil {
			return sinkErr
		}
		if err := ec.ctx.Err(); err != nil {
			sinkErr = err
			return err
		}
		sinkRows.Add(1)
		if err := feedFn(r.Values); err != nil {
			sinkErr = err
			return err
		}
		return nil
	}

	cs, err := compileSelectWithContext(ec.ctx, col, ec.mgr, nativeStmt, ec.params, probeOpts, DatabaseNameFromContext(ec.ctx))
	if err != nil {
		if errors.Is(err, ErrUnsupportedSQL) || errors.Is(err, query.ErrUnsupportedPlan) {
			return nil, false, nil
		}
		return nil, false, err
	}

	innerCols := cs.Columns
	if len(innerCols) == 0 {
		innerCols = cs.Plan.OutputColumns()
	}
	innerSchema := newMemTable(innerCols)
	innerSchema.asPGArrayCols = cs.AsPGArrayCols
	innerSchema.asJSONBCols = cs.AsJSONBCols
	innerSchema.decodedJSONCols = cs.DecodedJSONCols
	if len(cs.DocBackedCols) > 0 {
		innerSchema.docBackedCols = cs.DocBackedCols
	} else {
		innerSchema.markNativeProjectionDocBackedCols(nativeStmt)
	}
	innerSchema.markNativeProjectionScalarTypes(nativeStmt, meta.Options.RowSchema)
	if len(innerCTERename) > 0 {
		if len(innerCTERename) != len(innerSchema.columns) {
			return nil, false, nil
		}
		renamed := newMemTable(innerCTERename)
		renamed.inheritColumnMetadata(innerSchema)
		innerSchema = renamed
	} else {
		innerSchema = normalizeDerivedMemTable(innerSchema, nativeStmt)
	}
	// If extraLookup replaces projected columns with values from the small CTE,
	// clear stale placeholder scalar/type flags for those slots.
	if extraLookup != nil && innerStmt.Join != nil {
		if cteTbl := ec.ctes[innerStmt.Join.Table]; cteTbl != nil {
			for _, ex := range extraLookup.extras {
				if ex.outColIdx >= 0 && ex.outColIdx < len(innerSchema.columns) {
					if ex.cteSlot >= 0 && ex.cteSlot < len(cteTbl.scalarTypes) {
						setMemScalarType(&innerSchema.scalarTypes, ex.outColIdx, cteTbl.scalarTypes[ex.cteSlot])
					}
					if ex.cteSlot >= 0 && ex.cteSlot < len(cteTbl.dbTypes) {
						setMemScalarType(&innerSchema.dbTypes, ex.outColIdx, cteTbl.dbTypes[ex.cteSlot])
					}
				}
			}
		}
	}
	innerSchema = innerSchema.cloneWithAlias(innerAlias, "")
	innerSchema.databaseName = DatabaseNameFromContext(ec.ctx)
	innerSchema.catalogCtx = ec.ctx
	innerSchema.sessionLookup = SessionParamLookupFromContext(ec.ctx)

	var postFilterCE *compiledMemExpr
	if postFilter != nil {
		postFilterCE, err = compileMemExpr(postFilter, innerSchema, ec.params)
		if err != nil {
			return nil, false, nil
		}
	}
	partCEs := make([]*compiledMemExpr, len(winExpr.Over.PartitionBy))
	for i, pe := range winExpr.Over.PartitionBy {
		partCEs[i], err = compileMemExpr(pe, innerSchema, ec.params)
		if err != nil {
			return nil, false, nil
		}
	}
	orderCEs := make([]*compiledMemExpr, len(winExpr.Over.OrderBy))
	for i, oe := range winExpr.Over.OrderBy {
		orderCEs[i], err = compileMemExpr(oe.Expr, innerSchema, ec.params)
		if err != nil {
			return nil, false, nil
		}
	}
	outCols := cb1b9ComputeWindowOutCols(winStmt, innerSchema)
	payloadExprs := make([]*compiledMemExpr, 0, len(winStmt.Select)-1)
	for i, item := range winStmt.Select {
		if i == rnIdx {
			continue
		}
		ce, cErr := compileMemExpr(item.Expr, innerSchema, ec.params)
		if cErr != nil {
			return nil, false, nil
		}
		payloadExprs = append(payloadExprs, ce)
	}

	outTbl := newMemTable(outCols)
	for i, item := range winStmt.Select {
		if i == rnIdx {
			continue
		}
		if id, ok := item.Expr.(*IdentExpr); ok {
			if slot, subPath, resolved := innerSchema.resolveIdent(id); resolved && subPath == "" {
				if slot < len(innerSchema.scalarTypes) && innerSchema.scalarTypes[slot] != "" {
					setMemScalarType(&outTbl.scalarTypes, i, innerSchema.scalarTypes[slot])
				}
				if slot < len(innerSchema.dbTypes) && innerSchema.dbTypes[slot] != "" {
					setMemScalarType(&outTbl.dbTypes, i, innerSchema.dbTypes[slot])
				}
				if innerSchema.isPGArray(slot) {
					markAsPGArrayCol(&outTbl.asPGArrayCols, i)
				}
				if innerSchema.isJSONB(slot) {
					markAsPGArrayCol(&outTbl.asJSONBCols, i)
				}
				if innerSchema.isDecodedJSON(slot) {
					markAsPGArrayCol(&outTbl.decodedJSONCols, i)
				}
			}
		}
	}
	if cs.LimitZero {
		subqCommitted = true
		return outTbl, true, nil
	}

	// Bounded Top-K reducer with lazy internal/queryspill.Store fallback.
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
			return nil, true, fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, ec.budget.used, ec.budget.limit)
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
		errSpillHit = errors.New("window_agg_topk: spill threshold reached")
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
			queryspill.WithTempDirPrefix("treedb-win-agg-topk-*"),
			queryspill.WithErrMemoryLimit(query.ErrMemoryLimitExceeded),
		)
		if err := red.flushToSpillStore(spillStore, numParts, len(partCEs), len(orderCEs), len(payloadExprs), &spillCurMem, &spillPkMem, budgetLimit, red.bytesUsed); err != nil {
			return err
		}
		red.reset()
		return nil
	}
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

	partBuf := make([]query.Value, len(partCEs))
	ordBuf := make([]query.Value, len(orderCEs))
	payBuf := make([]query.Value, len(payloadExprs))
	var extractBuf []query.Value
	feedFn = func(raw []query.Value) error {
		row := raw
		if len(cs.JoinExtracts) > 0 {
			if cap(extractBuf) < len(innerCols) {
				extractBuf = make([]query.Value, len(innerCols))
			} else {
				extractBuf = extractBuf[:len(innerCols)]
			}
			for i := range extractBuf {
				extractBuf[i] = query.NullValue()
			}
			for _, je := range cs.JoinExtracts {
				if je.OutColIdx >= len(extractBuf) {
					continue
				}
				var v query.Value
				if je.SourceColIdx >= 0 && je.SourceColIdx < len(raw) {
					v = raw[je.SourceColIdx]
				}
				if je.Field != "" {
					v = lookupObjectPath(v, je.Field)
				}
				extractBuf[je.OutColIdx] = v
			}
			row = extractBuf
		} else if len(row) != len(innerCols) {
			if cap(extractBuf) < len(innerCols) {
				extractBuf = make([]query.Value, len(innerCols))
			} else {
				extractBuf = extractBuf[:len(innerCols)]
			}
			for i := range extractBuf {
				if i < len(row) {
					extractBuf[i] = row[i]
				} else {
					extractBuf[i] = query.NullValue()
				}
			}
			row = extractBuf
		}
		if extraLookup != nil && joinKeyOutIdx >= 0 && joinKeyOutIdx < len(row) {
			if cap(extractBuf) < len(row) {
				extractBuf = make([]query.Value, len(row))
			} else {
				extractBuf = extractBuf[:len(row)]
			}
			copy(extractBuf, row)
			var srcRow []query.Value
			kv := extractBuf[joinKeyOutIdx]
			if kv.IsNullOrMissing() {
				return nil
			}
			if extraLookup.keyIsInt {
				srcRow = extraLookup.intMap[kv.I64]
			} else {
				srcRow = extraLookup.strMap[kv.AsString()]
			}
			if srcRow == nil {
				return nil
			}
			for _, ex := range extraLookup.extras {
				if ex.outColIdx < len(extractBuf) && ex.cteSlot < len(srcRow) {
					extractBuf[ex.outColIdx] = srcRow[ex.cteSlot]
				}
			}
			row = extractBuf
		}
		if postFilterCE != nil {
			ok, fErr := postFilterCE.evalBool(row)
			if fErr != nil {
				return fErr
			}
			if !ok {
				return nil
			}
		}
		for i, ce := range partCEs {
			v, cErr := ce.eval(row)
			if cErr != nil {
				return cErr
			}
			partBuf[i] = v
		}
		for i, ce := range orderCEs {
			v, cErr := ce.eval(row)
			if cErr != nil {
				return cErr
			}
			ordBuf[i] = v
		}
		seq := rowSeq
		rowSeq++
		ph, h, accept := red.shouldAccept(partBuf, ordBuf, seq)
		if !accept {
			return nil
		}
		for i, ce := range payloadExprs {
			v, cErr := ce.eval(row)
			if cErr != nil {
				return cErr
			}
			payBuf[i] = v
		}
		addErr := red.addWithPart(ph, h, partBuf, ordBuf, seq, payBuf, inMemCharge, nil)
		if errors.Is(addErr, errSpillHit) {
			if !spilled {
				if sErr := activateSpill(); sErr != nil {
					return sErr
				}
			} else {
				if sErr := red.flushToSpillStore(spillStore, numParts, len(partCEs), len(orderCEs), len(payloadExprs), &spillCurMem, &spillPkMem, budgetLimit, red.bytesUsed); sErr != nil {
					return sErr
				}
				red.reset()
			}
			hardCharge := func(delta int64) error {
				if ec.budget != nil && ec.budget.limit > 0 && ec.budget.used+spillCurMem.Load()+red.bytesUsed+delta > ec.budget.limit {
					return fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, ec.budget.used+spillCurMem.Load()+red.bytesUsed+delta, ec.budget.limit)
				}
				return nil
			}
			return red.add(partBuf, ordBuf, seq, payBuf, hardCharge, nil)
		}
		return addErr
	}

	windowAggTopKFusedHits.Add(1)
	res, err := cs.Plan.Execute(ec.ctx)
	if sinkErr != nil {
		subqCommitted = true
		return nil, true, sinkErr
	}
	if err != nil {
		if sinkRows.Load() > 0 {
			subqCommitted = true
			return nil, true, err
		}
		if errors.Is(err, ErrUnsupportedSQL) || errors.Is(err, query.ErrUnsupportedPlan) {
			return nil, false, nil
		}
		subqCommitted = true
		return nil, true, err
	}
	subqCommitted = true
	// If the chosen query/ executor did not honor GroupRowSink, stream res.Rows.
	if sinkRows.Load() == 0 && res != nil && len(res.Rows) > 0 {
		for _, r := range res.Rows {
			if err := ec.ctx.Err(); err != nil {
				return nil, true, err
			}
			sinkRows.Add(1)
			if err := feedFn(r.Values); err != nil {
				return nil, true, err
			}
		}
	}

	emitFromReducer := func(rd *cb1b4TopKReducer) error {
		for i := range rd.parts {
			eErr := rd.emitPartition(&rd.parts[i], func(en cb1b4TopKEntry, rank int64) error {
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
				if bErr := ec.budget.addValues(outRow); bErr != nil {
					return bErr
				}
				outTbl.rows = append(outTbl.rows, outRow)
				return nil
			})
			rd.parts[i] = cb1b4TopKPartition{}
			if eErr != nil {
				return eErr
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
				return nil, true, err
			}
		}
		emitErr := emitFromReducer(red)
		red.reset()
		if ec.budget != nil && redBytes > 0 {
			ec.budget.releaseBytes(redBytes)
		}
		if emitErr != nil {
			return nil, true, emitErr
		}
		return outTbl, true, nil
	}

	// Spilled path: flush tail mini-reducer, seal, and reduce partition-by-partition.
	if err := red.flushToSpillStore(spillStore, numParts, len(partCEs), len(orderCEs), len(payloadExprs), &spillCurMem, &spillPkMem, budgetLimit, red.bytesUsed); err != nil {
		return nil, true, err
	}
	red.reset()
	if err := spillStore.SealForRead(); err != nil {
		return nil, true, err
	}
	windowAggTopKSpillEvents.Add(1)
	windowAggTopKSpillChunks.Add(spillStore.SpilledChunks())

	var scratch []byte
	partRed := newCB1B4TopKReducer(rnHint.kind, rnHint.maxRN, winExpr.Over.OrderBy, len(partCEs) > 0, true)
	for p := 0; p < numParts; p++ {
		if !spillStore.HasSpilled(p) {
			continue
		}
		if ec.budget != nil && ec.budget.limit > 0 {
			readNeed := int64(spillStore.ReaderBufSize()) + spillStore.PartitionMaxChunkBytes(p)
			if ec.budget.used+spillCurMem.Load()+readNeed > ec.budget.limit {
				return nil, true, fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, ec.budget.used+spillCurMem.Load()+readNeed, ec.budget.limit)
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
					return errors.New("window agg topk spill: truncated seq")
				}
				seq := binary.LittleEndian.Uint64(cur[:8])
				cur = cur[8:]
				pk, rest, rErr := cb1b4ReadSpillTuple(cur, len(partCEs))
				if rErr != nil {
					return rErr
				}
				okv, rest, rErr := cb1b4ReadSpillTuple(rest, len(orderCEs))
				if rErr != nil {
					return rErr
				}
				pay, rest, rErr := cb1b4ReadSpillTuple(rest, len(payloadExprs))
				if rErr != nil {
					return rErr
				}
				cur = rest
				if aErr := partRed.add(pk, okv, seq, pay, replayCharge, replayRelease); aErr != nil {
					return aErr
				}
			}
			return nil
		})
		spillStore.ReleasePartition(p)
		if readErr != nil {
			partRed.reset()
			releaseBucket()
			return nil, true, readErr
		}
		emitErr := emitFromReducer(partRed)
		partRed.reset()
		releaseBucket()
		if emitErr != nil {
			return nil, true, emitErr
		}
	}
	partRed.reset()
	return outTbl, true, nil
}

func cb1b9ComputeWindowOutCols(winStmt *SelectStmt, innerSchema *memTable) []string {
	outCols := make([]string, len(winStmt.Select))
	for i, item := range winStmt.Select {
		if item.Alias != "" {
			outCols[i] = item.Alias
		} else {
			outCols[i] = innerSchema.defaultProjectionName(item.Expr, fmt.Sprintf("col%d", i))
		}
	}
	return outCols
}

func init() {
	tryDeferGroupByCTEForWindowTopKHook = shouldDeferGroupByCTEForWindowTopK
	tryEvalDeferredWindowTopKCTEHook = evalDeferredWindowTopKCTE
}

// shouldDeferGroupByCTEForWindowTopK identifies single-consumer GROUP BY / agg
// CTEs (e.g., q034 `a`, q041 `h`) consumed solely as FROM of a later bounded
// ROW_NUMBER/RANK/DENSE_RANK Top-K CTE `r`. Bound to
// tryDeferGroupByCTEForWindowTopKHook in init() above.
func shouldDeferGroupByCTEForWindowTopK(
	ec *extendedExecCtx,
	stmt *SelectStmt,
	cteIdx int,
	deferredCTEs map[string]*CTEDef,
) (bool, error) {
	if ec == nil || ec.mgr == nil || ec.loadTable != nil || ec.opts.MaxResultBytes > 0 {
		return false, nil
	}
	if stmt == nil || cteIdx < 0 || cteIdx >= len(stmt.With) {
		return false, nil
	}
	aDef := stmt.With[cteIdx]
	if aDef == nil || aDef.Query == nil || aDef.Name == "" {
		return false, nil
	}
	if deferredCTEs != nil {
		if _, exists := deferredCTEs[aDef.Name]; exists {
			return false, nil
		}
	}
	if !cb1b9InnerShapeEligible(aDef.Query) || selectHasVolatileSource(aDef.Query) {
		return false, nil
	}
	// Never defer if aDef references itself or any already-deferred CTE.
	if countCTERefsInSelect(aDef.Query, aDef.Name) != 0 {
		return false, nil
	}
	if deferredCTEs != nil {
		for defName := range deferredCTEs {
			if countCTERefsInSelect(aDef.Query, defName) != 0 {
				return false, nil
			}
		}
	}
	// Preserve definition-time relation bindings: decline deferral if any later
	// sibling CTE shares a name with a table or CTE referenced by aDef.Query.
	if laterCTEShadowsRefs(stmt.With, cteIdx, aDef.Query) {
		return false, nil
	}
	// Verify aDef's base table is a columnar non-BSON collection (and not a CTE).
	if _, isCTE := ec.ctes[aDef.Query.From.Name]; isCTE {
		return false, nil
	}
	if aDef.Query.Join != nil {
		j := aDef.Query.Join
		cteTbl, ok := ec.ctes[j.Table]
		if !ok || cteTbl == nil || len(cteTbl.rows) > cb1b9MaxSmallSemiJoinCTERows {
			return false, nil
		}
	}
	selIsPart, pErr := selectInvolvesPartitionedParent(ec.mgr, aDef.Query)
	if pErr != nil || selIsPart {
		return false, pErr
	}
	col, err := ec.mgr.OpenCollection(aDef.Query.From.Name)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return false, nil
		}
		return false, err
	}
	meta := col.Meta()
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled || meta.Options.DocumentFormat == collections.DocumentFormatBSON {
		return false, nil
	}

	// Verify aDef has zero references in main and exactly one reference across
	// all later CTEs, as the plain FROM source of a single Top-K window CTE r.
	mainCopy := *stmt
	mainCopy.With = nil
	if countCTERefsInSelect(&mainCopy, aDef.Name) != 0 {
		return false, nil
	}
	consumerIdx := -1
	for i := cteIdx + 1; i < len(stmt.With); i++ {
		cand := stmt.With[i]
		if cand == nil || cand.Query == nil {
			continue
		}
		if equalFoldASCII(cand.Name, aDef.Name) {
			return false, nil
		}
		refs := countCTERefsInSelect(cand.Query, aDef.Name)
		if refs == 0 {
			continue
		}
		if refs != 1 || consumerIdx >= 0 {
			return false, nil
		}
		consumerIdx = i
	}
	if consumerIdx < 0 {
		return false, nil
	}
	rDef := stmt.With[consumerIdx]
	if rDef.Query.From.Subquery != nil || rDef.Query.From.TableFunc != nil || rDef.Query.From.Lateral ||
		rDef.Query.From.Name != aDef.Name || len(rDef.Query.From.ColumnAliases) > 0 {
		return false, nil
	}
	// Ensure rDef is a valid bounded single-consumer Window Top-K CTE.
	rHint, ok := matchSingleRowNumberCTE(stmt, consumerIdx, ec.params)
	if !ok || rHint.maxRN <= 0 {
		return false, nil
	}
	if _, _, ok := cb1b9MatchSimpleWindowSelect(rDef.Query, rHint); !ok {
		return false, nil
	}
	if cb1b9ExprHasSubquery(rDef.Query.Where) || exprHasWindow(rDef.Query.Where) || containsNonWindowAggregate(rDef.Query.Where) {
		return false, nil
	}
	windowAggTopKDeferredCTEs.Add(1)
	return true, nil
}

// evalDeferredWindowTopKCTE evaluates a Window Top-K CTE whose single-consumer
// GROUP BY input CTE was deferred by shouldDeferGroupByCTEForWindowTopK, fusing
// query.GroupRowSink directly into a bounded per-partition Top-K reducer. Bound
// to tryEvalDeferredWindowTopKCTEHook in init() above.
func evalDeferredWindowTopKCTE(
	ec *extendedExecCtx,
	stmt *SelectStmt,
	cteIdx int,
	cteHint *rowNumberTopKHint,
	deferredCTEs map[string]*CTEDef,
) (*memTable, bool, error) {
	if ec == nil || stmt == nil || cteIdx < 0 || cteIdx >= len(stmt.With) || len(deferredCTEs) == 0 {
		return nil, false, nil
	}
	rDef := stmt.With[cteIdx]
	if rDef == nil || rDef.Query == nil || rDef.Query.From.Subquery != nil || rDef.Query.From.Name == "" {
		return nil, false, nil
	}
	aDef, isDeferred := deferredCTEs[rDef.Query.From.Name]
	if !isDeferred || aDef == nil || aDef.Query == nil {
		return nil, false, nil
	}
	if cteHint == nil {
		if h, ok := matchSingleRowNumberCTE(stmt, cteIdx, ec.params); ok {
			cteHint = h
		}
	}
	if cteHint != nil && cteHint.maxRN > 0 {
		if rnIdx, winExpr, ok := cb1b9MatchSimpleWindowSelect(rDef.Query, cteHint); ok {
			if !cb1b9ExprHasSubquery(rDef.Query.Where) && !exprHasWindow(rDef.Query.Where) && !containsNonWindowAggregate(rDef.Query.Where) {
				innerAlias := rDef.Query.From.Alias
				if innerAlias == "" {
					innerAlias = rDef.Query.From.Name
				}
				mat, handled, err := ec.cb1b9EvalNativeGroupByIntoTopK(
					aDef.Query,
					nil,
					nil,
					innerAlias,
					aDef.Columns,
					rDef.Query,
					winExpr,
					rnIdx,
					cteHint,
					deferredCTEs,
					rDef.Query.Where,
				)
				if err != nil {
					return nil, true, err
				}
				if handled {
					delete(deferredCTEs, aDef.Name)
					return mat, true, nil
				}
			}
		}
	}
	// Safe self-contained fallback: materialize deferred aDef transiently and
	// evaluate rDef normally so callers never observe a missing CTE binding.
	aMat, err := ec.evalSelectWithModeHint(aDef.Query, nil, false, nil)
	if err != nil {
		return nil, true, err
	}
	if len(aDef.Columns) > 0 {
		if len(aDef.Columns) != len(aMat.columns) {
			return nil, true, fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, aDef.Name, len(aDef.Columns), len(aMat.columns))
		}
		renamed := newMemTable(aDef.Columns)
		renamed.inheritColumnMetadata(aMat)
		renamed.rows = aMat.rows
		aMat = renamed
	} else {
		aMat = normalizeDerivedMemTable(aMat, aDef.Query)
	}
	if ec.ctes == nil {
		ec.ctes = make(map[string]*memTable, 1)
	}
	prev, hadPrev := ec.ctes[aDef.Name]
	ec.ctes[aDef.Name] = aMat
	delete(deferredCTEs, aDef.Name)
	defer func() {
		if hadPrev {
			ec.ctes[aDef.Name] = prev
		} else {
			delete(ec.ctes, aDef.Name)
		}
	}()
	rMat, err := ec.evalSelectWithModeHint(rDef.Query, nil, false, cteHint)
	if err != nil {
		return nil, true, err
	}
	return rMat, true, nil
}
