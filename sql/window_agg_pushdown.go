package sql

import (
	"errors"
	"fmt"
	"reflect"
	"strings"

	"treedb.dev/collections"
	"treedb.dev/query"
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
	if stmt.From.Name == "" || stmt.From.Subquery != nil || stmt.From.TableFunc != nil || stmt.From.Lateral {
		return nil, false, nil
	}
	if stmt.Join != nil || len(stmt.ExtraJoins) > 0 || stmt.Unnest != nil {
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
	if exprHasSubquery(whereExpr) || exprHasSubquery(havingExpr) {
		return nil, false, nil
	}
	for _, item := range stmt.Select {
		if exprHasSubquery(item.Expr) || exprHasAdvisoryLockFunc(item.Expr) {
			return nil, false, nil
		}
	}
	for _, g := range stmt.GroupBy {
		if exprHasSubquery(g) || exprHasAdvisoryLockFunc(g) {
			return nil, false, nil
		}
	}
	for _, ob := range stmt.OrderBy {
		if exprHasSubquery(ob.Expr) || exprHasAdvisoryLockFunc(ob.Expr) {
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

	aggTbl, err := ec.evalNativeSelect(col, nativeStmt, meta.Options.RowSchema)
	if err != nil {
		if errors.Is(err, ErrUnsupportedSQL) || errors.Is(err, query.ErrUnsupportedPlan) {
			return nil, false, nil
		}
		return nil, false, err
	}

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
