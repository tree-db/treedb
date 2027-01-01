package sql

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"treedb.dev/query"
)

type valuesSetOpKind uint8

const (
	valuesSetOpUnion valuesSetOpKind = iota + 1
	valuesSetOpUnionAll
	valuesSetOpIntersect
	valuesSetOpIntersectAll
	valuesSetOpExcept
	valuesSetOpExceptAll
)

func (k valuesSetOpKind) keyword() string {
	switch k {
	case valuesSetOpIntersect, valuesSetOpIntersectAll:
		return "INTERSECT"
	case valuesSetOpExcept, valuesSetOpExceptAll:
		return "EXCEPT"
	default:
		return "UNION"
	}
}

type valuesSetOpBranch struct {
	kind valuesSetOpKind
	rhs  *SelectStmt
}

// valuesSetOp holds UNION / UNION ALL branches and trailing query modifiers
// attached to the leftmost SelectStmt of a set operation.
type valuesSetOp struct {
	branches []valuesSetOpBranch
	orderBy  []OrderByItem
	limit    Expr
	offset   Expr
	locking  *SelectLockingClause
}

// SetOpQueries returns the right-hand branch SelectStmts attached to s via
// UNION / UNION ALL set operations, if any.
func (s *SelectStmt) SetOpQueries() []*SelectStmt {
	if s == nil || s.setOp == nil || len(s.setOp.branches) == 0 {
		return nil
	}
	out := make([]*SelectStmt, 0, len(s.setOp.branches))
	for _, br := range s.setOp.branches {
		if br.rhs != nil {
			out = append(out, br.rhs)
		}
	}
	return out
}

// isPeekValuesQuery reports whether "(" at the cursor begins a parenthesized
// VALUES (...) query rather than a column list such as "(values)".
func (p *parser) isPeekValuesQuery() bool {
	saved := *p
	defer func() { *p = saved }()
	if p.cur.Kind != TokLParen {
		return false
	}
	p.advance()
	if p.cur.Kind != TokValues {
		return false
	}
	p.advance()
	return p.cur.Kind == TokLParen
}

// parseValuesListOnly parses VALUES (expr, ...), (...) without consuming
// trailing ORDER BY / LIMIT / OFFSET / UNION clauses.
func (p *parser) parseValuesListOnly() (*SelectStmt, error) {
	if _, err := p.expect(TokValues); err != nil {
		return nil, err
	}
	const (
		minSlabRows  = 16
		maxSlabRows  = 1024
		maxSlabExprs = 4096
	)
	var (
		rows        [][]Expr
		rowSliceIdx = -1
		rowWidth    int
		slab        []Expr
		slabOff     int
		slabRows    int
	)
	if p.litArena != nil {
		rows, rowSliceIdx = p.litArena.allocRowSlice()
	}
	allocRow := func() []Expr {
		if rowWidth >= maxSlabExprs {
			return make([]Expr, 0, rowWidth)
		}
		if slabOff+rowWidth > len(slab) {
			if slabRows == 0 {
				slabRows = minSlabRows
			} else if slabRows < maxSlabRows {
				slabRows *= 2
				if slabRows > maxSlabRows {
					slabRows = maxSlabRows
				}
			}
			rowsInSlab := slabRows
			if rowsInSlab*rowWidth > maxSlabExprs {
				rowsInSlab = maxSlabExprs / rowWidth
				if rowsInSlab < 1 {
					rowsInSlab = 1
				}
			}
			slabLen := rowsInSlab * rowWidth
			if p.litArena != nil {
				slab = p.litArena.allocExprSlab(slabLen)
			} else {
				slab = make([]Expr, slabLen)
			}
			slabOff = 0
		}
		r := slab[slabOff : slabOff : slabOff+rowWidth]
		slabOff += rowWidth
		return r
	}
	for {
		if _, err := p.expect(TokLParen); err != nil {
			return nil, err
		}
		if p.cur.Kind == TokRParen {
			return nil, fmt.Errorf("%w: VALUES row cannot be empty", ErrSyntax)
		}
		var row []Expr
		if rowWidth > 0 {
			row = allocRow()
		}
		for {
			e, _, err := p.parseValuesExpr()
			if err != nil {
				return nil, err
			}
			row = append(row, e)
			if p.cur.Kind != TokComma {
				break
			}
			p.advance()
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, err
		}
		if rowWidth == 0 {
			rowWidth = len(row)
		} else if len(row) != rowWidth {
			return nil, fmt.Errorf("%w: VALUES lists must all be the same length (expected %d, got %d)", ErrSyntax, rowWidth, len(row))
		}
		rows = append(rows, row)
		if p.cur.Kind != TokComma {
			break
		}
		p.advance()
	}
	if rowSliceIdx >= 0 {
		p.litArena.retainRowSlice(rowSliceIdx, rows)
	}
	return buildValuesSelectStmt(rows, p.maxParamIdx), nil
}

func buildValuesSelectStmt(rows [][]Expr, numParam int) *SelectStmt {
	items := make([]SelectItem, len(rows[0]))
	for i, e := range rows[0] {
		items[i] = SelectItem{Expr: e, Alias: fmt.Sprintf("column%d", i+1)}
	}
	return &SelectStmt{
		Select:      items,
		Values:      rows,
		HasExtended: true,
		NumParam:    numParam,
	}
}

// parseValuesStmt parses VALUES (...), (...) optionally followed by set
// operations (UNION / INTERSECT / EXCEPT) or trailing ORDER BY / LIMIT /
// OFFSET / FOR UPDATE clauses.
func (p *parser) parseValuesStmt() (*SelectStmt, error) {
	vals, err := p.parseValuesListOnly()
	if err != nil {
		return nil, err
	}
	if p.atSetOperation() {
		return p.parseSetOpTail(vals, false)
	}
	orderBy, err := p.parseOrderByClause()
	if err != nil {
		return nil, err
	}
	limit, offset, err := p.parseLimitOffsetClauses()
	if err != nil {
		return nil, err
	}
	locking, err := p.parseLockingClause()
	if err != nil {
		return nil, err
	}
	if len(orderBy) == 0 && limit == nil && offset == nil && locking == nil {
		return vals, nil
	}
	return &SelectStmt{
		Select:      []SelectItem{{Star: true}},
		From:        TableRef{Subquery: vals, Alias: "__values"},
		OrderBy:     orderBy,
		Limit:       limit,
		Offset:      offset,
		Locking:     locking,
		HasExtended: true,
		NumParam:    p.maxParamIdx,
	}, nil
}

// parseQueryWithSetOps parses a SELECT, WITH, TABLE, VALUES, or parenthesized
// query and any chained UNION [ALL|DISTINCT] branches.
func (p *parser) parseQueryWithSetOps() (*SelectStmt, error) {
	var sel *SelectStmt
	var err error
	leftParen := false
	switch {
	case p.cur.Kind == TokLParen:
		leftParen = true
		sel, err = p.parseParenthesizedSelect(0)
	case p.cur.Kind == TokWith:
		return p.parseWithSelect()
	case p.cur.Kind == TokValues:
		return p.parseValuesStmt()
	case p.isIdentWord("TABLE"):
		sel, err = p.parseTableShorthand()
	default:
		sel, err = p.parseSelect()
	}
	if err != nil {
		return nil, err
	}
	return p.parseSetOpTail(sel, leftParen)
}

func (p *parser) parseSetOpBranch(opName string) (*SelectStmt, bool, error) {
	switch {
	case p.cur.Kind == TokLParen:
		p.advance()
		inner, err := p.parseQueryWithSetOps()
		if err != nil {
			return nil, true, err
		}
		if _, err := p.expect(TokRParen); err != nil {
			return nil, true, err
		}
		return inner, true, nil
	case p.cur.Kind == TokValues:
		vals, err := p.parseValuesListOnly()
		return vals, false, err
	case p.cur.Kind == TokSelect:
		sel, err := p.parseSelect()
		return sel, false, err
	case p.cur.Kind == TokWith:
		sel, err := p.parseWithSelect()
		return sel, false, err
	case p.isIdentWord("TABLE"):
		sel, err := p.parseTableShorthand()
		return sel, false, err
	default:
		return nil, false, fmt.Errorf("%w: expected SELECT or VALUES after %s, got %q at offset %d", ErrSyntax, opName, p.cur.Raw, p.cur.Pos)
	}
}

func selectHasTrailingModifiers(s *SelectStmt) bool {
	return len(s.OrderBy) > 0 || s.Limit != nil || s.Offset != nil || s.Locking != nil
}

type setOpTrailingModifiers struct {
	orderBy []OrderByItem
	limit   Expr
	offset  Expr
	locking *SelectLockingClause
	present bool
}

func extractTrailingModifiers(s *SelectStmt) (*SelectStmt, setOpTrailingModifiers) {
	mods := setOpTrailingModifiers{
		orderBy: s.OrderBy,
		limit:   s.Limit,
		offset:  s.Offset,
		locking: s.Locking,
		present: true,
	}
	cp := *s
	cp.OrderBy = nil
	cp.Limit = nil
	cp.Offset = nil
	cp.Locking = nil
	if cp.HasExtended {
		cp.HasExtended = selectStmtNeedsExtended(&cp)
	}
	return &cp, mods
}

func (p *parser) parseSetOpKind() (valuesSetOpKind, string) {
	switch {
	case p.isIdentWord("INTERSECT"):
		p.advance()
		if p.isIdentWord("ALL") {
			p.advance()
			return valuesSetOpIntersectAll, "INTERSECT"
		}
		if p.cur.Kind == TokDistinct {
			p.advance()
		}
		return valuesSetOpIntersect, "INTERSECT"
	case p.isIdentWord("EXCEPT"):
		p.advance()
		if p.isIdentWord("ALL") {
			p.advance()
			return valuesSetOpExceptAll, "EXCEPT"
		}
		if p.cur.Kind == TokDistinct {
			p.advance()
		}
		return valuesSetOpExcept, "EXCEPT"
	default: // UNION
		p.advance()
		if p.isIdentWord("ALL") {
			p.advance()
			return valuesSetOpUnionAll, "UNION"
		}
		if p.cur.Kind == TokDistinct {
			p.advance()
		}
		return valuesSetOpUnion, "UNION"
	}
}

func (p *parser) parseTrailingSetOpModifiers(mods *setOpTrailingModifiers) error {
	var err error
	mods.orderBy, err = p.parseOrderByClause()
	if err != nil {
		return err
	}
	mods.limit, mods.offset, err = p.parseLimitOffsetClauses()
	if err != nil {
		return err
	}
	mods.locking, err = p.parseLockingClause()
	return err
}

func (p *parser) wrapSetOpNode(left *SelectStmt, branches []valuesSetOpBranch, mods setOpTrailingModifiers) *SelectStmt {
	var root SelectStmt
	if left.setOp != nil || left.recursive != nil {
		lhsCopy := *left
		liftedWith := lhsCopy.With
		lhsCopy.With = nil
		root = SelectStmt{
			With:        liftedWith,
			Select:      []SelectItem{{Star: true}},
			From:        TableRef{Subquery: &lhsCopy, Alias: "__setop_lhs"},
			HasExtended: true,
		}
	} else {
		root = *left
		root.HasExtended = true
	}
	root.setOp = &valuesSetOp{
		branches: branches,
		orderBy:  mods.orderBy,
		limit:    mods.limit,
		offset:   mods.offset,
		locking:  mods.locking,
	}
	root.NumParam = p.maxParamIdx
	return &root
}

// parseIntersectTail folds zero or more INTERSECT [ALL|DISTINCT] branches onto
// left. Any unparenthesized trailing ORDER BY / LIMIT / OFFSET / FOR UPDATE on
// the final INTERSECT branch is returned via hoisted so the outermost set-op
// level applies it per PostgreSQL precedence.
func (p *parser) parseIntersectTail(left *SelectStmt, leftParenthesized bool) (*SelectStmt, setOpTrailingModifiers, error) {
	if !p.isIdentWord("INTERSECT") {
		return left, setOpTrailingModifiers{}, nil
	}
	if !leftParenthesized && selectHasTrailingModifiers(left) {
		return nil, setOpTrailingModifiers{}, fmt.Errorf("%w: ORDER BY/LIMIT/OFFSET/FOR UPDATE on left side of INTERSECT requires parentheses", ErrSyntax)
	}
	var branches []valuesSetOpBranch
	var hoisted setOpTrailingModifiers
	for p.isIdentWord("INTERSECT") {
		kind, opName := p.parseSetOpKind()
		rhs, rhsParen, err := p.parseSetOpBranch(opName)
		if err != nil {
			return nil, setOpTrailingModifiers{}, err
		}
		if !rhsParen && selectHasTrailingModifiers(rhs) {
			if p.atSetOperation() {
				nextOp := strings.ToUpper(p.cur.Raw)
				return nil, setOpTrailingModifiers{}, fmt.Errorf("%w: ORDER BY/LIMIT/OFFSET/FOR UPDATE before %s requires parentheses", ErrSyntax, nextOp)
			}
			rhs, hoisted = extractTrailingModifiers(rhs)
		}
		branches = append(branches, valuesSetOpBranch{kind: kind, rhs: rhs})
	}
	return p.wrapSetOpNode(left, branches, setOpTrailingModifiers{}), hoisted, nil
}

// parseSetOpTail parses zero or more trailing UNION / INTERSECT / EXCEPT
// [ALL|DISTINCT] branches (with PostgreSQL precedence: INTERSECT binds tighter
// than UNION and EXCEPT, which associate left-to-right) and any trailing
// ORDER BY / LIMIT / OFFSET / FOR UPDATE applied to the set operation.
func (p *parser) parseSetOpTail(left *SelectStmt, leftParenthesized bool) (*SelectStmt, error) {
	if !p.atSetOperation() {
		return left, nil
	}
	if !leftParenthesized && selectHasTrailingModifiers(left) {
		opName := strings.ToUpper(p.cur.Raw)
		return nil, fmt.Errorf("%w: ORDER BY/LIMIT/OFFSET/FOR UPDATE on left side of %s requires parentheses", ErrSyntax, opName)
	}

	var hoisted setOpTrailingModifiers
	if p.isIdentWord("INTERSECT") {
		var err error
		left, hoisted, err = p.parseIntersectTail(left, leftParenthesized)
		if err != nil {
			return nil, err
		}
		if !p.isIdentWord("UNION") && !p.isIdentWord("EXCEPT") {
			if !hoisted.present {
				if err := p.parseTrailingSetOpModifiers(&hoisted); err != nil {
					return nil, err
				}
			}
			left.setOp.orderBy = hoisted.orderBy
			left.setOp.limit = hoisted.limit
			left.setOp.offset = hoisted.offset
			left.setOp.locking = hoisted.locking
			left.NumParam = p.maxParamIdx
			return left, nil
		}
	}

	var branches []valuesSetOpBranch
	for p.isIdentWord("UNION") || p.isIdentWord("EXCEPT") {
		kind, opName := p.parseSetOpKind()
		rhs, rhsParen, err := p.parseSetOpBranch(opName)
		if err != nil {
			return nil, err
		}
		if !rhsParen && selectHasTrailingModifiers(rhs) {
			if p.atSetOperation() {
				nextOp := strings.ToUpper(p.cur.Raw)
				return nil, fmt.Errorf("%w: ORDER BY/LIMIT/OFFSET/FOR UPDATE before %s requires parentheses", ErrSyntax, nextOp)
			}
			rhs, hoisted = extractTrailingModifiers(rhs)
		} else if p.isIdentWord("INTERSECT") {
			rhs, hoisted, err = p.parseIntersectTail(rhs, rhsParen)
			if err != nil {
				return nil, err
			}
		}
		branches = append(branches, valuesSetOpBranch{kind: kind, rhs: rhs})
	}

	if !hoisted.present {
		if err := p.parseTrailingSetOpModifiers(&hoisted); err != nil {
			return nil, err
		}
	}
	return p.wrapSetOpNode(left, branches, hoisted), nil
}

// parseInsertValuesUnion converts an INSERT ... VALUES (...) followed by UNION
// into an INSERT ... SELECT set operation, enforcing uniform row lengths.
func (p *parser) parseInsertValuesUnion(rows [][]Expr) (*SelectStmt, error) {
	if len(rows) == 0 {
		return nil, fmt.Errorf("%w: VALUES requires at least one row", ErrSyntax)
	}
	for _, r := range rows[1:] {
		if len(r) != len(rows[0]) {
			return nil, fmt.Errorf("%w: VALUES lists must all be the same length (expected %d, got %d)", ErrSyntax, len(rows[0]), len(r))
		}
	}
	vals := buildValuesSelectStmt(rows, p.maxParamIdx)
	return p.parseSetOpTail(vals, false)
}

func (ec *extendedExecCtx) evalWithCTEsForValues(ctes []*CTEDef, outer *outerScope) (func(), error) {
	if len(ctes) == 0 {
		return func() {}, nil
	}
	prevCTEs := make(map[string]*memTable, len(ec.ctes))
	for k, v := range ec.ctes {
		prevCTEs[k] = v
	}
	restore := func() { ec.ctes = prevCTEs }
	for _, cte := range ctes {
		mat, err := ec.evalSelect(cte.Query, outer)
		if err != nil {
			restore()
			return nil, err
		}
		if len(cte.Columns) > 0 {
			if len(cte.Columns) != len(mat.columns) {
				restore()
				return nil, fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, cte.Name, len(cte.Columns), len(mat.columns))
			}
			renamed := newMemTable(cte.Columns)
			renamed.inheritColumnMetadata(mat)
			renamed.rows = mat.rows
			mat = renamed
		} else {
			mat = normalizeDerivedMemTable(mat, cte.Query)
		}
		ec.ctes[cte.Name] = mat
	}
	return restore, nil
}

// evalValuesSource evaluates a VALUES (...) SelectStmt, materializing any
// attached WITH CTEs first so scalar subqueries in VALUES can reference them.
func (ec *extendedExecCtx) evalValuesSource(stmt *SelectStmt, outer *outerScope) (*memTable, error) {
	restore, err := ec.evalWithCTEsForValues(stmt.With, outer)
	if err != nil {
		return nil, err
	}
	defer restore()
	return ec.evalValuesList(stmt, outer)
}

// selectStmtNeedsExtended reports whether s requires the extended SQL executor
// (memTable pipeline) rather than the native single/join query compiler path.
// It conservatively mirrors every condition that sets SelectStmt.HasExtended in
// the parser and rewriters, plus root-alias JSON extraction which relies on
// memTable.rootAliases.
func selectStmtNeedsExtended(s *SelectStmt) bool {
	if s == nil {
		return false
	}
	if s.setOp != nil || s.recursive != nil || len(s.With) > 0 || s.Values != nil {
		return true
	}
	if s.From.Name == "" || s.From.Subquery != nil || s.From.TableFunc != nil || s.From.Lateral || len(s.From.ColumnAliases) > 0 {
		return true
	}
	if len(s.ExtraJoins) > 0 {
		return true
	}
	if j := s.Join; j != nil {
		if j.Table == "" || j.IsRight || j.IsFull || j.IsCross || j.Subquery != nil || j.TableFunc != nil || j.OnExpr != nil || j.Lateral || len(j.ColumnAliases) > 0 {
			return true
		}
	}
	if s.Unnest != nil && postJoinUnnestNeedsExtended(s, s.Unnest) {
		return true
	}
	if selectExprsNeedExtended(s) || exprNeedsExtended(s.Limit) || exprNeedsExtended(s.Offset) {
		return true
	}
	alias := s.From.Alias
	if alias == "" {
		alias = s.From.Name
	}
	for _, item := range s.Select {
		if !item.Star && exprHasRootJSONExtract(item.Expr, alias, s.From.Name) {
			return true
		}
	}
	if exprHasRootJSONExtract(s.Where, alias, s.From.Name) || exprHasRootJSONExtract(s.Having, alias, s.From.Name) {
		return true
	}
	for _, ge := range s.GroupBy {
		if exprHasRootJSONExtract(ge, alias, s.From.Name) {
			return true
		}
	}
	for _, ob := range s.OrderBy {
		if exprHasRootJSONExtract(ob.Expr, alias, s.From.Name) {
			return true
		}
	}
	return false
}

// evalSetOpBranch evaluates a single branch of a set operation, recomputing
// stale HasExtended flags so eligible single/join branches take the native
// columnar fast path in evalSelectWithMode (with fail-closed fallback on
// ErrUnsupportedSQL or query.ErrUnsupportedPlan). When outer != nil,
// HasExtended stays true so correlated outer references are never bypassed by
// evalNativeSelect.
func (ec *extendedExecCtx) evalSetOpBranch(branch *SelectStmt, outer *outerScope) (*memTable, error) {
	if outer != nil {
		if branch != nil && !branch.HasExtended && branch.setOp == nil && branch.recursive == nil {
			extCopy := *branch
			extCopy.HasExtended = true
			return ec.evalSelect(&extCopy, outer)
		}
		return ec.evalSelect(branch, outer)
	}
	if branch != nil && !selectStmtNeedsExtended(branch) {
		if _, isCTE := ec.ctes[branch.From.Name]; !isCTE {
			usedBefore := int64(0)
			if ec.budget != nil {
				usedBefore = ec.budget.used
			}
			nativeCopy := *branch
			nativeCopy.HasExtended = false
			tbl, err := ec.evalSelect(&nativeCopy, nil)
			if err == nil || (!errors.Is(err, ErrUnsupportedSQL) && !errors.Is(err, query.ErrUnsupportedPlan)) {
				return tbl, err
			}
			if ec.budget != nil && ec.budget.used != usedBefore {
				return tbl, err
			}
			extCopy := *branch
			extCopy.HasExtended = true
			return ec.evalSelect(&extCopy, nil)
		}
	}
	return ec.evalSelect(branch, nil)
}

// evalValuesSetOp evaluates a UNION / UNION ALL query left-to-right and applies
// any trailing ORDER BY / LIMIT / OFFSET.
func (ec *extendedExecCtx) evalValuesSetOp(stmt *SelectStmt, outer *outerScope) (*memTable, error) {
	plan := stmt.setOp
	restore, err := ec.evalWithCTEsForValues(stmt.With, outer)
	if err != nil {
		return nil, err
	}
	defer restore()

	lhsStmt := *stmt
	lhsStmt.setOp = nil
	lhsStmt.With = nil
	lhsStmt.Explain = false
	lhsStmt.ExplainOpts = nil
	lhsTbl, err := ec.evalSetOpBranch(&lhsStmt, outer)
	if err != nil {
		return nil, err
	}
	lhsTbl = normalizeDerivedMemTable(lhsTbl, &lhsStmt)

	res := newMemTable(lhsTbl.columns)
	res.databaseName = lhsTbl.databaseName
	// Set operations inherit output names and folding rules from the left side.
	res.populateCols = lhsTbl.populateCols
	res.asJSONBCols = slices.Clone(lhsTbl.asJSONBCols)
	res.decodedJSONCols = slices.Clone(lhsTbl.decodedJSONCols)
	res.scalarTypes = slices.Clone(lhsTbl.scalarTypes)
	if len(lhsTbl.asPGArrayCols) > 0 {
		res.asPGArrayCols = append([]bool(nil), lhsTbl.asPGArrayCols...)
	}

	lhsSpillEligible := len(plan.branches) > 0 &&
		plan.branches[0].kind != valuesSetOpUnionAll &&
		ec.budget != nil && ec.budget.limit >= cb1b5MinSpillBudgetBytes
	lhsBudgetExceeded := false
	var lhsChargedBytes int64
	rows := make([][]query.Value, 0, len(lhsTbl.rows))
	for _, row := range lhsTbl.rows {
		if !lhsBudgetExceeded {
			var usedBefore int64
			if ec.budget != nil {
				usedBefore = ec.budget.used
			}
			if err := ec.budget.addValues(row); err != nil {
				if !lhsSpillEligible {
					return nil, err
				}
				if ec.budget != nil {
					ec.budget.used = usedBefore
				}
				lhsBudgetExceeded = true
			} else if ec.budget != nil {
				lhsChargedBytes += ec.budget.used - usedBefore
			}
		}
		rows = append(rows, row)
	}

	for _, br := range plan.branches {
		rhsTbl, err := ec.evalSetOpBranch(br.rhs, outer)
		if err != nil {
			return nil, err
		}
		if len(rhsTbl.columns) != len(res.columns) {
			return nil, fmt.Errorf("%w: each %s query must have the same number of columns (expected %d, got %d)", ErrSyntax, br.kind.keyword(), len(res.columns), len(rhsTbl.columns))
		}
		// Only a type shared by every branch is known without set-op coercion.
		rhsRows := rhsTbl.rows
		var keepJSONB []bool
		for i := range res.columns {
			lhsDec := res.isDecodedJSON(i)
			rhsDec := rhsTbl.isDecodedJSON(i)
			if lhsDec == rhsDec {
				continue
			}
			lhsIsJSONB := res.isJSONB(i)
			rhsIsJSONB := rhsTbl.isJSONB(i)
			if lhsDec {
				if allRowsNullOrMissing(rhsRows, i) {
					continue
				}
				if rhsIsJSONB || allNonNullValidJSONStrings(rhsRows, i) {
					rows = encodeDecodedJSONStringCol(rows, i)
					if !rhsIsJSONB {
						markAsPGArrayCol(&keepJSONB, i)
					}
				}
				if i < len(res.decodedJSONCols) {
					res.decodedJSONCols[i] = false
				}
				continue
			}
			if allRowsNullOrMissing(rows, i) {
				markAsPGArrayCol(&res.decodedJSONCols, i)
				continue
			}
			if lhsIsJSONB || allNonNullValidJSONStrings(rows, i) {
				rhsRows = encodeDecodedJSONStringCol(rhsRows, i)
				if !lhsIsJSONB {
					markAsPGArrayCol(&keepJSONB, i)
				}
			}
		}
		for i := range res.columns {
			if i < len(keepJSONB) && keepJSONB[i] {
				markAsPGArrayCol(&res.asJSONBCols, i)
				continue
			}
			lhsJSONB := res.isJSONB(i)
			rhsJSONB := rhsTbl.isJSONB(i)
			if lhsJSONB && !rhsJSONB {
				if !allRowsNullOrMissing(rhsRows, i) {
					res.asJSONBCols[i] = false
				}
			} else if !lhsJSONB && rhsJSONB && allRowsNullOrMissing(rows, i) {
				markAsPGArrayCol(&res.asJSONBCols, i)
			}
		}
		for i, typ := range res.scalarTypes {
			if i >= len(rhsTbl.scalarTypes) || typ != rhsTbl.scalarTypes[i] {
				res.scalarTypes[i] = ""
			}
		}
		for i, isArr := range rhsTbl.asPGArrayCols {
			if isArr {
				if len(res.asPGArrayCols) < len(res.columns) {
					expanded := make([]bool, len(res.columns))
					copy(expanded, res.asPGArrayCols)
					res.asPGArrayCols = expanded
				}
				res.asPGArrayCols[i] = true
			}
		}
		switch br.kind {
		case valuesSetOpUnionAll:
			for _, row := range rhsRows {
				if err := ec.budget.addValues(row); err != nil {
					return nil, err
				}
				rows = append(rows, row)
			}
		case valuesSetOpUnion:
			if lhsBudgetExceeded || cb1b5ShouldSpillSetOp(br.kind, len(rows), len(rhsRows), ec.budget) {
				out, outBytes, err := cb1b5EvalSetOpSpilled(ec.ctx, br.kind, rows, rhsRows, ec.budget)
				if err != nil {
					return nil, err
				}
				ec.budget.releaseBytes(lhsChargedBytes)
				if err := ec.budget.addBytes(outBytes); err != nil {
					return nil, err
				}
				lhsChargedBytes = outBytes
				rows = out
				lhsBudgetExceeded = false
				break
			}
			seen := make(map[uint64][][]query.Value, len(rows)+len(rhsRows))
			dedup := make([][]query.Value, 0, len(rows)+len(rhsRows))
			addUnique := func(r []query.Value, charge bool) error {
				h := query.HashValueTuple(r)
				for _, existing := range seen[h] {
					if valueTuplesEqual(existing, r) {
						return nil
					}
				}
				if charge {
					if err := ec.budget.addValues(r); err != nil {
						return err
					}
				}
				seen[h] = append(seen[h], r)
				dedup = append(dedup, r)
				return nil
			}
			for _, r := range rows {
				_ = addUnique(r, false)
			}
			for _, r := range rhsRows {
				if err := addUnique(r, true); err != nil {
					return nil, err
				}
			}
			rows = dedup
		case valuesSetOpIntersect, valuesSetOpIntersectAll, valuesSetOpExcept, valuesSetOpExceptAll:
			if lhsBudgetExceeded || cb1b5ShouldSpillSetOp(br.kind, len(rows), len(rhsRows), ec.budget) {
				out, outBytes, err := cb1b5EvalSetOpSpilled(ec.ctx, br.kind, rows, rhsRows, ec.budget)
				if err != nil {
					return nil, err
				}
				ec.budget.releaseBytes(lhsChargedBytes)
				if err := ec.budget.addBytes(outBytes); err != nil {
					return nil, err
				}
				lhsChargedBytes = outBytes
				rows = out
				lhsBudgetExceeded = false
				break
			}
			type setOpBagEntry struct {
				row   []query.Value
				count int
			}
			rhsBag := make(map[uint64][]setOpBagEntry, len(rhsRows))
			for _, r := range rhsRows {
				h := query.HashValueTuple(r)
				bucket := rhsBag[h]
				found := false
				for i := range bucket {
					if valueTuplesEqual(bucket[i].row, r) {
						bucket[i].count++
						found = true
						break
					}
				}
				if !found {
					rhsBag[h] = append(bucket, setOpBagEntry{row: r, count: 1})
				}
			}
			outCap := len(rows)
			if (br.kind == valuesSetOpIntersect || br.kind == valuesSetOpIntersectAll) && len(rhsRows) < outCap {
				outCap = len(rhsRows)
			}
			out := make([][]query.Value, 0, outCap)
			switch br.kind {
			case valuesSetOpIntersect:
				for _, r := range rows {
					h := query.HashValueTuple(r)
					bucket := rhsBag[h]
					for i := range bucket {
						if valueTuplesEqual(bucket[i].row, r) {
							if bucket[i].count > 0 {
								bucket[i].count = 0
								out = append(out, r)
							}
							break
						}
					}
				}
			case valuesSetOpIntersectAll:
				for _, r := range rows {
					h := query.HashValueTuple(r)
					bucket := rhsBag[h]
					for i := range bucket {
						if valueTuplesEqual(bucket[i].row, r) {
							if bucket[i].count > 0 {
								bucket[i].count--
								out = append(out, r)
							}
							break
						}
					}
				}
			case valuesSetOpExcept:
				for _, r := range rows {
					h := query.HashValueTuple(r)
					bucket := rhsBag[h]
					found := false
					for i := range bucket {
						if valueTuplesEqual(bucket[i].row, r) {
							found = true
							break
						}
					}
					if !found {
						rhsBag[h] = append(bucket, setOpBagEntry{row: r, count: 1})
						out = append(out, r)
					}
				}
			case valuesSetOpExceptAll:
				for _, r := range rows {
					h := query.HashValueTuple(r)
					bucket := rhsBag[h]
					matched := false
					for i := range bucket {
						if valueTuplesEqual(bucket[i].row, r) {
							if bucket[i].count > 0 {
								bucket[i].count--
								matched = true
							}
							break
						}
					}
					if !matched {
						out = append(out, r)
					}
				}
			}
			rows = out
		}
	}
	res.rows = rows

	if len(plan.orderBy) == 0 && plan.limit == nil && plan.offset == nil {
		return res, nil
	}

	const tmpCTEName = "__w7_setop_res"
	prevTmp, hadPrev := ec.ctes[tmpCTEName]
	ec.ctes[tmpCTEName] = res
	defer func() {
		if hadPrev {
			ec.ctes[tmpCTEName] = prevTmp
		} else {
			delete(ec.ctes, tmpCTEName)
		}
	}()
	return ec.evalSelect(&SelectStmt{
		Select:      []SelectItem{{Star: true}},
		From:        TableRef{Name: tmpCTEName},
		OrderBy:     plan.orderBy,
		Limit:       plan.limit,
		Offset:      plan.offset,
		Locking:     plan.locking,
		HasExtended: true,
	}, outer)
}

func expandValuesSetOpFuncs(snap *funcCatalogSnapshot, so *valuesSetOp) (*valuesSetOp, bool, error) {
	if so == nil {
		return nil, false, nil
	}
	changed := false
	cp := *so
	if out, ch, err := mapSliceCOW(so.branches, func(br valuesSetOpBranch) (valuesSetOpBranch, bool, error) {
		rhs, c, err := expandSelectStmtFuncs(snap, br.rhs)
		if err != nil || !c {
			return br, false, err
		}
		br.rhs = rhs
		return br, true, nil
	}); err != nil {
		return nil, false, err
	} else if ch {
		cp.branches, changed = out, true
	}
	if out, ch, err := mapSliceCOW(so.orderBy, func(o OrderByItem) (OrderByItem, bool, error) {
		ex, c, err := expandExprFuncs(snap, o.Expr, 0)
		if err != nil || !c {
			return o, false, err
		}
		o.Expr = ex
		return o, true, nil
	}); err != nil {
		return nil, false, err
	} else if ch {
		cp.orderBy, changed = out, true
	}
	if l, ch, err := expandExprFuncs(snap, so.limit, 0); err != nil {
		return nil, false, err
	} else if ch {
		cp.limit, changed = l, true
	}
	if o, ch, err := expandExprFuncs(snap, so.offset, 0); err != nil {
		return nil, false, err
	} else if ch {
		cp.offset, changed = o, true
	}
	if !changed {
		return so, false, nil
	}
	return &cp, true, nil
}

func allRowsNullOrMissing(rows [][]query.Value, colIdx int) bool {
	for _, r := range rows {
		if colIdx < len(r) && !r[colIdx].IsNullOrMissing() {
			return false
		}
	}
	return true
}

func decodedStringRowsForCol(decoded [][]int, colIdx int) []int {
	if colIdx < 0 || colIdx >= len(decoded) {
		return nil
	}
	return decoded[colIdx]
}

func allNonNullValidJSONStrings(rows [][]query.Value, colIdx int) bool {
	return allNonNullValidJSONStringsExcept(rows, colIdx, nil)
}

func allNonNullValidJSONStringsExcept(rows [][]query.Value, colIdx int, skip []int) bool {
	var skipSet map[int]struct{}
	if len(skip) > 0 {
		skipSet = make(map[int]struct{}, len(skip))
		for _, ri := range skip {
			skipSet[ri] = struct{}{}
		}
	}
	sawAny := false
	for ri, r := range rows {
		if skipSet != nil {
			if _, ignored := skipSet[ri]; ignored {
				continue
			}
		}
		if colIdx >= len(r) || r[colIdx].IsNullOrMissing() {
			continue
		}
		if r[colIdx].Kind != query.KindString || !json.Valid(r[colIdx].Bytes) {
			return false
		}
		sawAny = true
	}
	return sawAny
}

func encodeDecodedJSONStringCol(rows [][]query.Value, colIdx int) [][]query.Value {
	var out [][]query.Value
	for ri, r := range rows {
		if colIdx >= len(r) || r[colIdx].Kind != query.KindString {
			continue
		}
		quoted, err := json.Marshal(r[colIdx].AsString())
		if err != nil {
			continue
		}
		if out == nil {
			out = make([][]query.Value, len(rows))
			copy(out, rows)
		}
		rowCopy := slices.Clone(r)
		rowCopy[colIdx] = query.StringValue(string(quoted))
		out[ri] = rowCopy
	}
	if out != nil {
		return out
	}
	return rows
}
