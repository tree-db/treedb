package sql

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"unsafe"

	"treedb.dev/collections"
	"treedb.dev/internal/ordinalset"
	"treedb.dev/query"
)

// scalarAggEntry stores one grouped correlation key tuple and its aggregate value.
type scalarAggEntry struct {
	key []query.Value
	val query.Value
}

// resolvedScalarAggSubqueryExpr is an internal resolved AST node representing a
// decorrelated correlated scalar aggregate subquery evaluated via a single
// hash-grouped inner pass.
type resolvedScalarAggSubqueryExpr struct {
	OuterExprs []Expr
	Int64Map   map[int64]query.Value
	ValMap     map[uint64][]scalarAggEntry
	EmptyVal   query.Value
}

func (*resolvedScalarAggSubqueryExpr) exprNode() {}

// lookupInt64ProbeKey converts an outer probe value to an int64 lookup key
// matching query.CompareValues(..., query.NullSemanticsSQL) against KindInt64.
func lookupInt64ProbeKey(v query.Value) (int64, bool) {
	switch v.Kind {
	case query.KindInt64, query.KindDateTime:
		return v.I64, true
	case query.KindUint64:
		if v.U64 <= math.MaxInt64 {
			return int64(v.U64), true
		}
		return 0, false
	case query.KindFloat64:
		f := v.F64
		if !math.IsNaN(f) && !math.IsInf(f, 0) && math.Trunc(f) == f && f >= float64(math.MinInt64) && f < 0x1p63 {
			return int64(f), true
		}
		return 0, false
	default:
		return 0, false
	}
}

// canUseNativeDecorrelatedInner reports whether an inner decorrelated GROUP BY
// SELECT is eligible to try TreeDB's native columnar fast path.
func (ec *extendedExecCtx) canUseNativeDecorrelatedInner(stmt *SelectStmt) bool {
	if stmt == nil || ec.loadTable != nil {
		return false
	}
	if len(stmt.With) > 0 || stmt.setOp != nil || stmt.recursive != nil || stmt.Values != nil {
		return false
	}
	if stmt.From.Name == "" || stmt.From.Subquery != nil || stmt.From.TableFunc != nil {
		return false
	}
	if stmt.Join != nil || len(stmt.ExtraJoins) > 0 || stmt.Unnest != nil {
		return false
	}
	if _, isCTE := ec.ctes[stmt.From.Name]; isCTE {
		return false
	}
	if selectExprsNeedExtended(stmt) {
		return false
	}
	alias := stmt.From.Alias
	if alias == "" {
		alias = stmt.From.Name
	}
	for _, item := range stmt.Select {
		if !item.Star && exprHasRootJSONExtract(item.Expr, alias, stmt.From.Name) {
			return false
		}
	}
	if exprHasRootJSONExtract(stmt.Where, alias, stmt.From.Name) {
		return false
	}
	return true
}

// evalDecorrelatedInner executes a decorrelated inner GROUP BY query, using
// TreeDB's native columnar engine when eligible and falling back cleanly to the
// extended executor if native compilation returns ErrUnsupportedSQL.
func (ec *extendedExecCtx) evalDecorrelatedInner(innerCopy *SelectStmt) (*memTable, error) {
	if err := ec.ctx.Err(); err != nil {
		return nil, err
	}
	if ec.canUseNativeDecorrelatedInner(innerCopy) {
		nativeCopy := *innerCopy
		nativeCopy.HasExtended = false
		tbl, err := ec.evalSelect(&nativeCopy, nil)
		if err == nil {
			return tbl, nil
		}
		if !errors.Is(err, ErrUnsupportedSQL) {
			return nil, err
		}
	}
	extCopy := *innerCopy
	extCopy.HasExtended = true
	return ec.evalSelect(&extCopy, nil)
}

func exprHasRootJSONExtract(e Expr, alias, tableName string) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *JSONPathExpr:
		if id, ok := n.Target.(*IdentExpr); ok && len(id.Parts) == 1 {
			if id.Parts[0] == alias || id.Parts[0] == tableName {
				return true
			}
		}
		return exprHasRootJSONExtract(n.Target, alias, tableName)
	case *FuncExpr:
		if n.Name == "JSON_EXTRACT" && len(n.Args) > 0 {
			if id, ok := n.Args[0].(*IdentExpr); ok && len(id.Parts) == 1 {
				if id.Parts[0] == alias || id.Parts[0] == tableName {
					return true
				}
			}
		}
		for _, a := range n.Args {
			if exprHasRootJSONExtract(a, alias, tableName) {
				return true
			}
		}
	case *BinaryExpr:
		return exprHasRootJSONExtract(n.Left, alias, tableName) || exprHasRootJSONExtract(n.Right, alias, tableName)
	case *UnaryExpr:
		return exprHasRootJSONExtract(n.Child, alias, tableName)
	case *CastExpr:
		return exprHasRootJSONExtract(n.Expr, alias, tableName)
	case *BetweenExpr:
		return exprHasRootJSONExtract(n.Child, alias, tableName) || exprHasRootJSONExtract(n.Low, alias, tableName) || exprHasRootJSONExtract(n.High, alias, tableName)
	case *InExpr:
		if exprHasRootJSONExtract(n.Child, alias, tableName) {
			return true
		}
		for _, item := range n.List {
			if exprHasRootJSONExtract(item, alias, tableName) {
				return true
			}
		}
	case *InSubqueryExpr:
		return exprHasRootJSONExtract(n.Child, alias, tableName)
	case *LikeExpr:
		return exprHasRootJSONExtract(n.Child, alias, tableName) || exprHasRootJSONExtract(n.Pattern, alias, tableName)
	case *CaseExpr:
		if exprHasRootJSONExtract(n.Operand, alias, tableName) || exprHasRootJSONExtract(n.Else, alias, tableName) {
			return true
		}
		for _, w := range n.Whens {
			if exprHasRootJSONExtract(w.Cond, alias, tableName) || exprHasRootJSONExtract(w.Result, alias, tableName) {
				return true
			}
		}
	case *ArrayExpr:
		for _, el := range n.Elements {
			if exprHasRootJSONExtract(el, alias, tableName) {
				return true
			}
		}
	case *SubscriptExpr:
		return exprHasRootJSONExtract(n.Target, alias, tableName) || exprHasRootJSONExtract(n.Index, alias, tableName)
	}
	return false
}

func isVolatileDecorrelateFuncName(name string) bool {
	upper := strings.TrimPrefix(strings.ToUpper(name), "PG_CATALOG.")
	switch upper {
	case "RANDOM", "GEN_RANDOM_UUID", "UUID_GENERATE_V4",
		"NOW", "CURRENT_TIMESTAMP", "CLOCK_TIMESTAMP", "STATEMENT_TIMESTAMP", "TRANSACTION_TIMESTAMP",
		"TIMEOFDAY", "NEXTVAL", "SETVAL", "CURRVAL", "LASTVAL",
		"SET_CONFIG", "CURRENT_SETTING",
		"PG_SLEEP", "PG_SLEEP_FOR", "PG_SLEEP_UNTIL", "PG_CANCEL_BACKEND", "PG_TERMINATE_BACKEND",
		"PG_RELOAD_CONF", "PG_ROTATE_LOGFILE", "TXID_CURRENT":
		return true
	}
	return strings.HasPrefix(upper, "PG_ADVISORY") || strings.HasPrefix(upper, "PG_TRY_ADVISORY")
}

// exprIsVolatileForDecorrelate reports whether e contains a volatile function
// or subquery such that duplicating e into an additional IS NOT NULL predicate
// could observe different values or side effects.
func exprIsVolatileForDecorrelate(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *FuncExpr:
		if isVolatileDecorrelateFuncName(n.Name) {
			return true
		}
		for _, a := range n.Args {
			if exprIsVolatileForDecorrelate(a) {
				return true
			}
		}
		for _, ob := range n.OrderBy {
			if exprIsVolatileForDecorrelate(ob.Expr) {
				return true
			}
		}
		for _, ob := range n.WithinGroup {
			if exprIsVolatileForDecorrelate(ob.Expr) {
				return true
			}
		}
		return false
	case *WindowExpr:
		if n.Func != nil && exprIsVolatileForDecorrelate(n.Func) {
			return true
		}
		if n.Over != nil {
			for _, pb := range n.Over.PartitionBy {
				if exprIsVolatileForDecorrelate(pb) {
					return true
				}
			}
			for _, ob := range n.Over.OrderBy {
				if exprIsVolatileForDecorrelate(ob.Expr) {
					return true
				}
			}
			if n.Over.Frame != nil {
				if exprIsVolatileForDecorrelate(n.Over.Frame.Start.Offset) || exprIsVolatileForDecorrelate(n.Over.Frame.End.Offset) {
					return true
				}
			}
		}
		return false
	case *SubqueryExpr, *ExistsExpr, *InSubqueryExpr:
		return true
	case *BinaryExpr:
		return exprIsVolatileForDecorrelate(n.Left) || exprIsVolatileForDecorrelate(n.Right)
	case *UnaryExpr:
		return exprIsVolatileForDecorrelate(n.Child)
	case *CastExpr:
		return exprIsVolatileForDecorrelate(n.Expr)
	case *BetweenExpr:
		return exprIsVolatileForDecorrelate(n.Child) || exprIsVolatileForDecorrelate(n.Low) || exprIsVolatileForDecorrelate(n.High)
	case *InExpr:
		if exprIsVolatileForDecorrelate(n.Child) {
			return true
		}
		for _, item := range n.List {
			if exprIsVolatileForDecorrelate(item) {
				return true
			}
		}
		return false
	case *LikeExpr:
		return exprIsVolatileForDecorrelate(n.Child) || exprIsVolatileForDecorrelate(n.Pattern)
	case *CaseExpr:
		if exprIsVolatileForDecorrelate(n.Operand) || exprIsVolatileForDecorrelate(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprIsVolatileForDecorrelate(w.Cond) || exprIsVolatileForDecorrelate(w.Result) {
				return true
			}
		}
		return false
	case *ArrayExpr:
		for _, el := range n.Elements {
			if exprIsVolatileForDecorrelate(el) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprIsVolatileForDecorrelate(n.Target) || exprIsVolatileForDecorrelate(n.Index)
	case *JSONPathExpr:
		return exprIsVolatileForDecorrelate(n.Target)
	default:
		return false
	}
}

// selectHasVolatileDecorrelate reports whether sub contains any volatile
// expression in its FROM/JOIN/CTE/WHERE/SELECT clauses whose result cannot
// safely be evaluated once and shared across outer rows.
func selectHasVolatileDecorrelate(sub *SelectStmt) bool {
	if sub == nil {
		return false
	}
	for _, cte := range sub.With {
		if selectHasVolatileDecorrelate(cte.Query) {
			return true
		}
	}
	if sub.From.Subquery != nil && selectHasVolatileDecorrelate(sub.From.Subquery) {
		return true
	}
	if sub.From.TableFunc != nil {
		if isVolatileDecorrelateFuncName(sub.From.TableFunc.Name) {
			return true
		}
		for _, arg := range sub.From.TableFunc.Args {
			if exprIsVolatileForDecorrelate(arg) {
				return true
			}
		}
	}
	checkJoin := func(j *JoinClause) bool {
		if j == nil {
			return false
		}
		if j.Subquery != nil && selectHasVolatileDecorrelate(j.Subquery) {
			return true
		}
		if j.TableFunc != nil {
			if isVolatileDecorrelateFuncName(j.TableFunc.Name) {
				return true
			}
			for _, arg := range j.TableFunc.Args {
				if exprIsVolatileForDecorrelate(arg) {
					return true
				}
			}
		}
		return exprIsVolatileForDecorrelate(j.OnExpr)
	}
	if checkJoin(sub.Join) {
		return true
	}
	for _, ej := range sub.ExtraJoins {
		if checkJoin(ej) {
			return true
		}
	}
	if exprIsVolatileForDecorrelate(sub.Where) {
		return true
	}
	for _, item := range sub.Select {
		if !item.Star && exprIsVolatileForDecorrelate(item.Expr) {
			return true
		}
	}
	if exprIsVolatileForDecorrelate(sub.Having) {
		return true
	}
	for _, ge := range sub.GroupBy {
		if exprIsVolatileForDecorrelate(ge) {
			return true
		}
	}
	for _, ob := range sub.OrderBy {
		if exprIsVolatileForDecorrelate(ob.Expr) {
			return true
		}
	}
	for _, row := range sub.Values {
		for _, ve := range row {
			if exprIsVolatileForDecorrelate(ve) {
				return true
			}
		}
	}
	if sub.setOp != nil {
		for _, br := range sub.setOp.branches {
			if selectHasVolatileDecorrelate(br.rhs) {
				return true
			}
		}
		for _, ob := range sub.setOp.orderBy {
			if exprIsVolatileForDecorrelate(ob.Expr) {
				return true
			}
		}
	}
	if sub.recursive != nil && selectHasVolatileDecorrelate(sub.recursive.term) {
		return true
	}
	return false
}

// isNativePushdownOuterExpr reports whether outerExpr can safely be duplicated
// into `outerExpr IS NOT NULL AND outerExpr IN (...)` / `outerExpr IS NULL OR
// outerExpr NOT IN (...)` for native columnar execution.
func isNativePushdownOuterExpr(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr, *LiteralExpr, *ParamExpr:
		return true
	case *BinaryExpr:
		return isNativePushdownOuterExpr(n.Left) && isNativePushdownOuterExpr(n.Right)
	case *UnaryExpr:
		return isNativePushdownOuterExpr(n.Child)
	case *CastExpr:
		return isNativePushdownOuterExpr(n.Expr)
	case *CaseExpr:
		if n.Operand != nil && !isNativePushdownOuterExpr(n.Operand) {
			return false
		}
		if n.Else != nil && !isNativePushdownOuterExpr(n.Else) {
			return false
		}
		for _, w := range n.Whens {
			if !isNativePushdownOuterExpr(w.Cond) || !isNativePushdownOuterExpr(w.Result) {
				return false
			}
		}
		return true
	case *FuncExpr:
		if strings.EqualFold(n.Name, "JSON_EXTRACT") || isVolatileDecorrelateFuncName(n.Name) {
			return false
		}
		for _, a := range n.Args {
			if !isNativePushdownOuterExpr(a) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func isNativeInListScalarValue(v query.Value) bool {
	switch v.Kind {
	case query.KindInt64, query.KindUint64, query.KindFloat64, query.KindString, query.KindBool, query.KindDateTime:
		return true
	default:
		return false
	}
}

// buildDecorrelatedExistsExpr evaluates a correlated equi-predicate EXISTS /
// NOT EXISTS subquery once using grouped distinct key extraction (pushing down
// onto TreeDB's columnar GROUP BY when eligible) and builds either a native
// IN / NOT IN predicate (with exact SQL NULL guards) or an O(1) resolvedExistsExpr.
func (ec *extendedExecCtx) buildDecorrelatedExistsExpr(
	sub *SelectStmt,
	innerOnly []Expr,
	innerCorrExprs []Expr,
	outerCorrExprs []Expr,
	negated bool,
	allowNativeInRewrite bool,
	outerUUIDCol func(*IdentExpr) bool,
) (Expr, error) {
	if err := ec.ctx.Err(); err != nil {
		return nil, err
	}

	// Do not share volatile inner results across outer rows (each outer row must
	// draw independently rather than reusing one materialized key set).
	if selectHasVolatileDecorrelate(sub) {
		return nil, fmt.Errorf("%w: correlated EXISTS with volatile inner expressions is not supported", ErrUnsupportedSQL)
	}
	for _, e := range innerOnly {
		if exprIsVolatileForDecorrelate(e) {
			return nil, fmt.Errorf("%w: correlated EXISTS with volatile inner expressions is not supported", ErrUnsupportedSQL)
		}
	}
	for _, ie := range innerCorrExprs {
		if exprIsVolatileForDecorrelate(ie) {
			return nil, fmt.Errorf("%w: correlated EXISTS with volatile inner expressions is not supported", ErrUnsupportedSQL)
		}
	}

	outerDomain := cb1b5GetOuterDomain(ec.ctx)
	origCtx := ec.ctx
	ec.ctx = cb1b5ClearOuterDomain(origCtx)
	defer func() { ec.ctx = origCtx }()

	// Project inner correlation keys and push IS NOT NULL + positional GROUP BY
	// so NULL keys are discarded early and duplicates are collapsed inside the
	// inner columnar GROUP BY engine.
	k := len(innerCorrExprs)
	innerProj := make([]SelectItem, k)
	innerGroupBy := make([]Expr, k)
	whereConj := make([]Expr, 0, len(innerOnly)+k+4)
	whereConj = append(whereConj, innerOnly...)
	if outerDomain != nil {
		whereConj = append(whereConj, outerDomain.instantiate(ec, sub, innerCorrExprs, outerCorrExprs, outerUUIDCol)...)
	}
	for i, ie := range innerCorrExprs {
		innerProj[i] = SelectItem{Expr: ie, Alias: fmt.Sprintf("__corr_%d", i)}
		innerGroupBy[i] = &LiteralExpr{Val: query.Int64Value(int64(i + 1))}
		whereConj = append(whereConj, &UnaryExpr{Op: query.OpIsNotNull, Child: ie})
	}

	innerCopy := *sub
	innerCopy.Select = innerProj
	innerCopy.Where = combineAndConjuncts(whereConj)
	innerCopy.GroupBy = innerGroupBy
	innerCopy.Having = nil
	innerCopy.OrderBy = nil

	innerTbl, err := ec.evalDecorrelatedInner(&innerCopy)
	if err != nil {
		return nil, err
	}

	// Fast path when inner returns 0 non-null keys:
	// EXISTS is always FALSE, NOT EXISTS is always TRUE (including for NULL outer keys).
	if len(innerTbl.rows) == 0 {
		return &LiteralExpr{Val: query.BoolValue(negated)}, nil
	}

	// Single-key native pushdown rewrite:
	//   EXISTS     -> outerExpr IS NOT NULL AND outerExpr IN (v1, v2, ...)
	//   NOT EXISTS -> outerExpr IS NULL OR outerExpr NOT IN (v1, v2, ...)
	// Because the value list is non-empty and contains zero NULLs, both forms
	// preserve exact 2-valued SQL EXISTS / NOT EXISTS semantics under all
	// contexts (WHERE, AND, OR, NOT, NULL outer keys) while enabling TreeDB's
	// native columnar scan & colPredIntIn / colPredDictIn pushdown.
	// Skip when outerExpr has UUID type (IN literal compilation enforces strict
	// UUID syntax on inner TEXT values instead of returning non-match).
	if allowNativeInRewrite && k == 1 && isNativePushdownOuterExpr(outerCorrExprs[0]) && !isUUIDExpr(outerUUIDCol, outerCorrExprs[0]) {
		uniq, allScalar, uErr := ec.collectUniqueSingleKeyValues(innerTbl.rows)
		if uErr != nil {
			return nil, uErr
		}
		if allScalar {
			if len(uniq) == 0 {
				return &LiteralExpr{Val: query.BoolValue(negated)}, nil
			}
			var extraBytes int64
			for _, v := range uniq {
				if v.Kind == query.KindString {
					extraBytes += int64(len(v.Bytes))
				}
			}
			const perLitBytes = 96
			if err := ec.budget.addBytes(int64(len(uniq))*perLitBytes + extraBytes + 64); err != nil {
				return nil, err
			}
			litList := make([]Expr, len(uniq))
			for i, v := range uniq {
				litList[i] = &LiteralExpr{Val: v}
			}
			outerExpr := outerCorrExprs[0]
			if negated {
				return &BinaryExpr{
					Op:    query.OpOr,
					Left:  &UnaryExpr{Op: query.OpIsNull, Child: outerExpr},
					Right: &InExpr{Child: outerExpr, List: litList, Negated: true},
				}, nil
			}
			return &BinaryExpr{
				Op:    query.OpAnd,
				Left:  &UnaryExpr{Op: query.OpIsNotNull, Child: outerExpr},
				Right: &InExpr{Child: outerExpr, List: litList, Negated: false},
			}, nil
		}
	}

	// Single-key int64 Int64DomainSet fast path for extended memTable probes.
	if k == 1 && len(innerTbl.rows) > 64 {
		allInt64 := true
		intKeys := make([]int64, 0, len(innerTbl.rows))
		for i, r := range innerTbl.rows {
			if i&4095 == 0 {
				if err := ec.ctx.Err(); err != nil {
					return nil, err
				}
			}
			if len(r) == 0 || r[0].IsNullOrMissing() {
				continue
			}
			if r[0].Kind != query.KindInt64 {
				allInt64 = false
				break
			}
			intKeys = append(intKeys, r[0].I64)
		}
		if allInt64 {
			if len(intKeys) == 0 {
				return &LiteralExpr{Val: query.BoolValue(negated)}, nil
			}
			if ds, ok := ordinalset.NewInt64DomainSetWithNull(intKeys, false); ok {
				if err := ec.budget.addBytes(int64(ds.MemBytes()) + 64); err != nil {
					ds.Release()
					return nil, err
				}
				return &resolvedExistsExpr{
					OuterExprs:  outerCorrExprs,
					Int64Domain: ds,
					Negated:     negated,
				}, nil
			}
		}
	}

	// General deduplicated hash-set build (single or multi-key, any value kinds).
	keySet := make(map[uint64][][]query.Value, len(innerTbl.rows))
	var uniqueCount int64
	for i, r := range innerTbl.rows {
		if i&4095 == 0 {
			if err := ec.ctx.Err(); err != nil {
				return nil, err
			}
		}
		if len(r) < k {
			continue
		}
		hasNull := false
		for j := 0; j < k; j++ {
			if r[j].IsNullOrMissing() {
				hasNull = true
				break
			}
		}
		if hasNull {
			continue
		}
		tup := r[:k:k]
		h := query.HashValueTuple(tup)
		dup := false
		for _, existing := range keySet[h] {
			if valueTuplesEqual(existing, tup) {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		keySet[h] = append(keySet[h], tup)
		uniqueCount++
	}
	if uniqueCount == 0 {
		return &LiteralExpr{Val: query.BoolValue(negated)}, nil
	}
	if err := ec.budget.addBytes(uniqueCount*56 + 64); err != nil {
		return nil, err
	}

	return &resolvedExistsExpr{
		OuterExprs: outerCorrExprs,
		KeySet:     keySet,
		Negated:    negated,
	}, nil
}

func isExistsCmpOp(op query.BinaryOp) bool {
	switch op {
	case query.OpGt, query.OpGte, query.OpLt, query.OpLte, query.OpNeq:
		return true
	default:
		return false
	}
}

func flipExistsCmpOp(op query.BinaryOp) query.BinaryOp {
	switch op {
	case query.OpGt:
		return query.OpLt
	case query.OpGte:
		return query.OpLte
	case query.OpLt:
		return query.OpGt
	case query.OpLte:
		return query.OpGte
	default:
		return op
	}
}

func evalExistsCmpOp(op query.BinaryOp, innerVal, outerVal query.Value) bool {
	cmp, ok := query.CompareValues(innerVal, outerVal, query.NullSemanticsSQL)
	if !ok {
		return false
	}
	switch op {
	case query.OpGt:
		return cmp > 0
	case query.OpGte:
		return cmp >= 0
	case query.OpLt:
		return cmp < 0
	case query.OpLte:
		return cmp <= 0
	case query.OpNeq:
		return cmp != 0
	default:
		return false
	}
}

func evalExistsSingleCmpBound(op query.BinaryOp, minVal, maxVal, outerVal query.Value) bool {
	switch op {
	case query.OpGt, query.OpGte:
		return evalExistsCmpOp(op, maxVal, outerVal)
	case query.OpLt, query.OpLte:
		return evalExistsCmpOp(op, minVal, outerVal)
	case query.OpNeq:
		return evalExistsCmpOp(query.OpNeq, minVal, outerVal) || evalExistsCmpOp(query.OpNeq, maxVal, outerVal)
	default:
		return false
	}
}

// innerKeyIsUUID reports whether innerKey has declared UUID type on sub's
// source relation, or cannot be proven non-UUID (e.g. local WITH CTEs,
// wrapped expressions, joins/derived sources, or nil mgr).
func (ec *extendedExecCtx) innerKeyIsUUID(sub *SelectStmt, innerKey Expr) bool {
	if sub == nil || ec.mgr == nil || len(sub.With) > 0 {
		return true
	}
	id, ok := innerKey.(*IdentExpr)
	if !ok || len(id.Parts) == 0 || len(id.Parts) > 2 {
		return true
	}
	colName := id.Parts[len(id.Parts)-1]
	if sub.From.Name != "" && sub.From.Subquery == nil && sub.From.TableFunc == nil && sub.Join == nil && len(sub.ExtraJoins) == 0 && sub.Unnest == nil {
		alias := sub.From.Alias
		if alias == "" {
			alias = sub.From.Name
		}
		if len(id.Parts) == 2 {
			q := id.Parts[0]
			if q != alias && q != sub.From.Name && q != bareTableQualifier(sub.From.Name) {
				return true
			}
		}
		if cte, isCTE := ec.ctes[sub.From.Name]; isCTE {
			if slot, _, found := cte.resolveIdent(id); found && slot < len(cte.scalarTypes) {
				return isUUIDDeclaredType(cte.scalarTypes[slot])
			}
			return false
		}
		if col, err := ec.mgr.OpenCollection(sub.From.Name); err == nil {
			meta := col.Meta()
			if schema := meta.Options.RowSchema; schema != nil {
				if colDef, found := rowSchemaColumnByName(schema, colName); found {
					return colDef.Type == collections.RowColString && isUUIDDeclaredType(colDef.DeclaredType)
				}
			} else if dc := meta.Options.DocumentConstraints; dc != nil {
				if colDef, _, found := docConstraintsColumnByName(dc, colName); found {
					return colDef.Type == collections.RowColString && isUUIDDeclaredType(colDef.DeclaredType)
				}
			}
			return false
		}
	}
	// If the inner source is complex (joins/derived/tablefunc), conservatively
	// treat UUID check as unknown -> decline optional semi-join pushdown.
	return true
}

// buildOuterSemiJoinFilter builds an IN (...) filter on innerKey using the
// distinct non-null scalar values of outerKey in outerTbl when outerTbl is
// small (<= 1024 rows). Returns empty=true when outerTbl contains no non-null
// matching values.
func (ec *extendedExecCtx) buildOuterSemiJoinFilter(
	sub *SelectStmt,
	innerKey, outerKey Expr,
	outerTbl *memTable,
	outerUUIDCol func(*IdentExpr) bool,
) (filter Expr, empty bool, ok bool) {
	const maxSemiJoinOuterRows = 1024
	if outerTbl == nil || len(outerTbl.rows) == 0 || len(outerTbl.rows) > maxSemiJoinOuterRows {
		return nil, false, false
	}
	if exprIsVolatileForDecorrelate(outerKey) || isUUIDExpr(outerUUIDCol, outerKey) ||
		isFixedCharCastExpr(innerKey) || isFixedCharCastExpr(outerKey) || ec.innerKeyIsUUID(sub, innerKey) {
		return nil, false, false
	}
	ce, err := compileMemExpr(outerKey, outerTbl, ec.params)
	if err != nil {
		return nil, false, false
	}
	// Skip pushdown if outerKey is a UUID column on the materialized outer table.
	if id, isIdent := outerKey.(*IdentExpr); isIdent {
		if slot, _, found := outerTbl.resolveIdent(id); found && slot < len(outerTbl.scalarTypes) && isUUIDDeclaredType(outerTbl.scalarTypes[slot]) {
			return nil, false, false
		}
	}
	seen := make(map[uint64][]query.Value, len(outerTbl.rows))
	uniq := make([]query.Value, 0, len(outerTbl.rows))
	const maxSemiJoinBytes = 64 << 10
	var totalBytes int64
	for _, row := range outerTbl.rows {
		v, err := ce.eval(row)
		if err != nil {
			return nil, false, false
		}
		if v.IsNullOrMissing() {
			continue
		}
		if !isNativeInListScalarValue(v) {
			return nil, false, false
		}
		if v.Kind == query.KindString {
			totalBytes += int64(len(v.Bytes))
			if totalBytes > maxSemiJoinBytes {
				return nil, false, false
			}
		}
		h := query.HashValue(v)
		dup := false
		for _, existing := range seen[h] {
			if cmp, cok := query.CompareValues(existing, v, query.NullSemanticsSQL); cok && cmp == 0 {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		seen[h] = append(seen[h], v)
		uniq = append(uniq, v)
	}
	if len(uniq) == 0 {
		return nil, true, true
	}
	litList := make([]Expr, len(uniq))
	for i, v := range uniq {
		litList[i] = &LiteralExpr{Val: v}
	}
	return &InExpr{Child: innerKey, List: litList}, false, true
}

func normalizeUUIDCmpASTOperand(e Expr) (Expr, error) {
	if lit, ok := e.(*LiteralExpr); ok && !lit.Val.IsNullOrMissing() {
		if lit.Val.Kind != query.KindString {
			return nil, &SQLStateError{
				Code:    "42883",
				Message: fmt.Sprintf("operator does not exist: uuid vs %s", lit.Val.Kind),
			}
		}
		norm, ok := query.NormalizeUUID(lit.Val.AsString())
		if !ok {
			return nil, &SQLStateError{
				Code:    sqlStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type uuid: %q", lit.Val.AsString()),
			}
		}
		return &LiteralExpr{Val: query.StringValue(norm)}, nil
	}
	if p, ok := e.(*ParamExpr); ok {
		return &CastExpr{Expr: p, TargetType: "UUID"}, nil
	}
	return e, nil
}

func isStringLitOrParam(e Expr) bool {
	if lit, ok := e.(*LiteralExpr); ok && !lit.Val.IsNullOrMissing() && lit.Val.Kind == query.KindString {
		return true
	}
	_, isParam := e.(*ParamExpr)
	return isParam
}

// innerColUUIDLookup returns a column UUID lookup function for sub's FROM
// source plus resolved=false when sub has local WITH CTEs or complex FROM/JOIN
// sources whose column types cannot be resolved reliably.
func (ec *extendedExecCtx) innerColUUIDLookup(sub *SelectStmt) (func(*IdentExpr) bool, bool) {
	if sub == nil || ec.mgr == nil || len(sub.With) > 0 {
		return nil, false
	}
	if sub.From.Name == "" || sub.From.Subquery != nil || sub.From.TableFunc != nil || sub.Join != nil || len(sub.ExtraJoins) > 0 || sub.Unnest != nil {
		return nil, false
	}
	alias := sub.From.Alias
	if alias == "" {
		alias = sub.From.Name
	}
	bareFrom := bareTableQualifier(sub.From.Name)
	matchesQual := func(id *IdentExpr) bool {
		if len(id.Parts) == 0 || len(id.Parts) > 2 {
			return false
		}
		if len(id.Parts) == 2 {
			q := id.Parts[0]
			if q != alias && q != sub.From.Name && q != bareFrom {
				return false
			}
		}
		return true
	}
	if cte, isCTE := ec.ctes[sub.From.Name]; isCTE {
		return func(id *IdentExpr) bool {
			if !matchesQual(id) {
				return false
			}
			if slot, _, found := cte.resolveIdent(id); found && slot < len(cte.scalarTypes) {
				return isUUIDDeclaredType(cte.scalarTypes[slot])
			}
			return false
		}, true
	}
	col, err := ec.mgr.OpenCollection(sub.From.Name)
	if err != nil {
		return nil, false
	}
	meta := col.Meta()
	if schema := meta.Options.RowSchema; schema != nil {
		return func(id *IdentExpr) bool {
			if !matchesQual(id) {
				return false
			}
			colDef, found := rowSchemaColumnByName(schema, id.Parts[len(id.Parts)-1])
			return found && colDef.Type == collections.RowColString && isUUIDDeclaredType(colDef.DeclaredType)
		}, true
	}
	if dc := meta.Options.DocumentConstraints; dc != nil {
		return func(id *IdentExpr) bool {
			if !matchesQual(id) {
				return false
			}
			colDef, _, found := docConstraintsColumnByName(dc, id.Parts[len(id.Parts)-1])
			return found && colDef.Type == collections.RowColString && isUUIDDeclaredType(colDef.DeclaredType)
		}, true
	}
	return nil, true
}

// buildDecorrelatedExistsCmpExpr evaluates a correlated EXISTS / NOT EXISTS
// subquery containing at least one equality correlation predicate (k >= 1) and
// one or more non-equality comparison predicates (>, >=, <, <=, !=).
//
// For the common single-comparison case (m == 1), it pushes MIN/MAX aggregation
// into the inner GROUP BY engine for O(1) memory and O(1) probe per outer key
// (falling back to distinct-tuple grouping if MIN/MAX is unsupported for the
// column type). When outerTbl is small (e.g. LIMIT 50 in q004), it also pushes
// an IN (...) semi-join filter on the equality key into the inner scan.
func (ec *extendedExecCtx) buildDecorrelatedExistsCmpExpr(
	sub *SelectStmt,
	innerOnly []Expr,
	innerCorrExprs []Expr,
	outerCorrExprs []Expr,
	cmpInnerExprs []Expr,
	cmpOps []query.BinaryOp,
	cmpOuterExprs []Expr,
	negated bool,
	outerTbl *memTable,
	outerUUIDCol func(*IdentExpr) bool,
) (Expr, error) {
	if err := ec.ctx.Err(); err != nil {
		return nil, err
	}
	if selectHasVolatileDecorrelate(sub) {
		return nil, fmt.Errorf("%w: correlated EXISTS with volatile inner expressions is not supported", ErrUnsupportedSQL)
	}
	for _, e := range innerOnly {
		if exprIsVolatileForDecorrelate(e) {
			return nil, fmt.Errorf("%w: correlated EXISTS with volatile inner expressions is not supported", ErrUnsupportedSQL)
		}
	}
	for _, ie := range innerCorrExprs {
		if containsNonWindowAggregate(ie) || exprContainsWindow(ie) || exprIsVolatileForDecorrelate(ie) {
			return nil, fmt.Errorf("%w: correlated EXISTS with invalid inner predicate is not supported", ErrUnsupportedSQL)
		}
	}
	for _, ce := range cmpInnerExprs {
		if containsNonWindowAggregate(ce) || exprContainsWindow(ce) || exprIsVolatileForDecorrelate(ce) {
			return nil, fmt.Errorf("%w: correlated EXISTS with invalid inner comparison predicate is not supported", ErrUnsupportedSQL)
		}
	}
	for _, oe := range cmpOuterExprs {
		if exprIsVolatileForDecorrelate(oe) {
			return nil, fmt.Errorf("%w: correlated EXISTS with volatile outer comparison expression is not supported", ErrUnsupportedSQL)
		}
	}
	outerTblUUIDCol := func(id *IdentExpr) bool {
		if outerUUIDCol != nil && outerUUIDCol(id) {
			return true
		}
		if outerTbl != nil {
			if slot, _, found := outerTbl.resolveIdent(id); found && slot < len(outerTbl.scalarTypes) {
				return isUUIDDeclaredType(outerTbl.scalarTypes[slot])
			}
		}
		return false
	}
	innerUUIDCol, innerUUIDResolved := ec.innerColUUIDLookup(sub)
	normCmpInner := make([]Expr, len(cmpInnerExprs))
	normCmpOuter := make([]Expr, len(cmpOuterExprs))
	copy(normCmpInner, cmpInnerExprs)
	copy(normCmpOuter, cmpOuterExprs)
	for j := range cmpInnerExprs {
		innerIsUUID := isUUIDExpr(innerUUIDCol, normCmpInner[j])
		outerIsUUID := isUUIDExpr(outerTblUUIDCol, normCmpOuter[j])
		if outerIsUUID {
			nr, err := normalizeUUIDCmpASTOperand(normCmpInner[j])
			if err != nil {
				return nil, err
			}
			normCmpInner[j] = nr
		}
		if innerIsUUID {
			nl, err := normalizeUUIDCmpASTOperand(normCmpOuter[j])
			if err != nil {
				return nil, err
			}
			normCmpOuter[j] = nl
		}
		if !innerUUIDResolved && !innerIsUUID && !outerIsUUID && isStringLitOrParam(normCmpOuter[j]) {
			return nil, fmt.Errorf("%w: correlated EXISTS inequality with unresolved inner type and string literal/param is not supported", ErrUnsupportedSQL)
		}
	}
	cmpInnerExprs = normCmpInner
	cmpOuterExprs = normCmpOuter

	k := len(innerCorrExprs)
	m := len(cmpInnerExprs)

	var eqTrimFixedChar []bool
	anyEqTrimFixedChar := false
	for i := 0; i < k; i++ {
		if isFixedCharCastExpr(innerCorrExprs[i]) && isFixedCharCastExpr(outerCorrExprs[i]) {
			if eqTrimFixedChar == nil {
				eqTrimFixedChar = make([]bool, k)
			}
			eqTrimFixedChar[i] = true
			anyEqTrimFixedChar = true
		}
	}
	var cmpTrimFixedChar []bool
	anyTrimFixedChar := false
	for j := 0; j < m; j++ {
		if isFixedCharCastExpr(cmpInnerExprs[j]) && isFixedCharCastExpr(cmpOuterExprs[j]) {
			if cmpTrimFixedChar == nil {
				cmpTrimFixedChar = make([]bool, m)
			}
			cmpTrimFixedChar[j] = true
			anyTrimFixedChar = true
		}
	}

	outerDomain := cb1b5GetOuterDomain(ec.ctx)
	origCtx := ec.ctx
	ec.ctx = cb1b5ClearOuterDomain(origCtx)
	defer func() { ec.ctx = origCtx }()

	whereConj := make([]Expr, 0, len(innerOnly)+k+m+5)
	whereConj = append(whereConj, innerOnly...)
	if outerDomain != nil {
		whereConj = append(whereConj, outerDomain.instantiate(ec, sub, innerCorrExprs, outerCorrExprs, outerUUIDCol)...)
	}
	for _, ie := range innerCorrExprs {
		whereConj = append(whereConj, &UnaryExpr{Op: query.OpIsNotNull, Child: ie})
	}
	for _, ce := range cmpInnerExprs {
		whereConj = append(whereConj, &UnaryExpr{Op: query.OpIsNotNull, Child: ce})
	}
	if k == 1 && outerTbl != nil {
		if semi, empty, ok := ec.buildOuterSemiJoinFilter(sub, innerCorrExprs[0], outerCorrExprs[0], outerTbl, outerUUIDCol); ok {
			if empty {
				return &LiteralExpr{Val: query.BoolValue(negated)}, nil
			}
			whereConj = append(whereConj, semi)
		}
	}

	combinedWhere := combineAndConjuncts(whereConj)
	valSize := int64(unsafe.Sizeof(query.Value{}))

	// Fast path for a single non-equality predicate: push MIN/MAX per eqKey.
	// Skip when fixed-width CHAR trailing-space trimming applies so MIN/MAX
	// bounds are never ordered on un-trimmed padding.
	if m == 1 && !anyTrimFixedChar {
		op := cmpOps[0]
		needMin := op == query.OpLt || op == query.OpLte || op == query.OpNeq
		needMax := op == query.OpGt || op == query.OpGte || op == query.OpNeq

		innerProj := make([]SelectItem, 0, k+2)
		innerGroupBy := make([]Expr, k)
		for i, ie := range innerCorrExprs {
			innerProj = append(innerProj, SelectItem{Expr: ie, Alias: fmt.Sprintf("__corr_%d", i)})
			innerGroupBy[i] = &LiteralExpr{Val: query.Int64Value(int64(i + 1))}
		}
		minCol, maxCol := -1, -1
		if needMin {
			minCol = len(innerProj)
			innerProj = append(innerProj, SelectItem{
				Expr:  &FuncExpr{Name: "MIN", Args: []Expr{cmpInnerExprs[0]}},
				Alias: "__cmp_min",
			})
		}
		if needMax {
			maxCol = len(innerProj)
			innerProj = append(innerProj, SelectItem{
				Expr:  &FuncExpr{Name: "MAX", Args: []Expr{cmpInnerExprs[0]}},
				Alias: "__cmp_max",
			})
		}

		innerCopy := *sub
		innerCopy.Select = innerProj
		innerCopy.Where = combinedWhere
		innerCopy.GroupBy = innerGroupBy
		innerCopy.Having = nil
		innerCopy.OrderBy = nil

		innerTbl, err := ec.evalDecorrelatedInner(&innerCopy)
		if err == nil {
			if len(innerTbl.rows) == 0 {
				return &LiteralExpr{Val: query.BoolValue(negated)}, nil
			}
			minWidth := k
			if needMin && minCol >= minWidth {
				minWidth = minCol + 1
			}
			if needMax && maxCol >= minWidth {
				minWidth = maxCol + 1
			}
			entries := make(map[uint64][]existsCmpEntry, len(innerTbl.rows))
			var count int64
			for i, r := range innerTbl.rows {
				if i&4095 == 0 {
					if err := ec.ctx.Err(); err != nil {
						return nil, err
					}
				}
				if len(r) < minWidth {
					continue
				}
				hasNull := false
				for j := 0; j < k; j++ {
					if r[j].IsNullOrMissing() {
						hasNull = true
						break
					}
				}
				if needMin && r[minCol].IsNullOrMissing() {
					hasNull = true
				}
				if needMax && r[maxCol].IsNullOrMissing() {
					hasNull = true
				}
				if hasNull {
					continue
				}
				key := r[:k:k]
				if anyEqTrimFixedChar {
					kCopy := make([]query.Value, k)
					for j := 0; j < k; j++ {
						if eqTrimFixedChar[j] {
							kCopy[j] = trimTrailingSpacesValue(key[j])
						} else {
							kCopy[j] = key[j]
						}
					}
					key = kCopy
				}
				var entry existsCmpEntry
				entry.key = key
				if needMin {
					entry.minVal = r[minCol]
				}
				if needMax {
					entry.maxVal = r[maxCol]
				}
				h := query.HashValueTuple(key)
				bucket := entries[h]
				foundIdx := -1
				for idx := range bucket {
					if valueTuplesEqual(bucket[idx].key, key) {
						foundIdx = idx
						break
					}
				}
				if foundIdx >= 0 {
					if needMin {
						if cmp, ok := query.CompareValues(entry.minVal, bucket[foundIdx].minVal, query.NullSemanticsSQL); ok && cmp < 0 {
							bucket[foundIdx].minVal = entry.minVal
						}
					}
					if needMax {
						if cmp, ok := query.CompareValues(entry.maxVal, bucket[foundIdx].maxVal, query.NullSemanticsSQL); ok && cmp > 0 {
							bucket[foundIdx].maxVal = entry.maxVal
						}
					}
					continue
				}
				entries[h] = append(bucket, entry)
				count++
				if err := ec.budget.addBytes(int64(unsafe.Sizeof(entry)) + int64(k)*valSize + 48); err != nil {
					return nil, err
				}
				if needMin {
					if extra := estimateValueBytes(entry.minVal) - valSize; extra > 0 {
						if err := ec.budget.addBytes(extra); err != nil {
							return nil, err
						}
					}
				}
				if needMax {
					if extra := estimateValueBytes(entry.maxVal) - valSize; extra > 0 {
						if err := ec.budget.addBytes(extra); err != nil {
							return nil, err
						}
					}
				}
			}
			if count == 0 {
				return &LiteralExpr{Val: query.BoolValue(negated)}, nil
			}
			return &resolvedExistsExpr{
				OuterExprs:       outerCorrExprs,
				EqTrimFixedChar:  eqTrimFixedChar,
				CmpOps:           cmpOps,
				CmpOuterExprs:    cmpOuterExprs,
				CmpTrimFixedChar: cmpTrimFixedChar,
				CmpEntries:       entries,
				Negated:          negated,
			}, nil
		}
		var se *SQLStateError
		if !errors.Is(err, ErrUnsupportedSQL) && !(errors.As(err, &se) && se.Code == "42883") {
			return nil, err
		}
	}

	// General path: GROUP BY (eqKeys..., cmpExprs...) to deduplicate tuples inside
	// the inner engine, then group distinct cmpTuples by eqKey.
	innerProj := make([]SelectItem, k+m)
	innerGroupBy := make([]Expr, k+m)
	for i, ie := range innerCorrExprs {
		innerProj[i] = SelectItem{Expr: ie, Alias: fmt.Sprintf("__corr_%d", i)}
		innerGroupBy[i] = &LiteralExpr{Val: query.Int64Value(int64(i + 1))}
	}
	for j, ce := range cmpInnerExprs {
		innerProj[k+j] = SelectItem{Expr: ce, Alias: fmt.Sprintf("__cmp_%d", j)}
		innerGroupBy[k+j] = &LiteralExpr{Val: query.Int64Value(int64(k + j + 1))}
	}
	innerCopy := *sub
	innerCopy.Select = innerProj
	innerCopy.Where = combinedWhere
	innerCopy.GroupBy = innerGroupBy
	innerCopy.Having = nil
	innerCopy.OrderBy = nil

	innerTbl, err := ec.evalDecorrelatedInner(&innerCopy)
	if err != nil {
		return nil, err
	}
	if len(innerTbl.rows) == 0 {
		return &LiteralExpr{Val: query.BoolValue(negated)}, nil
	}

	entries := make(map[uint64][]existsCmpEntry, len(innerTbl.rows))
	var count int64
	for i, r := range innerTbl.rows {
		if i&4095 == 0 {
			if err := ec.ctx.Err(); err != nil {
				return nil, err
			}
		}
		if len(r) < k+m {
			continue
		}
		hasNull := false
		for j := 0; j < k+m; j++ {
			if r[j].IsNullOrMissing() {
				hasNull = true
				break
			}
		}
		if hasNull {
			continue
		}
		key := r[:k:k]
		if anyEqTrimFixedChar {
			kCopy := make([]query.Value, k)
			for j := 0; j < k; j++ {
				if eqTrimFixedChar[j] {
					kCopy[j] = trimTrailingSpacesValue(key[j])
				} else {
					kCopy[j] = key[j]
				}
			}
			key = kCopy
		}
		ct := r[k : k+m : k+m]
		if anyTrimFixedChar {
			ctCopy := make([]query.Value, m)
			for j := 0; j < m; j++ {
				if cmpTrimFixedChar[j] {
					ctCopy[j] = trimTrailingSpacesValue(ct[j])
				} else {
					ctCopy[j] = ct[j]
				}
			}
			ct = ctCopy
		}
		var extra int64
		for _, v := range ct {
			if e := estimateValueBytes(v) - valSize; e > 0 {
				extra += e
			}
		}
		if err := ec.budget.addBytes(int64(m)*valSize + extra + 48); err != nil {
			return nil, err
		}
		h := query.HashValueTuple(key)
		bucket := entries[h]
		foundIdx := -1
		for idx := range bucket {
			if valueTuplesEqual(bucket[idx].key, key) {
				foundIdx = idx
				break
			}
		}
		if foundIdx >= 0 {
			bucket[foundIdx].tuples = append(bucket[foundIdx].tuples, ct)
		} else {
			if err := ec.budget.addBytes(int64(unsafe.Sizeof(existsCmpEntry{})) + int64(k)*valSize + 48); err != nil {
				return nil, err
			}
			entries[h] = append(bucket, existsCmpEntry{key: key, tuples: [][]query.Value{ct}})
		}
		count++
	}
	if count == 0 {
		return &LiteralExpr{Val: query.BoolValue(negated)}, nil
	}
	return &resolvedExistsExpr{
		OuterExprs:       outerCorrExprs,
		EqTrimFixedChar:  eqTrimFixedChar,
		CmpOps:           cmpOps,
		CmpOuterExprs:    cmpOuterExprs,
		CmpTrimFixedChar: cmpTrimFixedChar,
		CmpEntries:       entries,
		Negated:          negated,
	}, nil
}

func (ec *extendedExecCtx) collectUniqueSingleKeyValues(rows [][]query.Value) ([]query.Value, bool, error) {
	seen := make(map[uint64][]query.Value, len(rows))
	uniq := make([]query.Value, 0, len(rows))
	for i, r := range rows {
		if i&4095 == 0 {
			if err := ec.ctx.Err(); err != nil {
				return nil, false, err
			}
		}
		if len(r) == 0 || r[0].IsNullOrMissing() {
			continue
		}
		v := r[0]
		if !isNativeInListScalarValue(v) {
			return nil, false, nil
		}
		h := query.HashValue(v)
		dup := false
		for _, existing := range seen[h] {
			if cmp, ok := query.CompareValues(existing, v, query.NullSemanticsSQL); ok && cmp == 0 {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		seen[h] = append(seen[h], v)
		uniq = append(uniq, v)
	}
	return uniq, true, nil
}

func exprHasNativeWhereSubqueryCandidates(e Expr) (hasSubquery bool, ok bool) {
	return exprHasNativeSubqueryCandidates(e, true)
}

func exprHasNativeScalarSubqueryCandidates(e Expr) (hasSubquery bool, ok bool) {
	return exprHasNativeSubqueryCandidates(e, false)
}

// exprHasNativeSubqueryCandidates reports whether e contains at least one
// subquery node eligible for native pushdown and no WindowExpr or extended
// aggregate functions. When allowExistsIn is false (SELECT / HAVING), only
// scalar SubqueryExpr nodes are allowed.
func exprHasNativeSubqueryCandidates(e Expr, allowExistsIn bool) (hasSubquery bool, ok bool) {
	ok = true
	var walk func(cur Expr)
	walk = func(cur Expr) {
		if cur == nil || !ok {
			return
		}
		switch n := cur.(type) {
		case *ExistsExpr:
			if !allowExistsIn {
				ok = false
				return
			}
			hasSubquery = true
		case *SubqueryExpr:
			hasSubquery = true
		case *InSubqueryExpr:
			if !allowExistsIn {
				ok = false
				return
			}
			hasSubquery = true
			walk(n.Child)
		case *WindowExpr:
			ok = false
		case *BinaryExpr:
			walk(n.Left)
			walk(n.Right)
		case *UnaryExpr:
			walk(n.Child)
		case *BetweenExpr:
			walk(n.Child)
			walk(n.Low)
			walk(n.High)
		case *InExpr:
			walk(n.Child)
			for _, item := range n.List {
				walk(item)
			}
		case *LikeExpr:
			walk(n.Child)
			walk(n.Pattern)
		case *FuncExpr:
			if len(n.OrderBy) > 0 || len(n.WithinGroup) > 0 {
				ok = false
				return
			}
			switch n.Name {
			case "ARRAY_AGG", "STRING_AGG", "JSONB_AGG", "JSON_AGG", "PERCENTILE_CONT", "PERCENTILE_DISC":
				ok = false
				return
			}
			for _, a := range n.Args {
				walk(a)
			}
		case *CastExpr:
			walk(n.Expr)
		case *ArrayExpr:
			for _, el := range n.Elements {
				walk(el)
			}
		case *SubscriptExpr:
			walk(n.Target)
			walk(n.Index)
		case *CaseExpr:
			walk(n.Operand)
			walk(n.Else)
			for _, w := range n.Whens {
				walk(w.Cond)
				walk(w.Result)
			}
		case *JSONPathExpr:
			walk(n.Target)
		}
	}
	walk(e)
	return hasSubquery, ok
}

func (ec *extendedExecCtx) exprHasSupportedNativeWhereSubqueries(e Expr, outer *outerScope) (bool, error) {
	return ec.exprHasSupportedNativeSubqueries(e, outer, false)
}

func (ec *extendedExecCtx) exprHasSupportedNativeScalarSubqueries(e Expr, outer *outerScope) (bool, error) {
	return ec.exprHasSupportedNativeSubqueries(e, outer, true)
}

func (ec *extendedExecCtx) exprHasSupportedNativeSubqueries(e Expr, outer *outerScope, scalarOnly bool) (bool, error) {
	if e == nil {
		return true, nil
	}
	switch n := e.(type) {
	case *ExistsExpr:
		if scalarOnly {
			return false, nil
		}
		return true, nil
	case *SubqueryExpr:
		if scalarOnly && selectHasVolatileDecorrelate(n.Query) {
			return false, nil
		}
		innerAliases, innerCols, err := ec.resolveInnerScope(n.Query, outer, ec.ctes)
		if err != nil {
			return false, err
		}
		if selectRefsOuter(n.Query, outer, innerAliases, innerCols, ec.mgr, ec.ctes) {
			return false, nil
		}
		return true, nil
	case *InSubqueryExpr:
		if scalarOnly {
			return false, nil
		}
		ok, err := ec.exprHasSupportedNativeSubqueries(n.Child, outer, scalarOnly)
		if err != nil || !ok {
			return ok, err
		}
		innerAliases, innerCols, err := ec.resolveInnerScope(n.Query, outer, ec.ctes)
		if err != nil {
			return false, err
		}
		if selectRefsOuter(n.Query, outer, innerAliases, innerCols, ec.mgr, ec.ctes) {
			return false, nil
		}
		return true, nil
	case *WindowExpr:
		return false, nil
	case *BinaryExpr:
		ok, err := ec.exprHasSupportedNativeSubqueries(n.Left, outer, scalarOnly)
		if err != nil || !ok {
			return ok, err
		}
		return ec.exprHasSupportedNativeSubqueries(n.Right, outer, scalarOnly)
	case *UnaryExpr:
		return ec.exprHasSupportedNativeSubqueries(n.Child, outer, scalarOnly)
	case *BetweenExpr:
		ok, err := ec.exprHasSupportedNativeSubqueries(n.Child, outer, scalarOnly)
		if err != nil || !ok {
			return ok, err
		}
		ok, err = ec.exprHasSupportedNativeSubqueries(n.Low, outer, scalarOnly)
		if err != nil || !ok {
			return ok, err
		}
		return ec.exprHasSupportedNativeSubqueries(n.High, outer, scalarOnly)
	case *InExpr:
		ok, err := ec.exprHasSupportedNativeSubqueries(n.Child, outer, scalarOnly)
		if err != nil || !ok {
			return ok, err
		}
		for _, item := range n.List {
			ok, err = ec.exprHasSupportedNativeSubqueries(item, outer, scalarOnly)
			if err != nil || !ok {
				return ok, err
			}
		}
		return true, nil
	case *LikeExpr:
		ok, err := ec.exprHasSupportedNativeSubqueries(n.Child, outer, scalarOnly)
		if err != nil || !ok {
			return ok, err
		}
		return ec.exprHasSupportedNativeSubqueries(n.Pattern, outer, scalarOnly)
	case *FuncExpr:
		for _, a := range n.Args {
			ok, err := ec.exprHasSupportedNativeSubqueries(a, outer, scalarOnly)
			if err != nil || !ok {
				return ok, err
			}
		}
		return true, nil
	case *CastExpr:
		return ec.exprHasSupportedNativeSubqueries(n.Expr, outer, scalarOnly)
	case *ArrayExpr:
		for _, el := range n.Elements {
			ok, err := ec.exprHasSupportedNativeSubqueries(el, outer, scalarOnly)
			if err != nil || !ok {
				return ok, err
			}
		}
		return true, nil
	case *SubscriptExpr:
		ok, err := ec.exprHasSupportedNativeSubqueries(n.Target, outer, scalarOnly)
		if err != nil || !ok {
			return ok, err
		}
		return ec.exprHasSupportedNativeSubqueries(n.Index, outer, scalarOnly)
	case *CaseExpr:
		ok, err := ec.exprHasSupportedNativeSubqueries(n.Operand, outer, scalarOnly)
		if err != nil || !ok {
			return ok, err
		}
		ok, err = ec.exprHasSupportedNativeSubqueries(n.Else, outer, scalarOnly)
		if err != nil || !ok {
			return ok, err
		}
		for _, w := range n.Whens {
			ok, err = ec.exprHasSupportedNativeSubqueries(w.Cond, outer, scalarOnly)
			if err != nil || !ok {
				return ok, err
			}
			ok, err = ec.exprHasSupportedNativeSubqueries(w.Result, outer, scalarOnly)
			if err != nil || !ok {
				return ok, err
			}
		}
		return true, nil
	case *JSONPathExpr:
		return ec.exprHasSupportedNativeSubqueries(n.Target, outer, scalarOnly)
	default:
		return true, nil
	}
}

// canPushGroupByDedupForInSubquery reports whether an uncorrelated IN subquery
// can safely collapse duplicate inner rows via positional GROUP BY 1 inside
// TreeDB's columnar GROUP BY engine while preserving exact NULL presence and
// empty-set behavior.
func (ec *extendedExecCtx) canPushGroupByDedupForInSubquery(sub *SelectStmt) bool {
	if !ec.canUseNativeDecorrelatedInner(sub) {
		return false
	}
	if len(sub.GroupBy) > 0 || sub.Having != nil || sub.Distinct {
		return false
	}
	if sub.Limit != nil || sub.Offset != nil || len(sub.OrderBy) > 0 {
		return false
	}
	if len(sub.Select) != 1 || sub.Select[0].Star || sub.Select[0].Expr == nil {
		return false
	}
	if containsNonWindowAggregate(sub.Select[0].Expr) || exprContainsWindow(sub.Select[0].Expr) {
		return false
	}
	if selectHasVolatileDecorrelate(sub) {
		return false
	}
	return true
}

// collectUniqueInSubqueryValues deduplicates single-column IN subquery rows
// while preserving exact SQL NULL presence (hasNull) and validating UUID values
// when isUUIDIn is true. Returns allScalar=false if any non-null value is not
// a native IN-list scalar (e.g. BYTEA, ARRAY, OBJECT).
func (ec *extendedExecCtx) collectUniqueInSubqueryValues(rows [][]query.Value, isUUIDIn bool) (uniq []query.Value, hasNull bool, allScalar bool, err error) {
	// Fast path for the common all-int64 non-UUID case (avoids per-bucket slices).
	if !isUUIDIn {
		seenInt := make(map[int64]struct{}, len(rows))
		intUniq := make([]query.Value, 0, len(rows))
		intHasNull := false
		fastOK := true
		for i, r := range rows {
			if i&4095 == 0 {
				if err := ec.ctx.Err(); err != nil {
					return nil, false, false, err
				}
			}
			if len(r) == 0 || r[0].IsNullOrMissing() {
				intHasNull = true
				continue
			}
			if r[0].Kind != query.KindInt64 {
				fastOK = false
				break
			}
			if _, dup := seenInt[r[0].I64]; dup {
				continue
			}
			seenInt[r[0].I64] = struct{}{}
			intUniq = append(intUniq, r[0])
		}
		if fastOK {
			return intUniq, intHasNull, true, nil
		}
	}

	seen := make(map[uint64][]query.Value, len(rows))
	uniq = make([]query.Value, 0, len(rows))
	for i, r := range rows {
		if i&4095 == 0 {
			if err := ec.ctx.Err(); err != nil {
				return nil, false, false, err
			}
		}
		if len(r) == 0 || r[0].IsNullOrMissing() {
			hasNull = true
			continue
		}
		v := r[0]
		if isUUIDIn {
			if v.Kind != query.KindString {
				return nil, false, false, &SQLStateError{
					Code:    "42883",
					Message: fmt.Sprintf("operator does not exist: uuid = %s", v.Kind),
				}
			}
			norm, ok := query.NormalizeUUID(v.AsString())
			if !ok {
				return nil, false, false, &SQLStateError{
					Code:    sqlStateInvalidTextRepr,
					Message: fmt.Sprintf("invalid input syntax for type uuid: %q", v.AsString()),
				}
			}
			v = query.StringValue(norm)
		}
		if !isNativeInListScalarValue(v) {
			return nil, false, false, nil
		}
		h := query.HashValue(v)
		dup := false
		for _, existing := range seen[h] {
			if v.Kind == query.KindFloat64 && math.IsNaN(v.F64) {
				if existing.Kind == query.KindFloat64 && math.IsNaN(existing.F64) {
					dup = true
					break
				}
				continue
			}
			if cmp, ok := query.CompareValues(existing, v, query.NullSemanticsSQL); ok && cmp == 0 {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		seen[h] = append(seen[h], v)
		uniq = append(uniq, v)
	}
	return uniq, hasNull, true, nil
}

// resolveScalarSubqueryForNative evaluates an uncorrelated scalar subquery once
// (using the native columnar engine when eligible) and replaces it with a typed
// LiteralExpr (or UUID-cast LiteralExpr) matching resolveSubqueriesInExpr.
func (ec *extendedExecCtx) resolveScalarSubqueryForNative(n *SubqueryExpr) (Expr, error) {
	if err := ec.ctx.Err(); err != nil {
		return nil, err
	}
	tbl, err := ec.evalDecorrelatedInner(n.Query)
	if err != nil {
		return nil, err
	}
	if len(tbl.columns) != 1 {
		return nil, fmt.Errorf("%w: scalar subquery must return exactly 1 column, got %d", ErrSyntax, len(tbl.columns))
	}
	isUUID := len(tbl.scalarTypes) > 0 && isUUIDDeclaredType(tbl.scalarTypes[0])
	if len(tbl.rows) == 0 {
		lit := &LiteralExpr{Val: query.NullValue(), AsPGArray: tbl.isPGArray(0)}
		if isUUID {
			return &CastExpr{Expr: lit, TargetType: "UUID"}, nil
		}
		return lit, nil
	}
	if len(tbl.rows) > 1 {
		return nil, fmt.Errorf("treedb/sql: scalar subquery returned more than one row (%d rows)", len(tbl.rows))
	}
	lit := &LiteralExpr{
		Val:         tbl.rows[0][0],
		AsPGArray:   tbl.isPGArray(0),
		FromJSONCol: tbl.isDecodedJSON(0) && tbl.rows[0][0].Kind == query.KindString,
	}
	if isUUID {
		return &CastExpr{Expr: lit, TargetType: "UUID"}, nil
	}
	return lit, nil
}

// resolveInSubqueryForNative evaluates an uncorrelated IN / NOT IN subquery
// once (using the native columnar engine when eligible) and rewrites it to a
// native InExpr with exact SQL 3-valued NULL semantics (or falls back to
// resolvedInSubqueryExpr for non-scalar inner values).
func (ec *extendedExecCtx) resolveInSubqueryForNative(
	n *InSubqueryExpr,
	outer *outerScope,
	outerUUIDCol func(*IdentExpr) bool,
) (Expr, error) {
	if err := ec.ctx.Err(); err != nil {
		return nil, err
	}
	ch, err := ec.resolveWhereSubqueriesForNative(n.Child, outer, outerUUIDCol)
	if err != nil {
		return nil, err
	}

	evalQuery := n.Query
	if ec.canPushGroupByDedupForInSubquery(n.Query) {
		cp := *n.Query
		cp.GroupBy = []Expr{&LiteralExpr{Val: query.Int64Value(1)}}
		evalQuery = &cp
	}

	tbl, err := ec.evalDecorrelatedInner(evalQuery)
	if err != nil {
		return nil, err
	}
	if len(tbl.columns) != 1 {
		return nil, fmt.Errorf("%w: IN subquery must return exactly 1 column, got %d", ErrSyntax, len(tbl.columns))
	}

	subIsUUID := len(tbl.scalarTypes) > 0 && isUUIDDeclaredType(tbl.scalarTypes[0])
	lhsIsUUID := isUUIDExpr(outerUUIDCol, ch)
	isUUIDIn := subIsUUID || lhsIsUUID
	if isUUIDIn && !lhsIsUUID {
		ch = &CastExpr{Expr: ch, TargetType: "UUID"}
	}

	// Empty inner result: IN is FALSE, NOT IN is TRUE (including for NULL lhs).
	// Emitting InExpr with an empty List preserves lhs compilation/validation
	// and exact 3-valued semantics inside native evalInList.
	if len(tbl.rows) == 0 {
		return &InExpr{Child: ch, List: nil, Negated: n.Negated}, nil
	}

	uniq, hasNull, allScalar, err := ec.collectUniqueInSubqueryValues(tbl.rows, isUUIDIn)
	if err != nil {
		return nil, err
	}
	if allScalar {
		litCount := len(uniq)
		if hasNull {
			litCount++
		}
		var extraBytes int64
		for _, v := range uniq {
			if v.Kind == query.KindString {
				extraBytes += int64(len(v.Bytes))
			}
		}
		const perLitBytes = 96
		if err := ec.budget.addBytes(int64(litCount)*perLitBytes + extraBytes + 64); err != nil {
			return nil, err
		}
		lits := make([]LiteralExpr, litCount)
		litList := make([]Expr, litCount)
		for i, v := range uniq {
			lits[i].Val = v
			litList[i] = &lits[i]
		}
		if hasNull {
			lits[len(uniq)].Val = query.NullValue()
			litList[len(uniq)] = &lits[len(uniq)]
		}
		return &InExpr{
			Child:   ch,
			List:    litList,
			Negated: n.Negated,
		}, nil
	}

	// Non-scalar inner values (e.g. BYTEA, ARRAY, OBJECT): build a
	// resolvedInSubqueryExpr so tryExecNativeDecorrelatedWhere returns it via
	// preResolvedWhere without re-evaluating n.Query.
	valSlotBytes := int64(unsafe.Sizeof(query.Value{}))
	if nRows := int64(len(tbl.rows)); nRows > 0 {
		if err := ec.budget.addBytes(nRows*(2*valSlotBytes+32) + 64); err != nil {
			return nil, err
		}
	}
	vals := make([]query.Value, 0, len(tbl.rows))
	hasNull = false
	for i, r := range tbl.rows {
		if i&4095 == 0 {
			if err := ec.ctx.Err(); err != nil {
				return nil, err
			}
		}
		if len(r) == 0 || r[0].IsNullOrMissing() {
			hasNull = true
			continue
		}
		v := r[0]
		if extra := estimateValueBytes(v) - valSlotBytes; extra > 0 {
			if err := ec.budget.addBytes(extra); err != nil {
				return nil, err
			}
		}
		vals = append(vals, v)
	}
	return &resolvedInSubqueryExpr{
		Child:   ch,
		Values:  vals,
		HasNull: hasNull,
		Negated: n.Negated,
	}, nil
}

func (ec *extendedExecCtx) resolveWhereSubqueriesForNative(e Expr, outer *outerScope, outerUUIDCol func(*IdentExpr) bool) (Expr, error) {
	return ec.resolveSubqueriesForNative(e, outer, outerUUIDCol, false)
}

func (ec *extendedExecCtx) resolveScalarSubqueriesForNative(e Expr) (Expr, error) {
	return ec.resolveSubqueriesForNative(e, nil, nil, true)
}

func (ec *extendedExecCtx) resolveSubqueriesForNative(e Expr, outer *outerScope, outerUUIDCol func(*IdentExpr) bool, scalarOnly bool) (Expr, error) {
	if e == nil {
		return nil, nil
	}
	switch n := e.(type) {
	case *ExistsExpr:
		if scalarOnly {
			return n, nil
		}
		return ec.resolveExistsSubqueryWithMode(n, outer, true, outerUUIDCol)
	case *InSubqueryExpr:
		if scalarOnly {
			return n, nil
		}
		return ec.resolveInSubqueryForNative(n, outer, outerUUIDCol)
	case *SubqueryExpr:
		return ec.resolveScalarSubqueryForNative(n)
	case *BinaryExpr:
		l, err := ec.resolveSubqueriesForNative(n.Left, outer, outerUUIDCol, scalarOnly)
		if err != nil {
			return nil, err
		}
		r, err := ec.resolveSubqueriesForNative(n.Right, outer, outerUUIDCol, scalarOnly)
		if err != nil {
			return nil, err
		}
		if l == n.Left && r == n.Right {
			return n, nil
		}
		return &BinaryExpr{Op: n.Op, Left: l, Right: r}, nil
	case *UnaryExpr:
		ch, err := ec.resolveSubqueriesForNative(n.Child, outer, outerUUIDCol, scalarOnly)
		if err != nil {
			return nil, err
		}
		if ch == n.Child {
			return n, nil
		}
		return &UnaryExpr{Op: n.Op, Child: ch}, nil
	case *CaseExpr:
		op, err := ec.resolveSubqueriesForNative(n.Operand, outer, outerUUIDCol, scalarOnly)
		if err != nil {
			return nil, err
		}
		el, err := ec.resolveSubqueriesForNative(n.Else, outer, outerUUIDCol, scalarOnly)
		if err != nil {
			return nil, err
		}
		whens := make([]CaseWhen, len(n.Whens))
		changed := op != n.Operand || el != n.Else
		for i, w := range n.Whens {
			c, err := ec.resolveSubqueriesForNative(w.Cond, outer, outerUUIDCol, scalarOnly)
			if err != nil {
				return nil, err
			}
			r, err := ec.resolveSubqueriesForNative(w.Result, outer, outerUUIDCol, scalarOnly)
			if err != nil {
				return nil, err
			}
			if c != w.Cond || r != w.Result {
				changed = true
			}
			whens[i] = CaseWhen{Cond: c, Result: r}
		}
		if !changed {
			return n, nil
		}
		return &CaseExpr{Operand: op, Whens: whens, Else: el}, nil
	case *BetweenExpr:
		ch, err := ec.resolveSubqueriesForNative(n.Child, outer, outerUUIDCol, scalarOnly)
		if err != nil {
			return nil, err
		}
		lo, err := ec.resolveSubqueriesForNative(n.Low, outer, outerUUIDCol, scalarOnly)
		if err != nil {
			return nil, err
		}
		hi, err := ec.resolveSubqueriesForNative(n.High, outer, outerUUIDCol, scalarOnly)
		if err != nil {
			return nil, err
		}
		if ch == n.Child && lo == n.Low && hi == n.High {
			return n, nil
		}
		return &BetweenExpr{Child: ch, Low: lo, High: hi, Negated: n.Negated}, nil
	case *InExpr:
		ch, err := ec.resolveSubqueriesForNative(n.Child, outer, outerUUIDCol, scalarOnly)
		if err != nil {
			return nil, err
		}
		changed := ch != n.Child
		list := make([]Expr, len(n.List))
		for i, item := range n.List {
			ri, err := ec.resolveSubqueriesForNative(item, outer, outerUUIDCol, scalarOnly)
			if err != nil {
				return nil, err
			}
			if ri != item {
				changed = true
			}
			list[i] = ri
		}
		if !changed {
			return n, nil
		}
		return &InExpr{Child: ch, List: list, Negated: n.Negated}, nil
	case *LikeExpr:
		ch, err := ec.resolveSubqueriesForNative(n.Child, outer, outerUUIDCol, scalarOnly)
		if err != nil {
			return nil, err
		}
		pat, err := ec.resolveSubqueriesForNative(n.Pattern, outer, outerUUIDCol, scalarOnly)
		if err != nil {
			return nil, err
		}
		if ch == n.Child && pat == n.Pattern {
			return n, nil
		}
		return &LikeExpr{Child: ch, Pattern: pat, CaseInsensitive: n.CaseInsensitive, Negated: n.Negated}, nil
	case *FuncExpr:
		changed := false
		args := make([]Expr, len(n.Args))
		for i, a := range n.Args {
			ra, err := ec.resolveSubqueriesForNative(a, outer, outerUUIDCol, scalarOnly)
			if err != nil {
				return nil, err
			}
			if n.Name == "ARRAY_TO_STRING" {
				ra = retainArrayToStringSubqueryType(a, ra)
			}
			if ra != a {
				changed = true
			}
			args[i] = ra
		}
		if !changed {
			return n, nil
		}
		cp := *n
		cp.Args = args
		return &cp, nil
	case *CastExpr:
		ch, err := ec.resolveSubqueriesForNative(n.Expr, outer, outerUUIDCol, scalarOnly)
		if err != nil {
			return nil, err
		}
		if ch == n.Expr {
			return n, nil
		}
		return &CastExpr{Expr: ch, TargetType: n.TargetType}, nil
	case *ArrayExpr:
		changed := false
		elems := make([]Expr, len(n.Elements))
		for i, el := range n.Elements {
			re, err := ec.resolveSubqueriesForNative(el, outer, outerUUIDCol, scalarOnly)
			if err != nil {
				return nil, err
			}
			if re != el {
				changed = true
			}
			elems[i] = re
		}
		if !changed {
			return n, nil
		}
		return &ArrayExpr{Elements: elems}, nil
	case *SubscriptExpr:
		t, err := ec.resolveSubqueriesForNative(n.Target, outer, outerUUIDCol, scalarOnly)
		if err != nil {
			return nil, err
		}
		idx, err := ec.resolveSubqueriesForNative(n.Index, outer, outerUUIDCol, scalarOnly)
		if err != nil {
			return nil, err
		}
		if t == n.Target && idx == n.Index {
			return n, nil
		}
		return &SubscriptExpr{Target: t, Index: idx}, nil
	case *JSONPathExpr:
		t, err := ec.resolveSubqueriesForNative(n.Target, outer, outerUUIDCol, scalarOnly)
		if err != nil {
			return nil, err
		}
		if t == n.Target {
			return n, nil
		}
		return &JSONPathExpr{Target: t, Path: n.Path, AsText: n.AsText}, nil
	default:
		return e, nil
	}
}

// isFatalNativeScalarSubqueryErr reports errors that must propagate immediately
// instead of falling back to evalSelectWithMode for zero-row deferral.
func isFatalNativeScalarSubqueryErr(err error) bool {
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, collections.ErrPrimaryKeyIndexOmitted)
}

// tryExecNativeDecorrelatedWhere attempts to resolve:
//   - EXISTS / NOT EXISTS, uncorrelated IN / NOT IN, and uncorrelated scalar
//     subqueries in stmt.Where, and
//   - non-volatile uncorrelated scalar subqueries in stmt.Select and stmt.Having
//
// and execute the outer query directly through TreeDB's native columnar engine
// (evalNativeSelect), avoiding materializing a large outer table into an
// in-memory memTable.
//
// If native execution is unavailable (e.g., multi-key EXISTS, non-scalar IN
// values, or an expression rejected with ErrUnsupportedSQL), it returns any
// already-resolved WHERE/SELECT/HAVING clauses so evalSelectWithMode does not
// re-evaluate inner subqueries.
func (ec *extendedExecCtx) tryExecNativeDecorrelatedWhere(stmt *SelectStmt, outer *outerScope) (*memTable, Expr, []SelectItem, Expr, bool, error) {
	if outer != nil || stmt == nil || ec.loadTable != nil || ec.cb1b5IsBoundFrom(stmt) {
		return nil, nil, nil, nil, false, nil
	}
	if stmt.From.Name == "" && stmt.From.Subquery != nil && outer == nil && stmt.Join == nil && len(stmt.ExtraJoins) == 0 && stmt.Unnest == nil && stmt.Where != nil {
		if tbl, handled, err := ec.cb1b5TryOuterDerivedOrCTEExists(stmt, outer); err != nil {
			return nil, nil, nil, nil, false, err
		} else if handled {
			return tbl, nil, nil, nil, true, nil
		}
	}
	if stmt.From.Name == "" || stmt.From.Subquery != nil || stmt.From.TableFunc != nil {
		return nil, nil, nil, nil, false, nil
	}
	if stmt.Join != nil || len(stmt.ExtraJoins) > 0 || stmt.Unnest != nil {
		return nil, nil, nil, nil, false, nil
	}
	if _, isCTE := ec.ctes[stmt.From.Name]; isCTE {
		if tbl, handled, err := ec.cb1b5TryOuterDerivedOrCTEExists(stmt, outer); err != nil {
			return nil, nil, nil, nil, false, err
		} else if handled {
			return tbl, nil, nil, nil, true, nil
		}
		return nil, nil, nil, nil, false, nil
	}

	var hasWhereSubquery bool
	if stmt.Where != nil {
		var okWhere bool
		hasWhereSubquery, okWhere = exprHasNativeWhereSubqueryCandidates(stmt.Where)
		if !okWhere {
			return nil, nil, nil, nil, false, nil
		}
	}
	hasSelectSubquery := false
	for _, item := range stmt.Select {
		if item.Star {
			return nil, nil, nil, nil, false, nil
		}
		h, okSel := exprHasNativeScalarSubqueryCandidates(item.Expr)
		if !okSel {
			return nil, nil, nil, nil, false, nil
		}
		if h {
			hasSelectSubquery = true
		}
	}
	hasHavingSubquery := false
	if stmt.Having != nil {
		var okHaving bool
		hasHavingSubquery, okHaving = exprHasNativeScalarSubqueryCandidates(stmt.Having)
		if !okHaving {
			return nil, nil, nil, nil, false, nil
		}
	}
	hasGroupBySubquery := false
	for _, ge := range stmt.GroupBy {
		h, okG := exprHasNativeScalarSubqueryCandidates(ge)
		if !okG {
			return nil, nil, nil, nil, false, nil
		}
		if h {
			hasGroupBySubquery = true
		}
	}
	hasOrderBySubquery := false
	for _, ob := range stmt.OrderBy {
		h, okO := exprHasNativeScalarSubqueryCandidates(ob.Expr)
		if !okO {
			return nil, nil, nil, nil, false, nil
		}
		if h {
			hasOrderBySubquery = true
		}
	}
	if !hasWhereSubquery && !hasSelectSubquery && !hasHavingSubquery && !hasGroupBySubquery && !hasOrderBySubquery {
		return nil, nil, nil, nil, false, nil
	}

	selIsPart, pErr := selectInvolvesPartitionedParent(ec.mgr, stmt)
	if pErr != nil {
		return nil, nil, nil, nil, false, pErr
	}
	if selIsPart {
		return nil, nil, nil, nil, false, nil
	}

	col, err := ec.mgr.OpenCollection(stmt.From.Name)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, nil, nil, nil, false, nil
		}
		return nil, nil, nil, nil, false, err
	}
	meta := col.Meta()
	schemaCols := collectionDeclaredColumnNames(meta)
	// Require declared schema columns so outerScope is exact without scanning.
	if len(schemaCols) == 0 {
		return nil, nil, nil, nil, false, nil
	}
	if selectHasMixedJSONWithLookup(stmt, meta, nil) {
		return nil, nil, nil, nil, false, nil
	}

	primaryAlias := stmt.From.Alias
	if primaryAlias == "" {
		primaryAlias = stmt.From.Name
	}
	// Avoid native path if outer SELECT/WHERE/HAVING references the table alias
	// as a root JSON document (handled specially via memTable.rootAliases).
	for _, item := range stmt.Select {
		if exprHasRootJSONExtract(item.Expr, primaryAlias, stmt.From.Name) {
			return nil, nil, nil, nil, false, nil
		}
	}
	if exprHasRootJSONExtract(stmt.Where, primaryAlias, stmt.From.Name) ||
		exprHasRootJSONExtract(stmt.Having, primaryAlias, stmt.From.Name) {
		return nil, nil, nil, nil, false, nil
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

	// CB1B-5: Outer-WHERE correlation domain propagation (q031, q092) and
	// queryspill-backed EXISTS/NOT EXISTS semi/anti-join spill (q092).
	if hasWhereSubquery && !hasSelectSubquery && !hasHavingSubquery && !hasGroupBySubquery && !hasOrderBySubquery && stmt.Where != nil {
		if tbl, fbWhere, handled, attempted, dErr := ec.cb1b5TryDecorrelateWithOuterDomain(col, meta, stmt, curScope, outerUUIDCol); dErr != nil {
			return nil, nil, nil, nil, false, dErr
		} else if handled {
			return tbl, nil, nil, nil, true, nil
		} else if attempted {
			return nil, fbWhere, nil, nil, false, nil
		}
	}

	if hasWhereSubquery {
		supported, err := ec.exprHasSupportedNativeWhereSubqueries(stmt.Where, curScope)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		if !supported {
			return nil, nil, nil, nil, false, nil
		}
	}
	// Decline native fast path only if a SELECT output alias genuinely shadows a
	// different input column referenced as a bare identifier in GROUP BY or HAVING
	// (self-aliases like `SELECT RegionID AS RegionID` or `SELECT h.RegionID AS RegionID`,
	// or unreferenced aliases, cannot diverge in native GROUP BY).
	if (hasSelectSubquery || hasHavingSubquery || hasGroupBySubquery || hasOrderBySubquery) && len(stmt.GroupBy) > 0 {
		for _, item := range stmt.Select {
			if item.Alias == "" || !curScope.columns[item.Alias] {
				continue
			}
			if id, ok := item.Expr.(*IdentExpr); ok {
				if (len(id.Parts) == 1 || (len(id.Parts) == 2 && sourceMatchesQualifier(id.Parts[0], primaryAlias, stmt.From.Name))) &&
					id.Parts[len(id.Parts)-1] == item.Alias {
					continue
				}
			}
			if cb1b10ExprListRefsBareIdent(stmt.GroupBy, item.Alias) || cb1b10ExprRefsBareIdent(stmt.Having, item.Alias) {
				return nil, nil, nil, nil, false, nil
			}
		}
	}
	if hasSelectSubquery {
		for _, item := range stmt.Select {
			supported, err := ec.exprHasSupportedNativeScalarSubqueries(item.Expr, curScope)
			if err != nil {
				return nil, nil, nil, nil, false, err
			}
			if !supported {
				return nil, nil, nil, nil, false, nil
			}
		}
	}
	if hasHavingSubquery {
		supported, err := ec.exprHasSupportedNativeScalarSubqueries(stmt.Having, curScope)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
		if !supported {
			return nil, nil, nil, nil, false, nil
		}
	}
	if hasGroupBySubquery {
		for _, ge := range stmt.GroupBy {
			supported, err := ec.exprHasSupportedNativeScalarSubqueries(ge, curScope)
			if err != nil {
				return nil, nil, nil, nil, false, err
			}
			if !supported {
				return nil, nil, nil, nil, false, nil
			}
		}
	}
	if hasOrderBySubquery {
		for _, ob := range stmt.OrderBy {
			supported, err := ec.exprHasSupportedNativeScalarSubqueries(ob.Expr, curScope)
			if err != nil {
				return nil, nil, nil, nil, false, err
			}
			if !supported {
				return nil, nil, nil, nil, false, nil
			}
		}
	}

	resolvedWhere := stmt.Where
	if hasWhereSubquery {
		var err error
		resolvedWhere, err = ec.resolveWhereSubqueriesForNative(stmt.Where, curScope, outerUUIDCol)
		if err != nil {
			return nil, nil, nil, nil, false, err
		}
	}
	var fallbackWhere Expr
	if hasWhereSubquery {
		fallbackWhere = resolvedWhere
	}

	// Cache non-volatile uncorrelated scalar subquery results across SELECT /
	// GROUP BY / HAVING / ORDER BY so identical subqueries (e.g. CASE WHEN x >
	// (SELECT AVG(x) FROM hits) repeated in SELECT and GROUP BY) execute once
	// and produce bit-identical literals for native GROUP BY expression matching.
	scalarCache := make(map[string]Expr)
	resolveScalarCached := func(e Expr) (Expr, error) {
		return ec.resolveScalarSubqueriesForNativeCached(e, scalarCache)
	}

	resolvedSelect := stmt.Select
	var fallbackSelect []SelectItem
	savedBudgetUsed := ec.budget.used
	if hasSelectSubquery {
		resolvedSelect = make([]SelectItem, len(stmt.Select))
		for i, item := range stmt.Select {
			resolvedSelect[i] = item
			re, err := resolveScalarCached(item.Expr)
			if err != nil {
				if isFatalNativeScalarSubqueryErr(err) {
					return nil, nil, nil, nil, false, err
				}
				// Discard speculative charges and fall back so evalSelectWithMode
				// preserves exact zero-row deferral for SELECT scalar subqueries.
				ec.budget.used = savedBudgetUsed
				return nil, fallbackWhere, nil, nil, false, nil
			}
			resolvedSelect[i].Expr = re
		}
		fallbackSelect = resolvedSelect
	}

	savedBudgetAfterSelect := ec.budget.used
	resolvedHaving := stmt.Having
	var fallbackHaving Expr
	if hasHavingSubquery {
		var err error
		resolvedHaving, err = resolveScalarCached(stmt.Having)
		if err != nil {
			if isFatalNativeScalarSubqueryErr(err) {
				return nil, nil, nil, nil, false, err
			}
			ec.budget.used = savedBudgetAfterSelect
			return nil, fallbackWhere, fallbackSelect, nil, false, nil
		}
		fallbackHaving = resolvedHaving
	}

	savedBudgetAfterHaving := ec.budget.used
	isTopLevelIntLit := func(e Expr) bool {
		lit, ok := e.(*LiteralExpr)
		return ok && lit.Val.Kind == query.KindInt64
	}

	resolvedGroupBy := stmt.GroupBy
	if hasGroupBySubquery {
		resolvedGroupBy = make([]Expr, len(stmt.GroupBy))
		for i, ge := range stmt.GroupBy {
			re, err := resolveScalarCached(ge)
			if err != nil {
				if isFatalNativeScalarSubqueryErr(err) {
					return nil, nil, nil, nil, false, err
				}
				// Roll back all SELECT/HAVING/GROUP BY charges so zero-row validation
				// in evalSelectWithModeHint stays consistent across SELECT and GROUP BY.
				ec.budget.used = savedBudgetUsed
				return nil, fallbackWhere, nil, nil, false, nil
			}
			// Folding a scalar subquery into a top-level Int64 literal would be
			// misinterpreted as a SELECT-list ordinal by the native compiler.
			if !isTopLevelIntLit(ge) && isTopLevelIntLit(re) {
				ec.budget.used = savedBudgetUsed
				return nil, fallbackWhere, nil, nil, false, nil
			}
			resolvedGroupBy[i] = re
		}
	}

	resolvedOrderBy := stmt.OrderBy
	if hasOrderBySubquery {
		resolvedOrderBy = make([]OrderByItem, len(stmt.OrderBy))
		for i, ob := range stmt.OrderBy {
			resolvedOrderBy[i] = ob
			re, err := resolveScalarCached(ob.Expr)
			if err != nil {
				if isFatalNativeScalarSubqueryErr(err) {
					return nil, nil, nil, nil, false, err
				}
				if hasGroupBySubquery {
					ec.budget.used = savedBudgetUsed
					return nil, fallbackWhere, nil, nil, false, nil
				}
				ec.budget.used = savedBudgetAfterHaving
				return nil, fallbackWhere, fallbackSelect, fallbackHaving, false, nil
			}
			// Folding a scalar subquery into a top-level Int64 literal would be
			// misinterpreted as a SELECT-list ordinal by the native compiler.
			if !isTopLevelIntLit(ob.Expr) && isTopLevelIntLit(re) {
				if hasGroupBySubquery {
					ec.budget.used = savedBudgetUsed
					return nil, fallbackWhere, nil, nil, false, nil
				}
				ec.budget.used = savedBudgetAfterHaving
				return nil, fallbackWhere, fallbackSelect, fallbackHaving, false, nil
			}
			resolvedOrderBy[i].Expr = re
		}
	}

	fallbackOnDecline := func() (*memTable, Expr, []SelectItem, Expr, bool, error) {
		if hasGroupBySubquery {
			ec.budget.used = savedBudgetUsed
			return nil, fallbackWhere, nil, nil, false, nil
		}
		if hasOrderBySubquery {
			ec.budget.used = savedBudgetAfterHaving
		}
		return nil, fallbackWhere, fallbackSelect, fallbackHaving, false, nil
	}

	if exprHasCustomNode(resolvedWhere) || exprNeedsExtended(resolvedWhere) || exprNeedsExtended(resolvedHaving) {
		return fallbackOnDecline()
	}
	for _, item := range resolvedSelect {
		if exprHasCustomNode(item.Expr) || exprNeedsExtended(item.Expr) {
			return fallbackOnDecline()
		}
	}
	for _, ge := range resolvedGroupBy {
		if exprHasCustomNode(ge) || exprNeedsExtended(ge) {
			return fallbackOnDecline()
		}
	}
	for _, ob := range resolvedOrderBy {
		if exprHasCustomNode(ob.Expr) || exprNeedsExtended(ob.Expr) {
			return fallbackOnDecline()
		}
	}

	rewritten := *stmt
	rewritten.Select = resolvedSelect
	rewritten.Where = resolvedWhere
	rewritten.GroupBy = resolvedGroupBy
	rewritten.Having = resolvedHaving
	rewritten.OrderBy = resolvedOrderBy
	rewritten.With = nil // CTEs were already materialized in step 1 and consumed by inner subqueries.
	rewritten.HasExtended = false

	tbl, err := ec.evalNativeSelect(col, &rewritten, meta.Options.RowSchema)
	if err != nil {
		if errors.Is(err, ErrUnsupportedSQL) {
			return fallbackOnDecline()
		}
		return nil, nil, nil, nil, false, err
	}
	return tbl, nil, nil, nil, true, nil
}

// classifyDecorrelatableScalarAgg verifies that e is a single supported scalar
// aggregate function (COUNT(*), COUNT(x), COUNT(DISTINCT x), SUM(x), MIN(x),
// MAX(x), AVG(x)) and returns its empty-group value (0 for COUNT, NULL for
// SUM/MIN/MAX/AVG).
func classifyDecorrelatableScalarAgg(e Expr) (*FuncExpr, query.Value, bool) {
	fn, ok := e.(*FuncExpr)
	if !ok || fn == nil {
		return nil, query.Value{}, false
	}
	if len(fn.OrderBy) > 0 || len(fn.WithinGroup) > 0 {
		return nil, query.Value{}, false
	}
	switch fn.Name {
	case "COUNT":
		if fn.Star {
			if fn.Distinct || len(fn.Args) != 0 {
				return nil, query.Value{}, false
			}
			return fn, query.Int64Value(0), true
		}
		if len(fn.Args) != 1 {
			return nil, query.Value{}, false
		}
		if containsNonWindowAggregate(fn.Args[0]) || exprContainsWindow(fn.Args[0]) {
			return nil, query.Value{}, false
		}
		return fn, query.Int64Value(0), true
	case "SUM", "MIN", "MAX", "AVG":
		if fn.Star || len(fn.Args) != 1 {
			return nil, query.Value{}, false
		}
		if containsNonWindowAggregate(fn.Args[0]) || exprContainsWindow(fn.Args[0]) {
			return nil, query.Value{}, false
		}
		return fn, query.NullValue(), true
	default:
		return nil, query.Value{}, false
	}
}

// decorrelateScalarAggSubquery attempts to decorrelate a correlated scalar
// aggregate subquery via a single hash-grouped inner pass:
//
//	SELECT <innerCorrExprs>, <aggExpr>
//	FROM <innerFrom>
//	WHERE <innerOnly> AND <innerCorrExprs IS NOT NULL>
//	GROUP BY 1..k
//
// Any shape outside the safe equi-correlated single-aggregate subset fails
// closed with ErrUnsupportedSQL.
func (ec *extendedExecCtx) decorrelateScalarAggSubquery(n *SubqueryExpr, outer *outerScope) (Expr, error) {
	unsupported := func() (Expr, error) {
		return nil, fmt.Errorf("%w: correlated scalar subqueries are not supported", ErrUnsupportedSQL)
	}
	if n == nil || n.Query == nil {
		return unsupported()
	}
	sub := n.Query
	if sub.setOp != nil || sub.recursive != nil || sub.Values != nil {
		return unsupported()
	}
	if len(sub.GroupBy) > 0 || sub.Having != nil || sub.Limit != nil || sub.Offset != nil || sub.Distinct {
		return unsupported()
	}
	if sub.From.Name == "" && sub.From.Subquery == nil && sub.From.TableFunc == nil {
		return unsupported()
	}
	if len(sub.Select) != 1 || sub.Select[0].Star || sub.Select[0].Expr == nil {
		return unsupported()
	}
	aggFn, emptyVal, ok := classifyDecorrelatableScalarAgg(sub.Select[0].Expr)
	if !ok {
		return unsupported()
	}
	if sub.Where == nil {
		return unsupported()
	}

	// Build local CTE scope and validate no outer references outside WHERE.
	scopeCTEs := ec.allCTESchemas()
	if len(sub.With) > 0 {
		copied := make(map[string]*memTable, len(scopeCTEs)+len(sub.With))
		for k, v := range scopeCTEs {
			copied[k] = v
		}
		scopeCTEs = copied
		for _, cte := range sub.With {
			if cte.Query != nil {
				cAliases, cCols := collectInnerScope(cte.Query, ec.mgr, scopeCTEs)
				if selectRefsOuter(cte.Query, outer, cAliases, cCols, ec.mgr, scopeCTEs) {
					return unsupported()
				}
			}
			advanceLocalCTESchema(scopeCTEs, cte, ec.mgr)
		}
	}
	innerAliases, innerCols, err := ec.resolveInnerScope(sub, outer, scopeCTEs)
	if err != nil {
		return nil, err
	}

	if sub.From.Subquery != nil {
		dAliases, dCols := collectInnerScope(sub.From.Subquery, ec.mgr, scopeCTEs)
		if selectRefsOuter(sub.From.Subquery, outer, dAliases, dCols, ec.mgr, scopeCTEs) {
			return unsupported()
		}
	}
	if sub.From.TableFunc != nil {
		for _, arg := range sub.From.TableFunc.Args {
			if exprRefsOuter(arg, outer, nil, nil, ec.mgr, scopeCTEs) {
				return unsupported()
			}
		}
	}
	if joinRefsOuter(sub.Join, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
		return unsupported()
	}
	for _, ej := range sub.ExtraJoins {
		if joinRefsOuter(ej, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
			return unsupported()
		}
	}
	if sub.Unnest != nil && sub.Unnest.Path != "" {
		unnestExpr := &IdentExpr{Parts: strings.Split(sub.Unnest.Path, ".")}
		preAliases, preCols, err := ec.resolveInnerScopeWithUnnest(sub, outer, scopeCTEs, false, unnestExpr)
		if err != nil {
			return nil, err
		}
		if exprRefsOuter(unnestExpr, outer, preAliases, preCols, ec.mgr, scopeCTEs) {
			return unsupported()
		}
	}
	if exprRefsOuter(aggFn, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
		return unsupported()
	}
	allAliases, unambigAliases, hasAgg := collectSelectAliases(sub)
	for _, ob := range sub.OrderBy {
		if orderByExprRefsOuter(ob.Expr, outer, innerAliases, innerCols, allAliases, unambigAliases, hasAgg, ec.mgr, scopeCTEs) {
			return unsupported()
		}
	}

	// Split WHERE into purely-inner predicates and equi-correlation predicates
	// of the form innerExpr = outerExpr.
	conjs := splitAndConjuncts(sub.Where)
	var innerOnly []Expr
	var innerCorrExprs []Expr
	var outerCorrExprs []Expr
	for _, conj := range conjs {
		if !exprRefsOuter(conj, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
			innerOnly = append(innerOnly, conj)
			continue
		}
		bin, ok := conj.(*BinaryExpr)
		if !ok || bin.Op != query.OpEq {
			return unsupported()
		}
		lOuter := exprRefsOuter(bin.Left, outer, innerAliases, innerCols, ec.mgr, scopeCTEs)
		rOuter := exprRefsOuter(bin.Right, outer, innerAliases, innerCols, ec.mgr, scopeCTEs)
		lInner := exprRefsInner(bin.Left, innerAliases, innerCols, outer)
		rInner := exprRefsInner(bin.Right, innerAliases, innerCols, outer)
		if lOuter && !lInner && !rOuter {
			outerCorrExprs = append(outerCorrExprs, bin.Left)
			innerCorrExprs = append(innerCorrExprs, bin.Right)
		} else if rOuter && !rInner && !lOuter {
			outerCorrExprs = append(outerCorrExprs, bin.Right)
			innerCorrExprs = append(innerCorrExprs, bin.Left)
		} else {
			return unsupported()
		}
	}
	if len(innerCorrExprs) == 0 {
		return unsupported()
	}
	for _, ie := range innerCorrExprs {
		if containsNonWindowAggregate(ie) || exprContainsWindow(ie) || exprIsVolatileForDecorrelate(ie) {
			return unsupported()
		}
	}
	// Do not share volatile inner results across outer rows.
	if selectHasVolatileDecorrelate(sub) || exprIsVolatileForDecorrelate(aggFn) {
		return unsupported()
	}
	for _, e := range innerOnly {
		if exprIsVolatileForDecorrelate(e) {
			return unsupported()
		}
	}

	outerDomain := cb1b5GetOuterDomain(ec.ctx)
	origCtx := ec.ctx
	ec.ctx = cb1b5ClearOuterDomain(origCtx)
	defer func() { ec.ctx = origCtx }()

	var domainPreds []Expr
	if outerDomain != nil {
		domainPreds = outerDomain.instantiate(ec, sub, innerCorrExprs, outerCorrExprs, nil)
	}

	// CB1B-5: Single-pass streaming CTE group-agg decorrelation (q076),
	// avoiding copying/filtering the full CTE slice before grouping.
	if cte, isCTE := ec.ctes[sub.From.Name]; isCTE && !aggFn.Distinct {
		if directRes, isUUIDArg, handled, dErr := ec.cb1b5EvalCTEScalarAggDirect(sub, cte, innerOnly, innerCorrExprs, outerCorrExprs, aggFn, emptyVal, domainPreds); dErr != nil {
			return nil, dErr
		} else if handled {
			if isUUIDArg {
				return &CastExpr{Expr: directRes, TargetType: "UUID"}, nil
			}
			return directRes, nil
		}
	}

	// Evaluate inner grouped aggregate ONCE:
	//   SELECT <innerCorr_0>, ..., <innerCorr_{k-1}>, <aggFn>
	//   FROM <innerFrom>
	//   WHERE <innerOnly> AND <innerCorr_0 IS NOT NULL> ...
	//   GROUP BY 1, ..., k
	k := len(innerCorrExprs)
	innerProj := make([]SelectItem, k+1)
	innerGroupBy := make([]Expr, k)
	whereConj := make([]Expr, 0, len(innerOnly)+len(domainPreds)+k)
	whereConj = append(whereConj, innerOnly...)
	whereConj = append(whereConj, domainPreds...)
	for i, ie := range innerCorrExprs {
		innerProj[i] = SelectItem{Expr: ie, Alias: fmt.Sprintf("__corr_%d", i)}
		innerGroupBy[i] = &LiteralExpr{Val: query.Int64Value(int64(i + 1))}
		whereConj = append(whereConj, &UnaryExpr{Op: query.OpIsNotNull, Child: ie})
	}
	innerProj[k] = SelectItem{Expr: aggFn, Alias: "__agg_val"}

	innerCopy := *sub
	innerCopy.Select = innerProj
	innerCopy.Where = combineAndConjuncts(whereConj)
	innerCopy.GroupBy = innerGroupBy
	innerCopy.Having = nil
	innerCopy.OrderBy = nil

	innerTbl, err := ec.evalDecorrelatedInner(&innerCopy)
	if err != nil {
		return nil, err
	}

	isUUID := len(innerTbl.scalarTypes) > k && isUUIDDeclaredType(innerTbl.scalarTypes[k])

	res := &resolvedScalarAggSubqueryExpr{
		OuterExprs: outerCorrExprs,
		EmptyVal:   emptyVal,
	}

	if len(innerTbl.rows) > 0 {
		valSize := int64(unsafe.Sizeof(query.Value{}))
		// Fast path: single int64 correlation key -> direct map[int64]query.Value.
		builtInt64 := false
		if k == 1 {
			allInt64 := true
			for i, r := range innerTbl.rows {
				if i&4095 == 0 {
					if err := ec.ctx.Err(); err != nil {
						return nil, err
					}
				}
				if len(r) <= k || r[0].IsNullOrMissing() {
					continue
				}
				if r[0].Kind != query.KindInt64 {
					allInt64 = false
					break
				}
			}
			if allInt64 {
				perEntry := 8 + valSize + 24
				if err := ec.budget.addBytes(int64(len(innerTbl.rows))*perEntry + 64); err != nil {
					return nil, err
				}
				m := make(map[int64]query.Value, len(innerTbl.rows))
				for i, r := range innerTbl.rows {
					if i&4095 == 0 {
						if err := ec.ctx.Err(); err != nil {
							return nil, err
						}
					}
					if len(r) <= k || r[0].IsNullOrMissing() {
						continue
					}
					v := r[k]
					if extra := estimateValueBytes(v) - valSize; extra > 0 {
						if err := ec.budget.addBytes(extra); err != nil {
							return nil, err
						}
					}
					m[r[0].I64] = v
				}
				res.Int64Map = m
				builtInt64 = true
			}
		}

		if !builtInt64 {
			perEntry := 64 + valSize
			if err := ec.budget.addBytes(int64(len(innerTbl.rows))*perEntry + 64); err != nil {
				return nil, err
			}
			vm := make(map[uint64][]scalarAggEntry, len(innerTbl.rows))
			for i, r := range innerTbl.rows {
				if i&4095 == 0 {
					if err := ec.ctx.Err(); err != nil {
						return nil, err
					}
				}
				if len(r) <= k {
					continue
				}
				hasNull := false
				for j := 0; j < k; j++ {
					if r[j].IsNullOrMissing() {
						hasNull = true
						break
					}
				}
				if hasNull {
					continue
				}
				key := r[:k:k]
				val := r[k]
				if extra := estimateValueBytes(val) - valSize; extra > 0 {
					if err := ec.budget.addBytes(extra); err != nil {
						return nil, err
					}
				}
				h := query.HashValueTuple(key)
				vm[h] = append(vm[h], scalarAggEntry{key: key, val: val})
			}
			res.ValMap = vm
		}
	}

	if isUUID {
		return &CastExpr{Expr: res, TargetType: "UUID"}, nil
	}
	return res, nil
}

// compileResolvedExistsMemExpr compiles a resolvedExistsExpr into a race-free
// row evaluator supporting Int64DomainSet and general hash-set probes with
// exact SQL NULL semantics.
func compileResolvedExistsMemExpr(n *resolvedExistsExpr, tbl *memTable, params []ParamValue) (func(row []query.Value) (query.Value, error), error) {
	outerCEs := make([]*compiledMemExpr, len(n.OuterExprs))
	for i, oe := range n.OuterExprs {
		ce, err := compileMemExpr(oe, tbl, params)
		if err != nil {
			return nil, err
		}
		outerCEs[i] = ce
	}
	if len(n.CmpOps) > 0 {
		cmpOuterCEs := make([]*compiledMemExpr, len(n.CmpOuterExprs))
		for i, oe := range n.CmpOuterExprs {
			ce, err := compileMemExpr(oe, tbl, params)
			if err != nil {
				return nil, err
			}
			cmpOuterCEs[i] = ce
		}
		cmpOps := n.CmpOps
		eqTrimFixedChar := n.EqTrimFixedChar
		cmpTrimFixedChar := n.CmpTrimFixedChar
		entries := n.CmpEntries
		negated := n.Negated
		return func(row []query.Value) (query.Value, error) {
			var keyBuf [4]query.Value
			var key []query.Value
			if len(outerCEs) <= len(keyBuf) {
				key = keyBuf[:len(outerCEs)]
			} else {
				key = make([]query.Value, len(outerCEs))
			}
			for i, ce := range outerCEs {
				v, err := ce.eval(row)
				if err != nil {
					return query.Value{}, err
				}
				if v.IsNullOrMissing() {
					return query.BoolValue(negated), nil
				}
				if i < len(eqTrimFixedChar) && eqTrimFixedChar[i] {
					v = trimTrailingSpacesValue(v)
				}
				key[i] = v
			}
			var cmpBuf [4]query.Value
			var cmpVals []query.Value
			if len(cmpOuterCEs) <= len(cmpBuf) {
				cmpVals = cmpBuf[:len(cmpOuterCEs)]
			} else {
				cmpVals = make([]query.Value, len(cmpOuterCEs))
			}
			for i, ce := range cmpOuterCEs {
				v, err := ce.eval(row)
				if err != nil {
					return query.Value{}, err
				}
				if v.IsNullOrMissing() {
					return query.BoolValue(negated), nil
				}
				if i < len(cmpTrimFixedChar) && cmpTrimFixedChar[i] {
					v = trimTrailingSpacesValue(v)
				}
				cmpVals[i] = v
			}
			h := query.HashValueTuple(key)
			found := false
			for _, entry := range entries[h] {
				if !valueTuplesEqual(entry.key, key) {
					continue
				}
				if len(entry.tuples) == 0 && len(cmpOps) == 1 {
					if evalExistsSingleCmpBound(cmpOps[0], entry.minVal, entry.maxVal, cmpVals[0]) {
						found = true
					}
					break
				}
				for _, ct := range entry.tuples {
					allMatch := true
					for j, op := range cmpOps {
						if !evalExistsCmpOp(op, ct[j], cmpVals[j]) {
							allMatch = false
							break
						}
					}
					if allMatch {
						found = true
						break
					}
				}
				break
			}
			if negated {
				found = !found
			}
			return query.BoolValue(found), nil
		}, nil
	}
	if n.Int64Domain != nil && len(outerCEs) == 1 {
		ds := n.Int64Domain
		ce0 := outerCEs[0]
		negated := n.Negated
		return func(row []query.Value) (query.Value, error) {
			v, err := ce0.eval(row)
			if err != nil {
				return query.Value{}, err
			}
			if v.IsNullOrMissing() {
				return query.BoolValue(negated), nil
			}
			found := false
			if k, ok := lookupInt64ProbeKey(v); ok {
				found = ds.ContainsInt64(k)
			}
			if negated {
				found = !found
			}
			return query.BoolValue(found), nil
		}, nil
	}
	keySet := n.KeySet
	negated := n.Negated
	return func(row []query.Value) (query.Value, error) {
		var stackBuf [4]query.Value
		var tuple []query.Value
		if len(outerCEs) <= len(stackBuf) {
			tuple = stackBuf[:len(outerCEs)]
		} else {
			tuple = make([]query.Value, len(outerCEs))
		}
		for i, ce := range outerCEs {
			v, err := ce.eval(row)
			if err != nil {
				return query.Value{}, err
			}
			if v.IsNullOrMissing() {
				return query.BoolValue(negated), nil
			}
			tuple[i] = v
		}
		h := query.HashValueTuple(tuple)
		found := false
		for _, cand := range keySet[h] {
			if valueTuplesEqual(cand, tuple) {
				found = true
				break
			}
		}
		if negated {
			found = !found
		}
		return query.BoolValue(found), nil
	}, nil
}

// compileResolvedScalarAggMemExpr compiles a resolvedScalarAggSubqueryExpr into
// an O(1) race-free row evaluator with exact empty-group and NULL-key semantics.
func compileResolvedScalarAggMemExpr(n *resolvedScalarAggSubqueryExpr, tbl *memTable, params []ParamValue) (func(row []query.Value) (query.Value, error), error) {
	outerCEs := make([]*compiledMemExpr, len(n.OuterExprs))
	for i, oe := range n.OuterExprs {
		ce, err := compileMemExpr(oe, tbl, params)
		if err != nil {
			return nil, err
		}
		outerCEs[i] = ce
	}
	emptyVal := n.EmptyVal
	if n.Int64Map != nil && len(outerCEs) == 1 {
		m := n.Int64Map
		ce0 := outerCEs[0]
		return func(row []query.Value) (query.Value, error) {
			v, err := ce0.eval(row)
			if err != nil {
				return query.Value{}, err
			}
			if v.IsNullOrMissing() {
				return emptyVal, nil
			}
			if k, ok := lookupInt64ProbeKey(v); ok {
				if agg, found := m[k]; found {
					return agg, nil
				}
			}
			return emptyVal, nil
		}, nil
	}
	vm := n.ValMap
	return func(row []query.Value) (query.Value, error) {
		var stackBuf [4]query.Value
		var tuple []query.Value
		if len(outerCEs) <= len(stackBuf) {
			tuple = stackBuf[:len(outerCEs)]
		} else {
			tuple = make([]query.Value, len(outerCEs))
		}
		for i, ce := range outerCEs {
			v, err := ce.eval(row)
			if err != nil {
				return query.Value{}, err
			}
			if v.IsNullOrMissing() {
				return emptyVal, nil
			}
			tuple[i] = v
		}
		if len(vm) == 0 {
			return emptyVal, nil
		}
		h := query.HashValueTuple(tuple)
		for _, entry := range vm[h] {
			if valueTuplesEqual(entry.key, tuple) {
				return entry.val, nil
			}
		}
		return emptyVal, nil
	}, nil
}

func cb1b5BuildOuterUUIDCol(meta collections.CollectionMeta, tableName, primaryAlias string) func(*IdentExpr) bool {
	if schema := meta.Options.RowSchema; schema != nil {
		bareFrom := bareTableQualifier(tableName)
		return func(id *IdentExpr) bool {
			if id == nil || len(id.Parts) == 0 {
				return false
			}
			if len(id.Parts) == 2 {
				q := id.Parts[0]
				if q != primaryAlias && q != tableName && q != bareFrom {
					return false
				}
			} else if len(id.Parts) > 2 {
				return false
			}
			colDef, ok := rowSchemaColumnByName(schema, id.Parts[len(id.Parts)-1])
			return ok && colDef.Type == collections.RowColString && isUUIDDeclaredType(colDef.DeclaredType)
		}
	}
	if dc := meta.Options.DocumentConstraints; dc != nil {
		bareFrom := bareTableQualifier(tableName)
		return func(id *IdentExpr) bool {
			if id == nil || len(id.Parts) == 0 {
				return false
			}
			if len(id.Parts) == 2 {
				q := id.Parts[0]
				if q != primaryAlias && q != tableName && q != bareFrom {
					return false
				}
			} else if len(id.Parts) > 2 {
				return false
			}
			colDef, _, ok := docConstraintsColumnByName(dc, id.Parts[len(id.Parts)-1])
			return ok && colDef.Type == collections.RowColString && isUUIDDeclaredType(colDef.DeclaredType)
		}
	}
	return nil
}

func cb1b5ShouldSpillExists(outerRows, innerRows, k int, budget *memBudget) bool {
	if budget == nil || budget.limit < cb1b5MinSpillBudgetBytes || innerRows == 0 || outerRows == 0 {
		return false
	}
	innerKeyBytes := int64(innerRows) * (int64(k)*cb1b5ExistsEntryBytes + 32)
	return innerKeyBytes > budget.limit/2 || budget.used+innerKeyBytes > budget.limit
}

// cb1b5ExtractPureExistsCorrelation extracts pure-equality correlation info
// from a correlated EXISTS/NOT EXISTS expression. Declines inequality EXISTS,
// CHAR(N) trimming, volatile expressions, and outer references outside WHERE.
func (ec *extendedExecCtx) cb1b5ExtractPureExistsCorrelation(
	ex *ExistsExpr,
	outer *outerScope,
) (innerOnly []Expr, innerCorrExprs []Expr, outerCorrExprs []Expr, ok bool) {
	if ex == nil || ex.Query == nil {
		return nil, nil, nil, false
	}
	sub := ex.Query
	if sub.setOp != nil || sub.recursive != nil || sub.Values != nil || sub.Where == nil {
		return nil, nil, nil, false
	}
	if len(sub.GroupBy) > 0 || sub.Having != nil || sub.Limit != nil || sub.Offset != nil {
		return nil, nil, nil, false
	}
	if selectHasVolatileDecorrelate(sub) {
		return nil, nil, nil, false
	}
	for _, item := range sub.Select {
		if !item.Star && containsNonWindowAggregate(item.Expr) {
			return nil, nil, nil, false
		}
	}
	for _, ob := range sub.OrderBy {
		if containsNonWindowAggregate(ob.Expr) {
			return nil, nil, nil, false
		}
	}
	scopeCTEs := ec.allCTESchemas()
	if len(sub.With) > 0 {
		copied := make(map[string]*memTable, len(scopeCTEs)+len(sub.With))
		for k, v := range scopeCTEs {
			copied[k] = v
		}
		scopeCTEs = copied
		for _, cte := range sub.With {
			if cte.Query != nil {
				cAliases, cCols := collectInnerScope(cte.Query, ec.mgr, scopeCTEs)
				if selectRefsOuter(cte.Query, outer, cAliases, cCols, ec.mgr, scopeCTEs) {
					return nil, nil, nil, false
				}
			}
			advanceLocalCTESchema(scopeCTEs, cte, ec.mgr)
		}
	}
	innerAliases, innerCols, err := ec.resolveInnerScope(sub, outer, scopeCTEs)
	if err != nil {
		return nil, nil, nil, false
	}
	if !exprRefsOuter(sub.Where, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
		return nil, nil, nil, false
	}
	if sub.From.Subquery != nil {
		dAliases, dCols := collectInnerScope(sub.From.Subquery, ec.mgr, scopeCTEs)
		if selectRefsOuter(sub.From.Subquery, outer, dAliases, dCols, ec.mgr, scopeCTEs) {
			return nil, nil, nil, false
		}
	}
	if joinRefsOuter(sub.Join, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
		return nil, nil, nil, false
	}
	for _, ej := range sub.ExtraJoins {
		if joinRefsOuter(ej, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
			return nil, nil, nil, false
		}
	}
	for _, item := range sub.Select {
		if !item.Star && exprRefsOuter(item.Expr, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
			return nil, nil, nil, false
		}
	}
	conjs := splitAndConjuncts(sub.Where)
	for _, conj := range conjs {
		if !exprRefsOuter(conj, outer, innerAliases, innerCols, ec.mgr, scopeCTEs) {
			if exprIsVolatileForDecorrelate(conj) {
				return nil, nil, nil, false
			}
			innerOnly = append(innerOnly, conj)
			continue
		}
		bin, isBin := conj.(*BinaryExpr)
		if !isBin || bin.Op != query.OpEq {
			return nil, nil, nil, false
		}
		lOuter := exprRefsOuter(bin.Left, outer, innerAliases, innerCols, ec.mgr, scopeCTEs)
		rOuter := exprRefsOuter(bin.Right, outer, innerAliases, innerCols, ec.mgr, scopeCTEs)
		lInner := exprRefsInner(bin.Left, innerAliases, innerCols, outer)
		rInner := exprRefsInner(bin.Right, innerAliases, innerCols, outer)
		var ie, oe Expr
		if lOuter && !lInner && !rOuter {
			oe, ie = bin.Left, bin.Right
		} else if rOuter && !rInner && !lOuter {
			oe, ie = bin.Right, bin.Left
		} else {
			return nil, nil, nil, false
		}
		if isFixedCharCastExpr(ie) || isFixedCharCastExpr(oe) || exprIsVolatileForDecorrelate(ie) || exprIsVolatileForDecorrelate(oe) {
			return nil, nil, nil, false
		}
		if containsNonWindowAggregate(ie) || exprContainsWindow(ie) {
			return nil, nil, nil, false
		}
		innerCorrExprs = append(innerCorrExprs, ie)
		outerCorrExprs = append(outerCorrExprs, oe)
	}
	if len(innerCorrExprs) == 0 {
		return nil, nil, nil, false
	}
	return innerOnly, innerCorrExprs, outerCorrExprs, true
}

func (ec *extendedExecCtx) cb1b5EvalInnerCorrKeys(sub *SelectStmt, innerOnly, innerCorrExprs, domainPreds []Expr) (*memTable, error) {
	k := len(innerCorrExprs)
	innerProj := make([]SelectItem, k)
	innerGroupBy := make([]Expr, k)
	whereConj := make([]Expr, 0, len(innerOnly)+len(domainPreds)+k)
	whereConj = append(whereConj, innerOnly...)
	whereConj = append(whereConj, domainPreds...)
	for i, ie := range innerCorrExprs {
		innerProj[i] = SelectItem{Expr: ie, Alias: fmt.Sprintf("__corr_%d", i)}
		innerGroupBy[i] = &LiteralExpr{Val: query.Int64Value(int64(i + 1))}
		whereConj = append(whereConj, &UnaryExpr{Op: query.OpIsNotNull, Child: ie})
	}
	innerCopy := *sub
	innerCopy.Select = innerProj
	innerCopy.Where = combineAndConjuncts(whereConj)
	innerCopy.GroupBy = innerGroupBy
	innerCopy.Having = nil
	innerCopy.OrderBy = nil

	origCtx := ec.ctx
	ec.ctx = cb1b5ClearOuterDomain(origCtx)
	defer func() { ec.ctx = origCtx }()
	return ec.evalDecorrelatedInner(&innerCopy)
}

// cb1b5ExtractMemTableCandidateDomain extracts IN (...) (when <= 8192 distinct
// non-null scalar keys and <= 64 KiB string bytes) and/or [min, max] range
// bounds from an already-materialized outer memTable (e.g. q058 derived table u)
// so inner EXISTS/NOT EXISTS scans prune non-candidate rows early.
func (ec *extendedExecCtx) cb1b5ExtractMemTableCandidateDomain(
	outerTbl *memTable,
	aliasedOuter *memTable,
	outerCorrExprs []Expr,
	existing *cb1b5OuterDomain,
) (*cb1b5OuterDomain, bool) {
	d := existing
	if d == nil {
		d = &cb1b5OuterDomain{}
	}
	added := false
	for _, oe := range outerCorrExprs {
		id, isIdent := oe.(*IdentExpr)
		if !isIdent || d.hasCol(id) || isFixedCharCastExpr(id) || aliasedOuter.isUUIDColumn(id) {
			continue
		}
		ce, err := compileMemExpr(id, aliasedOuter, ec.params)
		if err != nil {
			continue
		}
		maxInVals, maxStrBytes := cb1b5OuterDomainInLimits(ec.budget)
		seen := make(map[uint64][]query.Value)
		var uniq []query.Value
		var minV, maxV query.Value
		haveMinMax := false
		var strBytes int64
		inEligible := maxInVals > 0
		for i, row := range outerTbl.rows {
			if i&4095 == 0 && ec.ctx.Err() != nil {
				return d, added
			}
			v, vErr := ce.eval(row)
			if vErr != nil {
				inEligible = false
				haveMinMax = false
				break
			}
			if v.IsNullOrMissing() {
				continue
			}
			if !isNativeInListScalarValue(v) {
				inEligible = false
				haveMinMax = false
				break
			}
			if !haveMinMax {
				minV, maxV = v, v
				haveMinMax = true
			} else {
				if cmp, ok := query.CompareValues(v, minV, query.NullSemanticsSQL); ok && cmp < 0 {
					minV = v
				} else if !ok {
					haveMinMax = false
				}
				if haveMinMax {
					if cmp, ok := query.CompareValues(v, maxV, query.NullSemanticsSQL); ok && cmp > 0 {
						maxV = v
					} else if !ok {
						haveMinMax = false
					}
				}
			}
			if inEligible {
				if v.Kind == query.KindString {
					strBytes += int64(len(v.Bytes))
					if strBytes > maxStrBytes {
						inEligible = false
						continue
					}
				}
				h := query.HashValue(v)
				dup := false
				for _, ex := range seen[h] {
					if cmp, ok := query.CompareValues(ex, v, query.NullSemanticsSQL); ok && cmp == 0 {
						dup = true
						break
					}
				}
				if !dup {
					if len(uniq) >= maxInVals {
						inEligible = false
						continue
					}
					seen[h] = append(seen[h], v)
					uniq = append(uniq, v)
				}
			}
		}
		if inEligible && len(uniq) > 0 {
			cost := int64(len(uniq))*cb1b10OuterDomainEntryBytes + strBytes + 64
			if err := d.chargeBytes(ec.budget, cost); err == nil {
				litList := make([]Expr, len(uniq))
				for i, v := range uniq {
					litList[i] = &LiteralExpr{Val: v}
				}
				d.addPred(id, &InExpr{Child: id, List: litList})
				cb1b5OuterDomainPushdownOps.Add(1)
				cb1b10OuterDomainInListOps.Add(1)
				if len(uniq) > cb1b5MaxOuterDomainInVals {
					cb1b10OuterDomainInListOver8192.Add(1)
				}
				added = true
				continue
			}
		}
		if haveMinMax {
			d.addPred(id, &BinaryExpr{Op: query.OpGte, Left: id, Right: &LiteralExpr{Val: minV}})
			d.addPred(id, &BinaryExpr{Op: query.OpLte, Left: id, Right: &LiteralExpr{Val: maxV}})
			cb1b5OuterDomainPushdownOps.Add(1)
			added = true
		}
	}
	return d, added
}

// cb1b5TryOuterDerivedOrCTEExists handles selective derived-table (q058) and
// CTE (q027) outer sources with top-level pure-equality correlated EXISTS /
// NOT EXISTS:
//   - extracts candidate IN / [minKey, maxKey] bounds from outerTbl to prune the
//     inner scan (avoiding 98%-row full scans on hits!), and
//   - spills the semi/anti-join via internal/queryspill.Store when inner keys
//     exceed memBudget/2 (>= 256 KiB).
//
// CRITICAL: Never returns ErrUnsupportedSQL when declining — returns handled=false
// so the existing decorrelator runs cleanly.
func (ec *extendedExecCtx) cb1b5TryOuterDerivedOrCTEExists(stmt *SelectStmt, outer *outerScope) (*memTable, bool, error) {
	if outer != nil || stmt == nil || stmt.Where == nil || ec.cb1b5IsBoundFrom(stmt) {
		return nil, false, nil
	}
	if stmt.Join != nil || len(stmt.ExtraJoins) > 0 || stmt.Unnest != nil || len(stmt.From.ColumnAliases) > 0 {
		return nil, false, nil
	}

	var (
		outerTbl  *memTable
		isDerived bool
		origAlias string
		origName  string
	)
	if stmt.From.Subquery != nil && stmt.From.Name == "" {
		if stmt.From.Alias == "" {
			return nil, false, nil
		}
		// Only intercept derived tables whose WHERE has a correlated EXISTS/NOT EXISTS.
		if !exprHasExists(stmt.Where) {
			return nil, false, nil
		}
		isDerived = true
		origAlias = stmt.From.Alias
		origName = origAlias
	} else {
		var isCTE bool
		outerTbl, isCTE = ec.ctes[stmt.From.Name]
		if !isCTE || outerTbl == nil || len(outerTbl.rows) == 0 {
			return nil, false, nil
		}
		origName = stmt.From.Name
		origAlias = stmt.From.Alias
		if origAlias == "" {
			origAlias = stmt.From.Name
		}
	}

	// Quick pre-check before materializing a derived table: must have a top-level
	// *ExistsExpr conjunct.
	conjs := splitAndConjuncts(stmt.Where)
	hasAnyExists := false
	for _, c := range conjs {
		if _, ok := c.(*ExistsExpr); ok {
			hasAnyExists = true
			break
		}
	}
	if !hasAnyExists {
		return nil, false, nil
	}

	// Only take derived-table interception when the subquery is non-volatile and
	// at least one top-level pure-equality correlated EXISTS conjunct exists,
	// so we never execute a volatile subquery or double-execute an ineligible one.
	if isDerived {
		subQ := stmt.From.Subquery
		if subQ == nil || subQ.setOp != nil || subQ.recursive != nil || selectHasVolatileDecorrelate(subQ) {
			return nil, false, nil
		}
		// Build a tentative outer scope from the derived subquery's projected aliases.
		tentCols := make(map[string]bool, len(subQ.Select)+2)
		for _, item := range subQ.Select {
			if item.Star {
				return nil, false, nil
			}
			if item.Alias != "" {
				tentCols[item.Alias] = true
			} else if id, ok := item.Expr.(*IdentExpr); ok && len(id.Parts) > 0 {
				tentCols[id.Parts[len(id.Parts)-1]] = true
			}
		}
		tentScope := &outerScope{
			aliases: make(map[string]bool, 4),
			columns: tentCols,
		}
		registerScopeSourceAlias(tentScope.aliases, origName, origAlias)
		eligible := false
		for _, c := range conjs {
			ex, ok := c.(*ExistsExpr)
			if !ok {
				continue
			}
			if _, _, _, okCorr := ec.cb1b5ExtractPureExistsCorrelation(ex, tentScope); okCorr {
				eligible = true
				break
			}
		}
		if !eligible {
			return nil, false, nil
		}
		var err error
		outerTbl, err = ec.evalSelect(subQ, nil)
		if err != nil {
			if errors.Is(err, ErrUnsupportedSQL) {
				return nil, false, nil
			}
			return nil, false, err
		}
		outerTbl = normalizeDerivedMemTable(outerTbl, subQ)
		if outerTbl == nil || len(outerTbl.rows) == 0 {
			return nil, false, nil
		}
	}
	if len(outerTbl.recordSlots) > 0 || len(outerTbl.syntheticDocSlots) > 0 || len(outerTbl.syntheticBSONDocSlots) > 0 {
		return nil, false, nil
	}

	curScope := &outerScope{
		aliases: make(map[string]bool, 4),
		columns: make(map[string]bool, len(outerTbl.columns)+2),
	}
	registerScopeSourceAlias(curScope.aliases, origName, origAlias)
	for _, cn := range outerTbl.columns {
		curScope.columns[cn] = true
	}

	targetIdx := -1
	var (
		targetEx       *ExistsExpr
		innerOnly      []Expr
		innerCorrExprs []Expr
		outerCorrExprs []Expr
	)
	for i, conj := range conjs {
		ex, ok := conj.(*ExistsExpr)
		if !ok {
			continue
		}
		io, ic, oc, okCorr := ec.cb1b5ExtractPureExistsCorrelation(ex, curScope)
		if !okCorr {
			continue
		}
		targetIdx = i
		targetEx = ex
		innerOnly = io
		innerCorrExprs = ic
		outerCorrExprs = oc
		break
	}
	if targetIdx < 0 {
		return nil, false, nil
	}

	aliasedOuter := outerTbl.cloneWithAlias(origAlias, origName)
	aliasedOuter.databaseName = DatabaseNameFromContext(ec.ctx)
	aliasedOuter.catalogCtx = ec.ctx
	aliasedOuter.sessionLookup = SessionParamLookupFromContext(ec.ctx)
	var savedBudgetBeforeExists int64
	if ec.budget != nil {
		savedBudgetBeforeExists = ec.budget.used
	}
	directDomain := cb1b5ExtractDirectOuterDomain(conjs, aliasedOuter.isUUIDColumn)
	outerDomain, addedCand := ec.cb1b5ExtractMemTableCandidateDomain(outerTbl, aliasedOuter, outerCorrExprs, directDomain)
	defer outerDomain.Release()
	var domainPreds []Expr
	if outerDomain != nil {
		domainPreds = outerDomain.instantiate(ec, targetEx.Query, innerCorrExprs, outerCorrExprs, aliasedOuter.isUUIDColumn)
	}

	k := len(innerCorrExprs)
	spillEligible := ec.budget != nil && ec.budget.limit >= cb1b5MinSpillBudgetBytes
	// For CTEs without candidate pushdown or spill need, leave the existing path untouched.
	if !isDerived && !addedCand && !spillEligible {
		return nil, false, nil
	}

	trySpilledCTEFallback := func(origErr error) (*memTable, bool, error) {
		if isDerived || !errors.Is(origErr, query.ErrMemoryLimitExceeded) || !ec.canUseJoinCTESpill() {
			return nil, false, origErr
		}
		outerDomain.Release()
		if ec.budget != nil {
			ec.budget.used = savedBudgetBeforeExists
		}
		if res, handled, fbErr := ec.tryExecCTENotExistsSpilled(stmt, nil, true); fbErr != nil || handled {
			return res, handled, fbErr
		}
		return nil, false, origErr
	}

	innerTbl, innerSpill, err := ec.cb1b5EvalInnerCorrKeysSpillable(targetEx.Query, innerOnly, innerCorrExprs, domainPreds)
	if err != nil {
		if errors.Is(err, ErrUnsupportedSQL) {
			outerDomain.Release()
			if ec.budget != nil {
				ec.budget.used = savedBudgetBeforeExists
			}
			return nil, false, nil
		}
		return trySpilledCTEFallback(err)
	}
	if innerSpill != nil {
		defer innerSpill.Close()
	}

	needSpill := innerSpill != nil || cb1b5ShouldSpillExists(len(outerTbl.rows), len(innerTbl.rows), k, ec.budget)
	if !needSpill && !addedCand {
		outerDomain.Release()
		if ec.budget != nil {
			ec.budget.used = savedBudgetBeforeExists
		}
		return nil, false, nil
	}

	outerCorrCEs := make([]*compiledMemExpr, k)
	for i, oe := range outerCorrExprs {
		ce, cErr := compileMemExpr(oe, aliasedOuter, ec.params)
		if cErr != nil {
			outerDomain.Release()
			if ec.budget != nil {
				ec.budget.used = savedBudgetBeforeExists
			}
			return nil, false, nil
		}
		outerCorrCEs[i] = ce
	}

	var filtered *memTable
	if innerSpill != nil {
		filtered, err = cb1b5SpillExistsSemiJoinFromStore(ec.ctx, outerTbl, outerCorrCEs, innerSpill, k, targetEx.Negated, ec.budget)
		if err != nil {
			innerSpill.Close()
			innerSpill = nil
			return trySpilledCTEFallback(err)
		}
	} else if needSpill {
		filtered, err = cb1b5SpillExistsSemiJoin(ec.ctx, outerTbl, outerCorrCEs, innerTbl.rows, k, targetEx.Negated, ec.budget)
		if err != nil {
			return trySpilledCTEFallback(err)
		}
	} else {
		// In-memory semi/anti-join probe using the candidate-pruned inner key set.
		keySet := make(map[uint64][][]query.Value, len(innerTbl.rows))
		for i, r := range innerTbl.rows {
			if i&4095 == 0 {
				if err := ec.ctx.Err(); err != nil {
					return nil, false, err
				}
			}
			if len(r) < k {
				continue
			}
			hasNull := false
			for j := 0; j < k; j++ {
				if r[j].IsNullOrMissing() {
					hasNull = true
					break
				}
			}
			if hasNull {
				continue
			}
			tup := r[:k:k]
			h := query.HashValueTuple(tup)
			dup := false
			for _, ex := range keySet[h] {
				if valueTuplesEqual(ex, tup) {
					dup = true
					break
				}
			}
			if !dup {
				keySet[h] = append(keySet[h], tup)
			}
		}
		outRows := make([][]query.Value, 0, len(outerTbl.rows))
		keyBuf := make([]query.Value, k)
		for i, row := range outerTbl.rows {
			if i&4095 == 0 {
				if err := ec.ctx.Err(); err != nil {
					return nil, false, err
				}
			}
			hasNull := false
			for j, ce := range outerCorrCEs {
				v, vErr := ce.eval(row)
				if vErr != nil {
					return nil, false, nil
				}
				if v.IsNullOrMissing() {
					hasNull = true
					break
				}
				keyBuf[j] = v
			}
			found := false
			if !hasNull {
				h := query.HashValueTuple(keyBuf)
				for _, cand := range keySet[h] {
					if valueTuplesEqual(cand, keyBuf) {
						found = true
						break
					}
				}
			}
			if found != targetEx.Negated {
				outRows = append(outRows, row)
			}
		}
		filtered = newMemTable(outerTbl.columns)
		filtered.inheritColumnMetadata(outerTbl)
		filtered.rows = outRows
	}

	rem := make([]Expr, 0, len(conjs)-1)
	for i, c := range conjs {
		if i != targetIdx {
			rem = append(rem, c)
		}
	}
	stmtCopy := *stmt
	stmtCopy.With = nil
	stmtCopy.From = TableRef{Name: origName, Alias: origAlias}
	stmtCopy.Where = combineAndConjuncts(rem)
	stmtCopy.HasExtended = true
	restoreFrom := ec.cb1b5WithBoundFrom(&stmtCopy, filtered, origName)
	defer restoreFrom()
	res, err := ec.evalSelect(&stmtCopy, nil)
	if err != nil {
		return nil, false, err
	}
	return res, true, nil
}

func exprHasExists(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *ExistsExpr:
		return true
	case *BinaryExpr:
		return exprHasExists(n.Left) || exprHasExists(n.Right)
	case *UnaryExpr:
		return exprHasExists(n.Child)
	default:
		return false
	}
}

// cb1b5TryDecorrelateWithOuterDomain propagates outer-WHERE domain constraints
// into sibling correlated scalar aggregate subqueries (q031) and selective
// outer-filter EXISTS/NOT EXISTS subqueries (q092), and spills oversized
// EXISTS/NOT EXISTS semi/anti-joins via internal/queryspill.Store.
func (ec *extendedExecCtx) cb1b5TryDecorrelateWithOuterDomain(
	col *collections.Collection,
	meta collections.CollectionMeta,
	stmt *SelectStmt,
	curScope *outerScope,
	outerUUIDCol func(*IdentExpr) bool,
) (*memTable, Expr, bool, bool, error) {
	conjs := splitAndConjuncts(stmt.Where)
	if len(conjs) < 2 {
		return nil, nil, false, false, nil
	}

	hasCorrScalarAgg := false
	hasCorrExists := false
	hasSupport := false
	cb1b5IsCorrScalarAgg := func(sub *SubqueryExpr) bool {
		if sub == nil || sub.Query == nil || len(sub.Query.Select) != 1 || sub.Query.Select[0].Star {
			return false
		}
		if _, _, ok := classifyDecorrelatableScalarAgg(sub.Query.Select[0].Expr); !ok {
			return false
		}
		ia, ic, err := ec.resolveInnerScope(sub.Query, curScope, ec.ctes)
		return err == nil && selectRefsOuter(sub.Query, curScope, ia, ic, ec.mgr, ec.ctes)
	}
	for _, conj := range conjs {
		if bin, ok := conj.(*BinaryExpr); ok && bin.Op == query.OpEq {
			if sub, okL := bin.Left.(*SubqueryExpr); okL && !exprHasSubquery(bin.Right) {
				if cb1b5IsCorrScalarAgg(sub) {
					hasCorrScalarAgg = true
					continue
				}
			}
			if sub, okR := bin.Right.(*SubqueryExpr); okR && !exprHasSubquery(bin.Left) {
				if cb1b5IsCorrScalarAgg(sub) {
					hasCorrScalarAgg = true
					continue
				}
			}
		}
		if ex, ok := conj.(*ExistsExpr); ok {
			if _, _, _, okCorr := ec.cb1b5ExtractPureExistsCorrelation(ex, curScope); okCorr {
				hasCorrExists = true
				continue
			}
		}
		if !exprHasSubquery(conj) && !exprIsVolatileForDecorrelate(conj) && !exprNeedsExtended(conj) {
			hasSupport = true
			continue
		}
		if inSub, ok := conj.(*InSubqueryExpr); ok && !inSub.Negated {
			ia, ic, err := ec.resolveInnerScope(inSub.Query, curScope, ec.ctes)
			if err == nil && !selectRefsOuter(inSub.Query, curScope, ia, ic, ec.mgr, ec.ctes) {
				hasSupport = true
			}
		}
	}
	if (!hasCorrScalarAgg && !hasCorrExists) || !hasSupport {
		return nil, nil, false, false, nil
	}

	workConjs := make([]Expr, len(conjs))
	copy(workConjs, conjs)
	var pureOuterFilters []Expr

	// Pass 1: Resolve uncorrelated IN subqueries first (e.g. q031's LIMIT 5 IPs).
	for i, conj := range workConjs {
		if inSub, ok := conj.(*InSubqueryExpr); ok && !inSub.Negated {
			ia, ic, err := ec.resolveInnerScope(inSub.Query, curScope, ec.ctes)
			if err != nil {
				if errors.Is(err, ErrUnsupportedSQL) {
					return nil, nil, false, false, nil
				}
				return nil, nil, false, false, err
			}
			if !selectRefsOuter(inSub.Query, curScope, ia, ic, ec.mgr, ec.ctes) {
				resolved, err := ec.resolveInSubqueryForNative(inSub, curScope, outerUUIDCol)
				if err != nil {
					if errors.Is(err, ErrUnsupportedSQL) {
						return nil, nil, false, false, nil
					}
					return nil, nil, false, false, err
				}
				workConjs[i] = resolved
			}
		}
		if !exprHasSubquery(workConjs[i]) && !exprIsVolatileForDecorrelate(workConjs[i]) && !exprNeedsExtended(workConjs[i]) && !exprHasCustomNode(workConjs[i]) {
			pureOuterFilters = append(pureOuterFilters, workConjs[i])
		}
	}

	// Pass 2: Extract direct outer domain constraints (=, IN, range, BETWEEN).
	domain := cb1b5ExtractDirectOuterDomain(workConjs, outerUUIDCol)
	if domain == nil {
		domain = &cb1b5OuterDomain{}
	}
	defer domain.Release()

	// Pass 3 (q067, q088, q092): When pure outer filters exist (e.g.
	// h.AdvEngineID <> 0, h.SearchPhrase <> '' AND h.SearchEngineID <> 0) and a
	// correlated EXISTS correlation column is unconstrained, extract its
	// complete candidate value domain up to the budgeted ExprInList limit
	// (colPredIntIn / colPredDictIn — replacing the fixed 8192 cliff!) and fall
	// back to [MIN(col), MAX(col)] range bounds when cardinality exceeds budget.
	shortCircuitFalse := false
	if hasCorrExists && len(pureOuterFilters) > 0 {
		for i, conj := range workConjs {
			if err := ec.ctx.Err(); err != nil {
				return nil, nil, false, false, err
			}
			ex, ok := conj.(*ExistsExpr)
			if !ok {
				continue
			}
			_, _, outerCorrExprs, okCorr := ec.cb1b5ExtractPureExistsCorrelation(ex, curScope)
			if !okCorr {
				continue
			}
			for _, oe := range outerCorrExprs {
				if err := ec.ctx.Err(); err != nil {
					return nil, nil, false, false, err
				}
				if domain.hasCol(oe) {
					continue
				}
				id, isIdent := oe.(*IdentExpr)
				if !isIdent || isUUIDExpr(outerUUIDCol, id) || isFixedCharCastExpr(id) {
					continue
				}
				candConj := make([]Expr, 0, len(pureOuterFilters)+1)
				candConj = append(candConj, pureOuterFilters...)
				candConj = append(candConj, &UnaryExpr{Op: query.OpIsNotNull, Child: id})
				maxInVals, maxStrBytes := cb1b5OuterDomainInLimits(ec.budget)
				if maxInVals > 0 {
					var savedCandBudget int64
					if ec.budget != nil {
						savedCandBudget = ec.budget.used
					}
					candStmt := &SelectStmt{
						Select:  []SelectItem{{Expr: id, Alias: "__cand"}},
						From:    stmt.From,
						Where:   combineAndConjuncts(candConj),
						GroupBy: []Expr{&LiteralExpr{Val: query.Int64Value(1)}},
						Limit:   &LiteralExpr{Val: query.Int64Value(int64(maxInVals + 1))},
					}
					candTbl, cErr := ec.evalDecorrelatedInner(candStmt)
					if cErr != nil && (errors.Is(cErr, context.Canceled) || errors.Is(cErr, context.DeadlineExceeded)) {
						if ec.budget != nil {
							ec.budget.used = savedCandBudget
						}
						return nil, nil, false, false, cErr
					}
					candRows := 0
					if cErr == nil && candTbl != nil {
						candRows = len(candTbl.rows)
					}
					if cErr == nil && candRows == 0 {
						if ec.budget != nil {
							ec.budget.used = savedCandBudget
						}
						if !ex.Negated {
							workConjs[i] = &LiteralExpr{Val: query.BoolValue(false)}
							shortCircuitFalse = true
							break
						}
						continue
					}
					if cErr == nil && candRows <= maxInVals {
						uniq, allScalar, uErr := ec.collectUniqueSingleKeyValues(candTbl.rows)
						if ec.budget != nil {
							ec.budget.used = savedCandBudget
						}
						if uErr == nil && allScalar && len(uniq) > 0 && len(uniq) <= maxInVals {
							var strBytes int64
							tooBig := false
							litList := make([]Expr, len(uniq))
							for li, v := range uniq {
								if v.Kind == query.KindString {
									strBytes += int64(len(v.Bytes))
									if strBytes > maxStrBytes {
										tooBig = true
										break
									}
								}
								litList[li] = &LiteralExpr{Val: v}
							}
							if !tooBig {
								cost := int64(len(uniq))*cb1b10OuterDomainEntryBytes + strBytes + 64
								if bErr := domain.chargeBytes(ec.budget, cost); bErr == nil {
									domain.addPred(id, &InExpr{Child: id, List: litList})
									cb1b5OuterDomainPushdownOps.Add(1)
									cb1b10OuterDomainInListOps.Add(1)
									if len(uniq) > cb1b5MaxOuterDomainInVals {
										cb1b10OuterDomainInListOver8192.Add(1)
									}
									continue
								}
							}
						}
					} else if ec.budget != nil {
						ec.budget.used = savedCandBudget
					}
				}
				// Cardinality or string bytes exceeded budgeted IN limit: push [MIN, MAX] range bounds.
				mmStmt := &SelectStmt{
					Select: []SelectItem{
						{Expr: &FuncExpr{Name: "MIN", Args: []Expr{id}}, Alias: "__min_c"},
						{Expr: &FuncExpr{Name: "MAX", Args: []Expr{id}}, Alias: "__max_c"},
					},
					From:  stmt.From,
					Where: combineAndConjuncts(candConj),
				}
				if mmTbl, mmErr := ec.evalDecorrelatedInner(mmStmt); mmErr == nil && len(mmTbl.rows) == 1 && len(mmTbl.rows[0]) == 2 {
					minV, maxV := mmTbl.rows[0][0], mmTbl.rows[0][1]
					if !minV.IsNullOrMissing() && !maxV.IsNullOrMissing() && isNativeInListScalarValue(minV) && isNativeInListScalarValue(maxV) {
						domain.addPred(id, &BinaryExpr{Op: query.OpGte, Left: id, Right: &LiteralExpr{Val: minV}})
						domain.addPred(id, &BinaryExpr{Op: query.OpLte, Left: id, Right: &LiteralExpr{Val: maxV}})
						cb1b5OuterDomainPushdownOps.Add(1)
					}
				} else if mmErr != nil && (errors.Is(mmErr, context.Canceled) || errors.Is(mmErr, context.DeadlineExceeded)) {
					return nil, nil, false, false, mmErr
				}
			}
			if shortCircuitFalse {
				break
			}
		}
	}

	origCtx := ec.ctx
	runWithDomain := func(fn func()) {
		if len(domain.byCol) > 0 {
			ec.ctx = cb1b5WithOuterDomain(origCtx, domain)
			defer func() { ec.ctx = origCtx }()
		}
		fn()
	}

	// Pass 4: Decorrelate sibling correlated scalar agg (q031) and EXISTS (q092).
	for i, conj := range workConjs {
		if bin, ok := conj.(*BinaryExpr); ok && bin.Op == query.OpEq {
			if sub, okL := bin.Left.(*SubqueryExpr); okL && !exprHasSubquery(bin.Right) && cb1b5IsCorrScalarAgg(sub) {
				var (
					dec  Expr
					dErr error
				)
				runWithDomain(func() {
					dec, dErr = ec.decorrelateScalarAggSubquery(sub, curScope)
				})
				if dErr != nil {
					if errors.Is(dErr, ErrUnsupportedSQL) {
						return nil, nil, false, false, nil
					}
					return nil, nil, false, false, dErr
				}
				if agg, isAgg := dec.(*resolvedScalarAggSubqueryExpr); isAgg {
					if nat, okNat := cb1b5RewriteSmallScalarAggConjunctToNative(bin, agg, bin.Right, outerUUIDCol); okNat {
						workConjs[i] = nat
						continue
					}
				}
				workConjs[i] = &BinaryExpr{Op: bin.Op, Left: dec, Right: bin.Right}
				continue
			}
			if sub, okR := bin.Right.(*SubqueryExpr); okR && !exprHasSubquery(bin.Left) && cb1b5IsCorrScalarAgg(sub) {
				var (
					dec  Expr
					dErr error
				)
				runWithDomain(func() {
					dec, dErr = ec.decorrelateScalarAggSubquery(sub, curScope)
				})
				if dErr != nil {
					if errors.Is(dErr, ErrUnsupportedSQL) {
						return nil, nil, false, false, nil
					}
					return nil, nil, false, false, dErr
				}
				if agg, isAgg := dec.(*resolvedScalarAggSubqueryExpr); isAgg {
					if nat, okNat := cb1b5RewriteSmallScalarAggConjunctToNative(bin, agg, bin.Left, outerUUIDCol); okNat {
						workConjs[i] = nat
						continue
					}
				}
				workConjs[i] = &BinaryExpr{Op: bin.Op, Left: bin.Left, Right: dec}
				continue
			}
		}
		if ex, ok := conj.(*ExistsExpr); ok {
			_, _, _, isCorrExists := ec.cb1b5ExtractPureExistsCorrelation(ex, curScope)
			if io, ic, oc, okCorr := ec.cb1b5ExtractPureExistsCorrelation(ex, curScope); okCorr {
				// Under a spill-eligible budget with selective pure outer filters,
				// check if a queryspill-backed semi/anti-join avoids materializing
				// an oversized inner KeySet in memory (q092). When spill is not
				// needed, reuse innerTbl directly instead of re-executing the inner query.
				if ec.budget != nil && ec.budget.limit >= cb1b5MinSpillBudgetBytes && len(pureOuterFilters) > 0 {
					domainPreds := domain.instantiate(ec, ex.Query, ic, oc, outerUUIDCol)
					innerTbl, innerSpill, iErr := ec.cb1b5EvalInnerCorrKeysSpillable(ex.Query, io, ic, domainPreds)
					if iErr != nil && !errors.Is(iErr, ErrUnsupportedSQL) {
						return nil, nil, false, false, iErr
					}
					if innerSpill != nil {
						defer innerSpill.Close()
					}
					if iErr == nil {
						if innerSpill != nil || cb1b5ShouldSpillExists(len(innerTbl.rows), len(innerTbl.rows), len(ic), ec.budget) {
							origAlias := stmt.From.Alias
							if origAlias == "" {
								origAlias = stmt.From.Name
							}
							// Narrow outerFilteredStmt projection to ONLY columns referenced by
							// stmt (instead of SELECT *) so 105-column tables like hits avoid
							// 10x-25x unnecessary memory amplification.
							outerSel := cb1b10NarrowOuterSelectItems(ec, stmt, origAlias, curScope)
							outerFilteredStmt := &SelectStmt{
								Select: outerSel,
								From:   stmt.From,
								Where:  combineAndConjuncts(pureOuterFilters),
							}
							outerTbl, oErr := ec.evalDecorrelatedInner(outerFilteredStmt)
							if oErr != nil && !errors.Is(oErr, ErrUnsupportedSQL) {
								return nil, nil, false, false, oErr
							}
							if oErr == nil && (innerSpill != nil || cb1b5ShouldSpillExists(len(outerTbl.rows), len(innerTbl.rows), len(ic), ec.budget)) {
								aliasedOuter := outerTbl.cloneWithAlias(origAlias, stmt.From.Name)
								outerCorrCEs := make([]*compiledMemExpr, len(oc))
								allOK := true
								for ci, oe := range oc {
									ce, cErr := compileMemExpr(oe, aliasedOuter, ec.params)
									if cErr != nil {
										allOK = false
										break
									}
									outerCorrCEs[ci] = ce
								}
								if allOK {
									var (
										filtered *memTable
										sErr     error
									)
									if innerSpill != nil {
										filtered, sErr = cb1b5SpillExistsSemiJoinFromStore(ec.ctx, outerTbl, outerCorrCEs, innerSpill, len(ic), ex.Negated, ec.budget)
									} else {
										filtered, sErr = cb1b5SpillExistsSemiJoin(ec.ctx, outerTbl, outerCorrCEs, innerTbl.rows, len(ic), ex.Negated, ec.budget)
									}
									if sErr != nil {
										return nil, nil, false, false, sErr
									}
									rem := make([]Expr, 0, len(workConjs)-1)
									for ri, rc := range workConjs {
										if ri != i {
											rem = append(rem, rc)
										}
									}
									stmtCopy := *stmt
									stmtCopy.With = nil
									stmtCopy.From = TableRef{Name: stmt.From.Name, Alias: origAlias}
									stmtCopy.Where = combineAndConjuncts(rem)
									stmtCopy.HasExtended = true
									restoreFrom := ec.cb1b5WithBoundFrom(&stmtCopy, filtered, stmt.From.Name)
									defer restoreFrom()
									res, rErr := ec.evalSelect(&stmtCopy, nil)
									if rErr != nil {
										return nil, nil, false, false, rErr
									}
									return res, nil, true, true, nil
								}
							}
						}
						if innerSpill == nil {
							// For composite positive EXISTS (k >= 2, e.g. q092 (UserID, EventDate))
							// with infallible sibling predicates, push budgeted single-column IN
							// prefilters directly into a narrowed native outer columnar scan and
							// probe the composite KeySet in memory (or via spill) so large outer
							// tables like 100M-row hits skip 99%+ of rows inside query/ instead of
							// falling back past compilePushdownWhereFilter.
							if !ex.Negated && len(ic) >= 2 && len(innerTbl.rows) > 0 {
								allOtherInfallible := true
								for ri, rc := range workConjs {
									if ri != i && !exprIsInfallibleNoSideEffects(rc) {
										allOtherInfallible = false
										break
									}
								}
								if allOtherInfallible {
									for _, oe := range oc {
										if !exprIsInfallibleNoSideEffects(oe) {
											allOtherInfallible = false
											break
										}
									}
								}
								if allOtherInfallible {
									prefilters, preCharged := ec.cb1b10BuildCompositeInnerPrefilters(innerTbl.rows, oc, outerUUIDCol)
									if len(prefilters) > 0 {
										releasePre := func() {
											if preCharged > 0 && ec.budget != nil {
												ec.budget.releaseBytes(preCharged)
												preCharged = 0
											}
										}
										origAlias := stmt.From.Alias
										if origAlias == "" {
											origAlias = stmt.From.Name
										}
										outerWhere := make([]Expr, 0, len(pureOuterFilters)+len(prefilters))
										outerWhere = append(outerWhere, pureOuterFilters...)
										outerWhere = append(outerWhere, prefilters...)
										outerSel := cb1b10NarrowOuterSelectItems(ec, stmt, origAlias, curScope)
										outerFilteredStmt := &SelectStmt{
											Select: outerSel,
											From:   stmt.From,
											Where:  combineAndConjuncts(outerWhere),
										}
										outerTbl, oErr := ec.evalDecorrelatedInner(outerFilteredStmt)
										releasePre()
										if oErr != nil && !errors.Is(oErr, ErrUnsupportedSQL) {
											return nil, nil, false, false, oErr
										}
										if oErr == nil {
											aliasedOuter := outerTbl.cloneWithAlias(origAlias, stmt.From.Name)
											outerCorrCEs := make([]*compiledMemExpr, len(oc))
											allOK := true
											for ci, oe := range oc {
												ce, cErr := compileMemExpr(oe, aliasedOuter, ec.params)
												if cErr != nil {
													allOK = false
													break
												}
												outerCorrCEs[ci] = ce
											}
											if allOK {
												k := len(ic)
												var (
													filtered *memTable
													fErr     error
												)
												if cb1b5ShouldSpillExists(len(outerTbl.rows), len(innerTbl.rows), k, ec.budget) {
													filtered, fErr = cb1b5SpillExistsSemiJoin(ec.ctx, outerTbl, outerCorrCEs, innerTbl.rows, k, false, ec.budget)
												} else {
													keySet := make(map[uint64][][]query.Value, len(innerTbl.rows))
													for _, r := range innerTbl.rows {
														if len(r) < k {
															continue
														}
														hasNull := false
														for j := 0; j < k; j++ {
															if r[j].IsNullOrMissing() {
																hasNull = true
																break
															}
														}
														if hasNull {
															continue
														}
														tup := r[:k:k]
														h := query.HashValueTuple(tup)
														dup := false
														for _, exK := range keySet[h] {
															if valueTuplesEqual(exK, tup) {
																dup = true
																break
															}
														}
														if !dup {
															keySet[h] = append(keySet[h], tup)
														}
													}
													outRows := make([][]query.Value, 0, len(outerTbl.rows))
													keyBuf := make([]query.Value, k)
													for oi, row := range outerTbl.rows {
														if oi&4095 == 0 {
															if cErr := ec.ctx.Err(); cErr != nil {
																fErr = cErr
																break
															}
														}
														hasNull := false
														for j, ce := range outerCorrCEs {
															v, vErr := ce.eval(row)
															if vErr != nil {
																fErr = vErr
																break
															}
															if v.IsNullOrMissing() {
																hasNull = true
																break
															}
															keyBuf[j] = v
														}
														if fErr != nil {
															break
														}
														if hasNull {
															continue
														}
														h := query.HashValueTuple(keyBuf)
														for _, cand := range keySet[h] {
															if valueTuplesEqual(cand, keyBuf) {
																outRows = append(outRows, row)
																break
															}
														}
													}
													if fErr == nil {
														filtered = newMemTable(outerTbl.columns)
														filtered.inheritColumnMetadata(outerTbl)
														filtered.rows = outRows
													}
												}
												if fErr != nil {
													return nil, nil, false, false, fErr
												}
												rem := make([]Expr, 0, len(workConjs)-1)
												for ri, rc := range workConjs {
													if ri != i {
														rem = append(rem, rc)
													}
												}
												stmtCopy := *stmt
												stmtCopy.With = nil
												stmtCopy.From = TableRef{Name: stmt.From.Name, Alias: origAlias}
												stmtCopy.Where = combineAndConjuncts(rem)
												stmtCopy.HasExtended = true
												restoreFrom := ec.cb1b5WithBoundFrom(&stmtCopy, filtered, stmt.From.Name)
												defer restoreFrom()
												res, rErr := ec.evalSelect(&stmtCopy, nil)
												if rErr != nil {
													return nil, nil, false, false, rErr
												}
												return res, nil, true, true, nil
											}
										}
									}
								}
							}
							// Reuse already-evaluated innerTbl instead of executing the inner query twice.
							if reused, rErr := ec.cb1b5BuildExistsExprFromInnerRows(innerTbl, oc, ex.Negated, true, outerUUIDCol); rErr != nil {
								if !errors.Is(rErr, ErrUnsupportedSQL) {
									return nil, nil, false, false, rErr
								}
							} else if reused != nil {
								workConjs[i] = reused
								continue
							}
						}
					}
				}
			}
			var (
				resolved Expr
				rErr     error
			)
			if isCorrExists {
				runWithDomain(func() {
					resolved, rErr = ec.resolveExistsSubqueryWithMode(ex, curScope, true, outerUUIDCol)
				})
			} else {
				resolved, rErr = ec.resolveExistsSubqueryWithMode(ex, curScope, true, outerUUIDCol)
			}
			if rErr != nil {
				if errors.Is(rErr, ErrUnsupportedSQL) {
					return nil, nil, false, false, nil
				}
				return nil, nil, false, false, rErr
			}
			workConjs[i] = resolved
			continue
		}
		if exprHasSubquery(conj) {
			resolved, rErr := ec.resolveWhereSubqueriesForNative(conj, curScope, outerUUIDCol)
			if rErr != nil {
				if errors.Is(rErr, ErrUnsupportedSQL) {
					return nil, nil, false, false, nil
				}
				return nil, nil, false, false, rErr
			}
			workConjs[i] = resolved
		}
	}

	resolvedWhere := combineAndConjuncts(workConjs)
	if exprHasCustomNode(resolvedWhere) || exprNeedsExtended(resolvedWhere) {
		return nil, resolvedWhere, false, true, nil
	}
	for _, item := range stmt.Select {
		if item.Star || exprNeedsExtended(item.Expr) {
			return nil, resolvedWhere, false, true, nil
		}
	}
	if exprNeedsExtended(stmt.Having) {
		return nil, resolvedWhere, false, true, nil
	}

	rewritten := *stmt
	rewritten.Where = resolvedWhere
	rewritten.With = nil
	rewritten.HasExtended = false
	tbl, err := ec.evalNativeSelect(col, &rewritten, meta.Options.RowSchema)
	if err != nil {
		if errors.Is(err, ErrUnsupportedSQL) {
			return nil, resolvedWhere, false, true, nil
		}
		return nil, nil, false, true, err
	}
	return tbl, nil, true, true, nil
}

// cb1b5BuildExistsExprFromInnerRows builds a native IN/NOT IN predicate or
// resolvedExistsExpr directly from an already-materialized innerCorrKeys table
// so Pass 4 never re-executes the inner subquery.
func (ec *extendedExecCtx) cb1b5BuildExistsExprFromInnerRows(
	innerTbl *memTable,
	outerCorrExprs []Expr,
	negated bool,
	allowNativeInRewrite bool,
	outerUUIDCol func(*IdentExpr) bool,
) (Expr, error) {
	k := len(outerCorrExprs)
	if innerTbl == nil || len(innerTbl.rows) == 0 {
		return &LiteralExpr{Val: query.BoolValue(negated)}, nil
	}
	if allowNativeInRewrite && k == 1 && isNativePushdownOuterExpr(outerCorrExprs[0]) && !isUUIDExpr(outerUUIDCol, outerCorrExprs[0]) {
		uniq, allScalar, uErr := ec.collectUniqueSingleKeyValues(innerTbl.rows)
		if uErr != nil {
			return nil, uErr
		}
		if allScalar {
			if len(uniq) == 0 {
				return &LiteralExpr{Val: query.BoolValue(negated)}, nil
			}
			var extraBytes int64
			for _, v := range uniq {
				if v.Kind == query.KindString {
					extraBytes += int64(len(v.Bytes))
				}
			}
			if err := ec.budget.addBytes(int64(len(uniq))*96 + extraBytes + 64); err != nil {
				return nil, err
			}
			litList := make([]Expr, len(uniq))
			for i, v := range uniq {
				litList[i] = &LiteralExpr{Val: v}
			}
			outerExpr := outerCorrExprs[0]
			if negated {
				return &BinaryExpr{
					Op:    query.OpOr,
					Left:  &UnaryExpr{Op: query.OpIsNull, Child: outerExpr},
					Right: &InExpr{Child: outerExpr, List: litList, Negated: true},
				}, nil
			}
			return &BinaryExpr{
				Op:    query.OpAnd,
				Left:  &UnaryExpr{Op: query.OpIsNotNull, Child: outerExpr},
				Right: &InExpr{Child: outerExpr, List: litList, Negated: false},
			}, nil
		}
	}
	keySet := make(map[uint64][][]query.Value, len(innerTbl.rows))
	var uniqueCount int64
	for i, r := range innerTbl.rows {
		if i&4095 == 0 {
			if err := ec.ctx.Err(); err != nil {
				return nil, err
			}
		}
		if len(r) < k {
			continue
		}
		hasNull := false
		for j := 0; j < k; j++ {
			if r[j].IsNullOrMissing() {
				hasNull = true
				break
			}
		}
		if hasNull {
			continue
		}
		tup := r[:k:k]
		h := query.HashValueTuple(tup)
		dup := false
		for _, existing := range keySet[h] {
			if valueTuplesEqual(existing, tup) {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		keySet[h] = append(keySet[h], tup)
		uniqueCount++
	}
	if uniqueCount == 0 {
		return &LiteralExpr{Val: query.BoolValue(negated)}, nil
	}
	if err := ec.budget.addBytes(uniqueCount*56 + 64); err != nil {
		return nil, err
	}
	resExpr := Expr(&resolvedExistsExpr{
		OuterExprs: outerCorrExprs,
		KeySet:     keySet,
		Negated:    negated,
	})
	// For composite positive EXISTS (k >= 2, e.g. q092 (UserID, EventDate)),
	// also attach budgeted single-column native IN prefilters so the outer
	// columnar scan skips non-matching rows inside query/ before probing KeySet.
	// Because each prefilter is `(col IS NOT NULL AND col IN (...))` with zero
	// NULLs in the list, it is strictly 2-valued and logically implied by EXISTS.
	allOuterInfallible := true
	for _, oe := range outerCorrExprs {
		if !exprIsInfallibleNoSideEffects(oe) {
			allOuterInfallible = false
			break
		}
	}
	if allowNativeInRewrite && !negated && k >= 2 && allOuterInfallible {
		maxInVals, maxStrBytes := cb1b5OuterDomainInLimits(ec.budget)
		if maxInVals > 0 {
			for ci := 0; ci < k; ci++ {
				oe := outerCorrExprs[ci]
				if !isNativePushdownOuterExpr(oe) || isUUIDExpr(outerUUIDCol, oe) {
					continue
				}
				seenCol := make(map[uint64][]query.Value)
				var uniqCol []query.Value
				var strBytes int64
				var firstKind query.ValueKind
				colOK := true
				for _, bucket := range keySet {
					for _, tup := range bucket {
						v := tup[ci]
						if !isNativeInListScalarValue(v) {
							colOK = false
							break
						}
						if len(uniqCol) == 0 {
							firstKind = v.Kind
						} else if v.Kind != firstKind {
							colOK = false
							break
						}
						h := query.HashValue(v)
						dup := false
						for _, prev := range seenCol[h] {
							if cmp, ok := query.CompareValues(prev, v, query.NullSemanticsSQL); ok && cmp == 0 {
								dup = true
								break
							}
						}
						if dup {
							continue
						}
						if len(uniqCol) >= maxInVals {
							colOK = false
							break
						}
						if v.Kind == query.KindString {
							strBytes += int64(len(v.Bytes))
							if strBytes > maxStrBytes {
								colOK = false
								break
							}
						}
						seenCol[h] = append(seenCol[h], v)
						uniqCol = append(uniqCol, v)
					}
					if !colOK {
						break
					}
				}
				if colOK && len(uniqCol) > 0 && (firstKind == query.KindInt64 || firstKind == query.KindString) {
					cost := int64(len(uniqCol))*96 + strBytes + 64
					if bErr := ec.budget.addBytes(cost); bErr != nil {
						ec.budget.releaseBytes(cost)
						continue
					}
					litList := make([]Expr, len(uniqCol))
					for li, v := range uniqCol {
						litList[li] = &LiteralExpr{Val: v}
					}
					pre := &BinaryExpr{
						Op:    query.OpAnd,
						Left:  &UnaryExpr{Op: query.OpIsNotNull, Child: oe},
						Right: &InExpr{Child: oe, List: litList, Negated: false},
					}
					resExpr = &BinaryExpr{Op: query.OpAnd, Left: pre, Right: resExpr}
					cb1b10CompositeExistsPrefilters.Add(1)
				}
			}
		}
	}
	return resExpr, nil
}

// cb1b10BuildCompositeInnerPrefilters extracts budgeted single-column native
// `col IS NOT NULL AND col IN (...)` prefilters from composite inner rows so
// positive k >= 2 EXISTS queries (e.g. q092 (UserID, EventDate)) push compact
// colPredIntIn / colPredDictIn filters directly into the outer columnar scan.
func (ec *extendedExecCtx) cb1b10BuildCompositeInnerPrefilters(
	innerRows [][]query.Value,
	outerCorrExprs []Expr,
	outerUUIDCol func(*IdentExpr) bool,
) ([]Expr, int64) {
	if len(innerRows) == 0 {
		return nil, 0
	}
	k := len(outerCorrExprs)
	var out []Expr
	var totalCharged int64
	for ci := 0; ci < k; ci++ {
		oe := outerCorrExprs[ci]
		if !isNativePushdownOuterExpr(oe) || isUUIDExpr(outerUUIDCol, oe) {
			continue
		}
		maxInVals, maxStrBytes := cb1b5OuterDomainInLimits(ec.budget)
		if maxInVals <= 0 {
			break
		}
		seenCol := make(map[uint64][]query.Value)
		var uniqCol []query.Value
		var strBytes int64
		var firstKind query.ValueKind
		colOK := true
		for _, r := range innerRows {
			if len(r) < k {
				continue
			}
			hasNull := false
			for j := 0; j < k; j++ {
				if r[j].IsNullOrMissing() {
					hasNull = true
					break
				}
			}
			if hasNull {
				continue
			}
			v := r[ci]
			if !isNativeInListScalarValue(v) {
				colOK = false
				break
			}
			if len(uniqCol) == 0 {
				firstKind = v.Kind
			} else if v.Kind != firstKind {
				colOK = false
				break
			}
			h := query.HashValue(v)
			dup := false
			for _, prev := range seenCol[h] {
				if cmp, ok := query.CompareValues(prev, v, query.NullSemanticsSQL); ok && cmp == 0 {
					dup = true
					break
				}
			}
			if dup {
				continue
			}
			if len(uniqCol) >= maxInVals {
				colOK = false
				break
			}
			if v.Kind == query.KindString {
				strBytes += int64(len(v.Bytes))
				if strBytes > maxStrBytes {
					colOK = false
					break
				}
			}
			seenCol[h] = append(seenCol[h], v)
			uniqCol = append(uniqCol, v)
		}
		if colOK && len(uniqCol) > 0 && (firstKind == query.KindInt64 || firstKind == query.KindString) {
			cost := int64(len(uniqCol))*cb1b10OuterDomainEntryBytes + strBytes + 64
			if ec.budget != nil && ec.budget.limit > 0 {
				if bErr := ec.budget.addBytes(cost); bErr != nil {
					ec.budget.releaseBytes(cost)
					continue
				}
				totalCharged += cost
			}
			litList := make([]Expr, len(uniqCol))
			for li, v := range uniqCol {
				litList[li] = &LiteralExpr{Val: v}
			}
			out = append(out, &UnaryExpr{Op: query.OpIsNotNull, Child: oe})
			out = append(out, &InExpr{Child: oe, List: litList, Negated: false})
			cb1b10CompositeExistsPrefilters.Add(1)
		}
	}
	return out, totalCharged
}

// cb1b10NarrowOuterSelectItems builds a minimal column projection list for
// outerFilteredStmt during EXISTS spill so 105-column tables (e.g. hits) avoid
// SELECT * materialization overhead. Falls back to SELECT * if any star,
// synthetic _id/_doc column, or undeclared document field is required.
func cb1b10NarrowOuterSelectItems(ec *extendedExecCtx, stmt *SelectStmt, origAlias string, curScope *outerScope) []SelectItem {
	proj := ec.buildMemTableProjection(stmt, stmt.From.Name, origAlias)
	if proj.allCols || proj.needID || proj.needDoc {
		return []SelectItem{{Star: true}}
	}
	seen := make(map[string]bool, len(proj.strictCols)+len(proj.unqualCols))
	var cols []string
	for c := range proj.strictCols {
		if c == "" {
			continue
		}
		if !curScope.columns[c] {
			return []SelectItem{{Star: true}}
		}
		if !seen[c] {
			seen[c] = true
			cols = append(cols, c)
		}
	}
	for c := range proj.unqualCols {
		if c == "" {
			continue
		}
		if !curScope.columns[c] {
			if proj.selectAliases[c] {
				continue
			}
			return []SelectItem{{Star: true}}
		}
		if !seen[c] {
			seen[c] = true
			cols = append(cols, c)
		}
	}
	if len(cols) == 0 {
		return []SelectItem{{Star: true}}
	}
	// Deterministic order for stable schema/tests.
	for i := 1; i < len(cols); i++ {
		for j := i; j > 0 && cols[j] < cols[j-1]; j-- {
			cols[j], cols[j-1] = cols[j-1], cols[j]
		}
	}
	items := make([]SelectItem, len(cols))
	for i, c := range cols {
		items[i] = SelectItem{Expr: &IdentExpr{Parts: []string{c}, quotedParts: []bool{true}}, Alias: c}
	}
	return items
}

func cb1b10ExprListRefsBareIdent(list []Expr, name string) bool {
	for _, e := range list {
		if cb1b10ExprRefsBareIdent(e, name) {
			return true
		}
	}
	return false
}

func cb1b10ExprRefsBareIdent(e Expr, name string) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr:
		return len(n.Parts) == 1 && n.Parts[0] == name
	case *BinaryExpr:
		return cb1b10ExprRefsBareIdent(n.Left, name) || cb1b10ExprRefsBareIdent(n.Right, name)
	case *UnaryExpr:
		return cb1b10ExprRefsBareIdent(n.Child, name)
	case *BetweenExpr:
		return cb1b10ExprRefsBareIdent(n.Child, name) || cb1b10ExprRefsBareIdent(n.Low, name) || cb1b10ExprRefsBareIdent(n.High, name)
	case *InExpr:
		if cb1b10ExprRefsBareIdent(n.Child, name) {
			return true
		}
		for _, it := range n.List {
			if cb1b10ExprRefsBareIdent(it, name) {
				return true
			}
		}
		return false
	case *LikeExpr:
		return cb1b10ExprRefsBareIdent(n.Child, name) || cb1b10ExprRefsBareIdent(n.Pattern, name)
	case *CastExpr:
		return cb1b10ExprRefsBareIdent(n.Expr, name)
	case *CaseExpr:
		if cb1b10ExprRefsBareIdent(n.Operand, name) || cb1b10ExprRefsBareIdent(n.Else, name) {
			return true
		}
		for _, w := range n.Whens {
			if cb1b10ExprRefsBareIdent(w.Cond, name) || cb1b10ExprRefsBareIdent(w.Result, name) {
				return true
			}
		}
		return false
	case *FuncExpr:
		for _, a := range n.Args {
			if cb1b10ExprRefsBareIdent(a, name) {
				return true
			}
		}
		return false
	case *ArrayExpr:
		for _, el := range n.Elements {
			if cb1b10ExprRefsBareIdent(el, name) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return cb1b10ExprRefsBareIdent(n.Target, name) || cb1b10ExprRefsBareIdent(n.Index, name)
	case *JSONPathExpr:
		return cb1b10ExprRefsBareIdent(n.Target, name)
	default:
		return false
	}
}

// cb1b10SimpleScalarSubqueryKey builds an exact structural cache key for simple
// non-volatile single-table uncorrelated scalar subqueries so identical scalar
// subqueries repeated across SELECT / GROUP BY / HAVING / ORDER BY execute once.
func cb1b10SimpleScalarSubqueryKey(q *SelectStmt) (string, bool) {
	if q == nil || len(q.With) > 0 || q.setOp != nil || q.recursive != nil || q.Values != nil ||
		q.Join != nil || len(q.ExtraJoins) > 0 || q.Unnest != nil || q.Locking != nil ||
		q.From.Subquery != nil || q.From.TableFunc != nil || len(q.From.ColumnAliases) > 0 ||
		len(q.Select) != 1 || q.Select[0].Star || selectHasVolatileDecorrelate(q) {
		return "", false
	}
	if exprHasSubquery(q.Select[0].Expr) || exprHasInSubquery(q.Select[0].Expr) ||
		exprHasSubquery(q.Where) || exprHasInSubquery(q.Where) ||
		exprHasSubquery(q.Having) || exprHasInSubquery(q.Having) {
		return "", false
	}
	for _, g := range q.GroupBy {
		if exprHasSubquery(g) || exprHasInSubquery(g) {
			return "", false
		}
	}
	for _, ob := range q.OrderBy {
		if exprHasSubquery(ob.Expr) || exprHasInSubquery(ob.Expr) {
			return "", false
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "sq:d=%v:from=%q:%q:%q:%q:sel=%s:alias=%q:w=%s:h=%s:lim=%s:off=%s:gb=[",
		q.Distinct, q.From.Name, q.From.Alias, q.From.quotedSchema, q.From.quotedRelation,
		exprCanonicalKey(q.Select[0].Expr), q.Select[0].Alias,
		exprCanonicalKey(q.Where),
		exprCanonicalKey(q.Having),
		exprCanonicalKey(q.Limit),
		exprCanonicalKey(q.Offset))
	for i, g := range q.GroupBy {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(exprCanonicalKey(g))
	}
	b.WriteString("]:ob=[")
	for i, ob := range q.OrderBy {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%s:%v:%v:%v", exprCanonicalKey(ob.Expr), ob.Desc, ob.HasNullsOrder, ob.NullsLast)
	}
	b.WriteByte(']')
	return b.String(), true
}

func (ec *extendedExecCtx) resolveScalarSubqueriesForNativeCached(e Expr, cache map[string]Expr) (Expr, error) {
	if e == nil {
		return nil, nil
	}
	switch n := e.(type) {
	case *SubqueryExpr:
		if key, ok := cb1b10SimpleScalarSubqueryKey(n.Query); ok {
			if cached, hit := cache[key]; hit {
				return cached, nil
			}
			res, err := ec.resolveScalarSubqueryForNative(n)
			if err != nil {
				return nil, err
			}
			cache[key] = res
			return res, nil
		}
		return ec.resolveScalarSubqueryForNative(n)
	case *BinaryExpr:
		l, err := ec.resolveScalarSubqueriesForNativeCached(n.Left, cache)
		if err != nil {
			return nil, err
		}
		r, err := ec.resolveScalarSubqueriesForNativeCached(n.Right, cache)
		if err != nil {
			return nil, err
		}
		if l == n.Left && r == n.Right {
			return n, nil
		}
		return &BinaryExpr{Op: n.Op, Left: l, Right: r}, nil
	case *UnaryExpr:
		ch, err := ec.resolveScalarSubqueriesForNativeCached(n.Child, cache)
		if err != nil {
			return nil, err
		}
		if ch == n.Child {
			return n, nil
		}
		return &UnaryExpr{Op: n.Op, Child: ch}, nil
	case *CaseExpr:
		op, err := ec.resolveScalarSubqueriesForNativeCached(n.Operand, cache)
		if err != nil {
			return nil, err
		}
		el, err := ec.resolveScalarSubqueriesForNativeCached(n.Else, cache)
		if err != nil {
			return nil, err
		}
		whens := make([]CaseWhen, len(n.Whens))
		changed := op != n.Operand || el != n.Else
		for i, w := range n.Whens {
			c, err := ec.resolveScalarSubqueriesForNativeCached(w.Cond, cache)
			if err != nil {
				return nil, err
			}
			r, err := ec.resolveScalarSubqueriesForNativeCached(w.Result, cache)
			if err != nil {
				return nil, err
			}
			if c != w.Cond || r != w.Result {
				changed = true
			}
			whens[i] = CaseWhen{Cond: c, Result: r}
		}
		if !changed {
			return n, nil
		}
		return &CaseExpr{Operand: op, Whens: whens, Else: el}, nil
	case *BetweenExpr:
		ch, err := ec.resolveScalarSubqueriesForNativeCached(n.Child, cache)
		if err != nil {
			return nil, err
		}
		lo, err := ec.resolveScalarSubqueriesForNativeCached(n.Low, cache)
		if err != nil {
			return nil, err
		}
		hi, err := ec.resolveScalarSubqueriesForNativeCached(n.High, cache)
		if err != nil {
			return nil, err
		}
		if ch == n.Child && lo == n.Low && hi == n.High {
			return n, nil
		}
		return &BetweenExpr{Child: ch, Low: lo, High: hi, Negated: n.Negated}, nil
	case *InExpr:
		ch, err := ec.resolveScalarSubqueriesForNativeCached(n.Child, cache)
		if err != nil {
			return nil, err
		}
		changed := ch != n.Child
		list := make([]Expr, len(n.List))
		for i, item := range n.List {
			ri, err := ec.resolveScalarSubqueriesForNativeCached(item, cache)
			if err != nil {
				return nil, err
			}
			if ri != item {
				changed = true
			}
			list[i] = ri
		}
		if !changed {
			return n, nil
		}
		return &InExpr{Child: ch, List: list, Negated: n.Negated}, nil
	case *LikeExpr:
		ch, err := ec.resolveScalarSubqueriesForNativeCached(n.Child, cache)
		if err != nil {
			return nil, err
		}
		pat, err := ec.resolveScalarSubqueriesForNativeCached(n.Pattern, cache)
		if err != nil {
			return nil, err
		}
		if ch == n.Child && pat == n.Pattern {
			return n, nil
		}
		return &LikeExpr{Child: ch, Pattern: pat, CaseInsensitive: n.CaseInsensitive, Negated: n.Negated}, nil
	case *FuncExpr:
		changed := false
		args := make([]Expr, len(n.Args))
		for i, a := range n.Args {
			ra, err := ec.resolveScalarSubqueriesForNativeCached(a, cache)
			if err != nil {
				return nil, err
			}
			if n.Name == "ARRAY_TO_STRING" {
				ra = retainArrayToStringSubqueryType(a, ra)
			}
			if ra != a {
				changed = true
			}
			args[i] = ra
		}
		if !changed {
			return n, nil
		}
		cp := *n
		cp.Args = args
		return &cp, nil
	case *CastExpr:
		ch, err := ec.resolveScalarSubqueriesForNativeCached(n.Expr, cache)
		if err != nil {
			return nil, err
		}
		if ch == n.Expr {
			return n, nil
		}
		return &CastExpr{Expr: ch, TargetType: n.TargetType}, nil
	case *ArrayExpr:
		changed := false
		elems := make([]Expr, len(n.Elements))
		for i, el := range n.Elements {
			re, err := ec.resolveScalarSubqueriesForNativeCached(el, cache)
			if err != nil {
				return nil, err
			}
			if re != el {
				changed = true
			}
			elems[i] = re
		}
		if !changed {
			return n, nil
		}
		return &ArrayExpr{Elements: elems}, nil
	case *SubscriptExpr:
		t, err := ec.resolveScalarSubqueriesForNativeCached(n.Target, cache)
		if err != nil {
			return nil, err
		}
		idx, err := ec.resolveScalarSubqueriesForNativeCached(n.Index, cache)
		if err != nil {
			return nil, err
		}
		if t == n.Target && idx == n.Index {
			return n, nil
		}
		return &SubscriptExpr{Target: t, Index: idx}, nil
	case *JSONPathExpr:
		t, err := ec.resolveScalarSubqueriesForNativeCached(n.Target, cache)
		if err != nil {
			return nil, err
		}
		if t == n.Target {
			return n, nil
		}
		return &JSONPathExpr{Target: t, Path: n.Path, AsText: n.AsText}, nil
	default:
		return e, nil
	}
}
