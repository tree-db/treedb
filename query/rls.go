package query

import (
	"context"

	"treedb.dev/collections"
)

// executeWithRLS enforces fail-closed Row-Level Security on an RLS-enabled
// collection by resolving the caller's Principal from ctx and compiling an
// ephemeral tenant-bound plan without mutating cp. Concurrent callers on the
// same *CompiledPlan with different Principals never share or leak tenant
// predicates or results.
func (cp *CompiledPlan) executeWithRLS(ctx context.Context) (*QueryResult, error) {
	rlsRes, err := cp.col.ResolveRLSRead(ctx)
	if err != nil {
		return nil, err
	}
	if rlsRes.Bypass {
		return cp.executeUnchecked(ctx)
	}

	boundPlan := cp.plan
	var readCheck func(doc []byte) (bool, error)
	if rlsRes.RowCheckRequired {
		readCheck = func(doc []byte) (bool, error) {
			return rlsRes.Policy.ReadPredicate(ctx, rlsRes.Principal, doc)
		}
	} else {
		for _, rp := range rlsRes.Predicates {
			rlsExpr := rlsPredicateToQueryExpr(rp)
			if rlsExpr == nil {
				// Defensive fail-closed fallback if a declarative op cannot be
				// represented in the query AST.
				readCheck = func(doc []byte) (bool, error) {
					return cp.col.CheckRLSRead(ctx, rlsRes.Principal, rlsRes.Policy, doc)
				}
				break
			}
			if boundPlan.Filter == nil {
				boundPlan.Filter = rlsExpr
			} else {
				boundPlan.Filter = And(boundPlan.Filter, rlsExpr)
			}
		}
	}

	boundCP, err := compileInternal(cp.col, cp.resolver, boundPlan, cp.opts, readCheck)
	if err != nil {
		return nil, err
	}
	return boundCP.executeUnchecked(ctx)
}

func rlsPredicateToQueryExpr(rp collections.RLSPredicate) *Expr {
	if rp.Field == "" {
		return nil
	}
	if rp.IsInt64 {
		switch rp.Op {
		case collections.RLSPredicateEq:
			return Eq(Field(rp.Field), Lit(Int64Value(rp.IntVal)))
		case collections.RLSPredicateIn:
			if len(rp.IntVals) == 0 {
				return nil
			}
			if len(rp.IntVals) == 1 {
				return Eq(Field(rp.Field), Lit(Int64Value(rp.IntVals[0])))
			}
			vals := make([]Value, len(rp.IntVals))
			for i, v := range rp.IntVals {
				vals[i] = Int64Value(v)
			}
			return &Expr{Kind: ExprInList, Child: Field(rp.Field), List: vals}
		}
		return nil
	}
	switch rp.Op {
	case collections.RLSPredicateEq:
		return Eq(Field(rp.Field), Lit(StringValue(rp.StrVal)))
	case collections.RLSPredicateIn:
		if len(rp.StrVals) == 0 {
			return nil
		}
		if len(rp.StrVals) == 1 {
			return Eq(Field(rp.Field), Lit(StringValue(rp.StrVals[0])))
		}
		vals := make([]Value, len(rp.StrVals))
		for i, v := range rp.StrVals {
			vals[i] = StringValue(v)
		}
		return &Expr{Kind: ExprInList, Child: Field(rp.Field), List: vals}
	}
	return nil
}

func (cp *CompiledPlan) checkRLSRow(doc []byte, docFmt collections.DocumentFormat, mat *collections.StoredDocumentJSONMaterializer) (bool, error) {
	if cp.rlsReadCheck == nil {
		return true, nil
	}
	if docFmt == collections.DocumentFormatTemplateV1 && mat != nil && len(doc) > 0 {
		materialized, err := mat.StoredDocumentJSON(doc)
		if err != nil {
			return false, err
		}
		doc = materialized
	}
	return cp.rlsReadCheck(doc)
}
