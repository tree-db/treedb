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
				// Defensive fail-closed fallback if any declarative predicate
				// cannot be lowered with identical document semantics: discard
				// any partially lowered policy filter and evaluate the full
				// canonical document RLS check on every row.
				boundPlan.Filter = cp.plan.Filter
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
	if cp.plan.Filter == nil &&
		readCheck == nil &&
		!rlsRes.RowCheckRequired &&
		rlsRes.Policy.ReadFilter == nil &&
		len(rlsRes.Predicates) == 1 &&
		!rlsRes.Predicates[0].IsInt64 &&
		rlsRes.Predicates[0].Op == collections.RLSPredicateEq {
		boundCP.rlsOnlyFilter = true
		boundCP.rlsOnlyTenantField = rlsRes.Predicates[0].Field
		boundCP.rlsOnlyTenantVal = rlsRes.Predicates[0].StrVal
	}
	return boundCP.executeUnchecked(ctx)
}

func rlsPredicateToQueryExpr(rp collections.RLSPredicate) *Expr {
	if rp.Field == "" || isMetadataField(rp.Field) {
		// Document RLS always reads policy fields from the stored document
		// body, whereas query metadata fields (e.g., _id, _score, _doc) can
		// resolve to storage keys or synthetic metadata. Fall back to the
		// canonical document RLS check when a policy targets one.
		return nil
	}
	if rp.IsInt64 {
		// Ordinary query CompareValues coerces int64/float64 numerically,
		// whereas document RLS requires strict integer field types. Fall back
		// to the canonical document RLS check for integer policy predicates.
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
