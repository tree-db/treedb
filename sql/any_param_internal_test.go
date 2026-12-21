package sql

import (
	"context"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestLowerQuantifiedArrayParamExpr_PreservesNativeArray(t *testing.T) {
	lhs := &IdentExpr{Parts: []string{"id"}}
	arrArg := &ParamExpr{Index: 0}
	nativeArr := query.Lit(query.ArrayValue([]query.Value{query.Float64Value(1.4)}))
	lookup := func(id *IdentExpr) (collections.RowColumnType, bool, bool) {
		if len(id.Parts) == 1 && id.Parts[0] == "id" {
			return collections.RowColInt64, false, true
		}
		return collections.RowColString, false, false
	}

	got, err := lowerQuantifiedArrayParamExpr(context.Background(), lhs, arrArg, nativeArr, lookup, nil)
	if err != nil {
		t.Fatalf("lowerQuantifiedArrayParamExpr: %v", err)
	}
	if got != nativeArr {
		t.Fatalf("expected native KindArray literal to be returned unchanged (no INT8[] rounding)")
	}
	if got.Lit.Elems[0].Kind != query.KindFloat64 || got.Lit.Elems[0].F64 != 1.4 {
		t.Fatalf("element mutated = %+v, want float64(1.4)", got.Lit.Elems[0])
	}
}

func TestLowerQuantifiedArrayParamExpr_PreservesRuntimeParamRefArray(t *testing.T) {
	lhs := &IdentExpr{Parts: []string{"id"}}
	arrArg := &ParamExpr{Index: 0}
	paramRef := query.Param(0)
	lookup := func(id *IdentExpr) (collections.RowColumnType, bool, bool) {
		if len(id.Parts) == 1 && id.Parts[0] == "id" {
			return collections.RowColInt64, false, true
		}
		return collections.RowColString, false, false
	}

	got, err := lowerQuantifiedArrayParamExpr(context.Background(), lhs, arrArg, paramRef, lookup, nil)
	if err != nil {
		t.Fatalf("lowerQuantifiedArrayParamExpr(paramRef): %v", err)
	}
	if got.Kind != query.ExprFunc || got.FuncName != "QUANT_ARR_PARAM" {
		t.Fatalf("expected QUANT_ARR_PARAM wrapper for ExprParamRef, got %+v", got)
	}
	// Verify lazy callback does not overflow/cast native KindArray containing 1e100.
	nativeWithHuge := query.ArrayValue([]query.Value{query.Float64Value(1), query.Float64Value(1e100)})
	val, err := got.CustomFunc([]query.Value{nativeWithHuge})
	if err != nil {
		t.Fatalf("QUANT_ARR_PARAM native array with 1e100 returned unexpected error: %v", err)
	}
	if val.Kind != query.KindArray || len(val.Elems) != 2 || val.Elems[1].F64 != 1e100 {
		t.Fatalf("QUANT_ARR_PARAM mutated native array: %+v", val)
	}
	cmpExpr, err := lowerQuantifiedArrayCompare(query.OpEq, "ANY", query.Lit(query.Int64Value(1)), got)
	if err != nil {
		t.Fatalf("lowerQuantifiedArrayCompare: %v", err)
	}
	matched, err := cmpExpr.CustomFunc([]query.Value{query.Int64Value(1), val})
	if err != nil {
		t.Fatalf("QUANT_ANY eval: %v", err)
	}
	if matched.Kind != query.KindBool || !matched.Bool {
		t.Fatalf("1 = ANY([1, 1e100]) = %+v, want true", matched)
	}
}
