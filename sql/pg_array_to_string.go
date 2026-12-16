package sql

import (
	"fmt"
	"math"
	"strings"

	"treedb.dev/collections"
	"treedb.dev/query"
)

// arrayToStringCastExpr preserves the scoped cast semantics through expression
// lowering, including when a grouped key needs custom expressions lifted.
type arrayToStringCastExpr struct{ CastExpr }

func prepareArrayToStringOperand(e Expr, lookup sqlColTypeLookup) (Expr, error) {
	switch x := e.(type) {
	case *ArrayExpr:
		resolved, _, err := resolveArrayToStringConstructor(x, lookup)
		return resolved, err
	case *CastExpr:
		if target, err := normalizeCastTargetType(x.TargetType); err == nil && strings.HasSuffix(target, "[]") {
			input, err := resolveNestedArrayConstructors(x.Expr, lookup)
			if err != nil {
				return nil, err
			}
			return &arrayToStringCastExpr{CastExpr{Expr: input, TargetType: target}}, nil
		}
	case *FuncExpr:
		if x.Name == "COALESCE" {
			var out *FuncExpr
			for i, arg := range x.Args {
				prepared, err := prepareArrayToStringOperand(arg, lookup)
				if err != nil {
					return nil, err
				}
				if prepared != arg {
					if out == nil {
						cp := *x
						cp.Args = append([]Expr(nil), x.Args...)
						out = &cp
					}
					out.Args[i] = prepared
				}
			}
			if out != nil {
				return out, nil
			}
		}
	}
	return e, nil
}

func resolveNestedArrayConstructors(e Expr, lookup sqlColTypeLookup) (Expr, error) {
	array, ok := e.(*ArrayExpr)
	if !ok {
		return e, nil
	}
	for _, elem := range array.Elements {
		if nested, ok := elem.(*ArrayExpr); ok && nested.explicit {
			resolved, _, err := resolveArrayToStringConstructor(array, lookup)
			return resolved, err
		}
	}
	return e, nil
}

// resolveArrayToStringConstructor coerces untyped strings and parameters
// using the typed elements of an uncast SQL array constructor.
// Explicit casts already supply their target. A nested ARRAY starts a new
// constructor, while a bare bracket list shares the enclosing type.
func resolveArrayToStringConstructor(array *ArrayExpr, lookup sqlColTypeLookup) (*ArrayExpr, string, error) {
	if len(array.Elements) == 0 {
		return nil, "", &SQLStateError{Code: "42P18", Message: "cannot determine type of empty array"}
	}
	var common string
	var rewrite func(*ArrayExpr) (*ArrayExpr, error)
	rewrite = func(src *ArrayExpr) (*ArrayExpr, error) {
		out := *src
		out.Elements = make([]Expr, len(src.Elements))
		for i, expr := range src.Elements {
			prepared, typ := prepareArrayToStringElement(expr, lookup)
			out.Elements[i] = prepared
			if nested, ok := expr.(*ArrayExpr); ok {
				if !nested.explicit {
					var err error
					out.Elements[i], err = rewrite(nested)
					if err != nil {
						return nil, err
					}
					continue
				}
				resolved, scalar, err := resolveArrayToStringConstructor(nested, lookup)
				if err != nil {
					return nil, err
				}
				out.Elements[i] = resolved
				typ = scalar + "[]"
			}
			var err error
			common, err = commonArrayToStringType(common, typ)
			if err != nil {
				return nil, err
			}
		}
		return &out, nil
	}
	out, err := rewrite(array)
	if err != nil {
		return nil, "", err
	}
	if common == "" {
		common = "TEXT"
	}
	coerceArrayToStringElements(out, common, lookup)
	return out, strings.TrimSuffix(common, "[]"), nil
}

func coerceArrayToStringElements(array *ArrayExpr, target string, lookup sqlColTypeLookup) {
	for i, expr := range array.Elements {
		if nested, ok := expr.(*ArrayExpr); ok {
			childTarget := target
			if nested.explicit {
				childTarget = strings.TrimSuffix(target, "[]")
			}
			coerceArrayToStringElements(nested, childTarget, lookup)
			continue
		}
		typ := arrayToStringElementType(expr, lookup)
		untyped := false
		switch x := expr.(type) {
		case *LiteralExpr:
			untyped = x.Val.Kind == query.KindString
		case *ParamExpr:
			untyped = true
		}
		if (untyped && target != "TEXT") || (target == "FLOAT64" && arrayNumericRank(typ) != 0 && typ != target) {
			array.Elements[i] = &CastExpr{Expr: expr, TargetType: target}
		}
	}
}

func commonArrayToStringType(a, b string) (string, error) {
	switch {
	case a == "" || a == b:
		return b, nil
	case b == "":
		return a, nil
	}
	aElem, aArray := strings.CutSuffix(a, "[]")
	bElem, bArray := strings.CutSuffix(b, "[]")
	if aArray == bArray {
		if aRank, bRank := arrayNumericRank(aElem), arrayNumericRank(bElem); aRank != 0 && bRank != 0 {
			if aRank >= bRank {
				return a, nil
			}
			return b, nil
		}
	}
	code := "42804"
	if aArray && bArray {
		code = "42846"
	}
	return "", &SQLStateError{Code: code, Message: fmt.Sprintf("array element types %s and %s cannot be matched", a, b)}
}

func arrayNumericRank(typ string) int {
	switch typ {
	case "INT2":
		return 1
	case "INT4":
		return 2
	case "INT64":
		return 3
	case "FLOAT64":
		return 4
	default:
		return 0
	}
}

func prepareArrayToStringElement(expr Expr, lookup sqlColTypeLookup) (Expr, string) {
	switch x := expr.(type) {
	case *BinaryExpr:
		if isComparisonBinaryOp(x.Op) {
			return expr, "BOOL"
		}
		switch x.Op {
		case query.OpAnd, query.OpOr,
			query.OpRegexMatch, query.OpRegexIMatch, query.OpRegexNotMatch, query.OpRegexNotIMatch,
			query.OpTextSearchMatch, query.OpJSONBContains, query.OpJSONBContainedBy,
			query.OpJSONBExists, query.OpJSONBExistsAny, query.OpJSONBExistsAll:
			return expr, "BOOL"
		case query.OpAdd, query.OpSub, query.OpMul, query.OpMod:
			left, leftType := prepareArrayToStringElement(x.Left, lookup)
			right, rightType := prepareArrayToStringElement(x.Right, lookup)
			leftRank, rightRank := arrayNumericRank(leftType), arrayNumericRank(rightType)
			if leftRank < 1 || leftRank > 3 || rightRank < 1 || rightRank > 3 {
				return expr, ""
			}
			resultType := leftType
			if rightRank > leftRank {
				resultType = rightType
			}
			// Check the operator's width before array elements are unified.
			// TreeDB's ordinary integer arithmetic uses 64-bit values.
			result := *x
			result.Left, result.Right = left, right
			return &CastExpr{Expr: &result, TargetType: resultType}, resultType
		}
	case *UnaryExpr:
		switch x.Op {
		case query.OpNot, query.OpIsNull, query.OpIsNotNull, query.OpExists:
			return expr, "BOOL"
		case query.OpNeg:
			child, typ := prepareArrayToStringElement(x.Child, lookup)
			if rank := arrayNumericRank(typ); rank >= 1 && rank <= 3 {
				result := *x
				result.Child = child
				return &CastExpr{Expr: &result, TargetType: typ}, typ
			}
		}
	}
	return expr, arrayToStringElementType(expr, lookup)
}

func arrayToStringElementType(expr Expr, lookup sqlColTypeLookup) string {
	switch x := expr.(type) {
	case *LiteralExpr:
		switch x.Val.Kind {
		case query.KindInt64:
			if x.Val.I64 >= math.MinInt32 && x.Val.I64 <= math.MaxInt32 {
				return "INT4"
			}
			return "INT64"
		case query.KindUint64, query.KindFloat64:
			return "FLOAT64"
		case query.KindBool:
			return "BOOL"
		case query.KindBytes:
			return "BYTEA"
		}
	case *CastExpr:
		typ, _ := normalizeCastTargetType(x.TargetType)
		if isTextOrVarcharNormTarget(typ) {
			return "TEXT"
		}
		return typ
	case *IdentExpr:
		typ, isArray, ok := lookup(x)
		if ok && !isArray {
			switch typ {
			case collections.RowColInt64, collections.RowColUint64:
				return "INT64"
			case collections.RowColFloat64:
				return "FLOAT64"
			case collections.RowColBool:
				return "BOOL"
			case collections.RowColString:
				return "TEXT"
			case collections.RowColBytes:
				return "BYTEA"
			}
		}
	case *UnaryExpr:
		return arrayToStringElementType(x.Child, lookup)
	case *InExpr, *BetweenExpr, *LikeExpr, *ExistsExpr, *InSubqueryExpr, *resolvedInSubqueryExpr, *resolvedExistsExpr:
		return "BOOL"
	}
	return ""
}
