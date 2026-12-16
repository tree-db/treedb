package sql

import (
	"fmt"
	"math"
	"strings"

	"treedb.dev/collections"
	"treedb.dev/query"
)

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
			out.Elements[i] = expr
			typ := arrayToStringElementType(expr, lookup)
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
	coerceUntypedArrayElements(out, common)
	return out, strings.TrimSuffix(common, "[]"), nil
}

func coerceUntypedArrayElements(array *ArrayExpr, target string) {
	for i, expr := range array.Elements {
		switch x := expr.(type) {
		case *ArrayExpr:
			if !x.explicit {
				coerceUntypedArrayElements(x, target)
			}
		case *LiteralExpr:
			if x.Val.Kind == query.KindString && target != "TEXT" {
				array.Elements[i] = &CastExpr{Expr: x, TargetType: target}
			}
		case *ParamExpr:
			if target != "TEXT" {
				array.Elements[i] = &CastExpr{Expr: x, TargetType: target}
			}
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
	}
	return ""
}
