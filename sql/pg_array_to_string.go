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

type arrayToStringColumnLookup func(*IdentExpr) (typ string, isArray bool)

// A scalar subquery materializes an empty result or NULL as a NULL literal.
// Preserve a directly declared type for overload resolution, without
// evaluating the projection again or changing general result metadata.
func retainArrayToStringSubqueryType(original, materialized Expr) Expr {
	sub, ok := original.(*SubqueryExpr)
	if !ok || sub.Query.setOp != nil || sub.Query.recursive != nil || len(sub.Query.Select) != 1 {
		return materialized
	}
	null, ok := materialized.(*LiteralExpr)
	if !ok || null.AsPGArray || !null.Val.IsNullOrMissing() {
		return materialized
	}
	if cast, ok := sub.Query.Select[0].Expr.(*CastExpr); ok {
		return &CastExpr{Expr: null, TargetType: cast.TargetType}
	}
	return materialized
}

func prepareArrayToStringOperand(e Expr, lookup arrayToStringColumnLookup) (Expr, error) {
	switch x := e.(type) {
	case *ArrayExpr:
		resolved, _, err := resolveArrayToStringConstructor(x, "", lookup)
		return resolved, err
	case *CastExpr:
		target, err := normalizeCastTargetType(x.TargetType)
		if err != nil {
			break
		}
		if elem, _, ok := strings.Cut(target, "[]"); ok {
			input := x.Expr
			if array, ok := input.(*ArrayExpr); ok {
				input, _, err = resolveArrayToStringConstructor(array, elem, lookup)
				if err != nil {
					return nil, err
				}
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

// With no explicit target, each nested constructor resolves its own type
// before the enclosing constructor compares its elements. An explicit array
// cast supplies the scalar target at every depth, after each leaf expression
// has resolved with its own operand types.
func resolveArrayToStringConstructor(array *ArrayExpr, target string, lookup arrayToStringColumnLookup) (*ArrayExpr, string, error) {
	if len(array.Elements) == 0 && target == "" {
		return nil, "", &SQLStateError{Code: "42P18", Message: "cannot determine type of empty array"}
	}
	out := *array
	out.Elements = make([]Expr, len(array.Elements))
	var common string
	for i, expr := range array.Elements {
		var prepared Expr
		var typ string
		var err error
		if nested, ok := expr.(*ArrayExpr); ok {
			prepared, typ, err = resolveArrayToStringConstructor(nested, target, lookup)
			typ += "[]"
		} else {
			prepared, typ, err = prepareArrayToStringElement(expr, lookup)
			if err == nil && target != "" {
				if unsupportedArrayBooleanCast(typ, target) {
					return nil, "", &SQLStateError{Code: "42846", Message: fmt.Sprintf("cannot cast array element type %s to %s", typ, target)}
				}
				prepared = coerceArrayToStringElement(prepared, typ, target)
			}
		}
		if err != nil {
			return nil, "", err
		}
		out.Elements[i] = prepared
		if target == "" {
			common, err = commonArrayToStringType(common, typ)
			if err != nil {
				return nil, "", err
			}
		}
	}
	if target != "" {
		return &out, target, nil
	}
	if common == "" {
		common = "TEXT"
	}
	scalar := strings.TrimSuffix(common, "[]")
	coerceArrayToStringElements(&out, scalar, lookup)
	return &out, scalar, nil
}

func coerceArrayToStringElements(array *ArrayExpr, target string, lookup arrayToStringColumnLookup) {
	for i, expr := range array.Elements {
		if nested, ok := expr.(*ArrayExpr); ok {
			coerceArrayToStringElements(nested, target, lookup)
			continue
		}
		array.Elements[i] = coerceArrayToStringElement(expr, arrayToStringElementType(expr, lookup), target)
	}
}

func coerceArrayToStringElement(expr Expr, typ, target string) Expr {
	untyped := false
	switch x := expr.(type) {
	case *LiteralExpr:
		untyped = x.Val.Kind == query.KindString
	case *ParamExpr:
		untyped = true
	}
	if (untyped && target != "TEXT") || (target == "FLOAT64" && arrayNumericRank(typ) != 0 && typ != target) {
		return &CastExpr{Expr: expr, TargetType: target}
	}
	return expr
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

// PostgreSQL has an explicit cast between boolean and integer, but no
// corresponding cast between boolean and the other numeric widths.
func unsupportedArrayBooleanCast(source, target string) bool {
	if source == "BOOL" {
		source, target = target, source
	}
	return target == "BOOL" && (source == "INT2" || source == "INT64" ||
		source == "FLOAT4" || source == "FLOAT64" || source == "NUMERIC" || strings.HasPrefix(source, "NUMERIC("))
}

func prepareArrayToStringElement(expr Expr, lookup arrayToStringColumnLookup) (Expr, string, error) {
	switch x := expr.(type) {
	case *BinaryExpr:
		if isComparisonBinaryOp(x.Op) || x.Op == query.OpAnd || x.Op == query.OpOr {
			left, _, err := prepareArrayToStringElement(x.Left, lookup)
			if err != nil {
				return nil, "", err
			}
			right, _, err := prepareArrayToStringElement(x.Right, lookup)
			if err != nil {
				return nil, "", err
			}
			if left == x.Left && right == x.Right {
				return expr, "BOOL", nil
			}
			result := *x
			result.Left, result.Right = left, right
			return &result, "BOOL", nil
		}
		switch x.Op {
		case query.OpRegexMatch, query.OpRegexIMatch, query.OpRegexNotMatch, query.OpRegexNotIMatch,
			query.OpTextSearchMatch, query.OpJSONBContains, query.OpJSONBContainedBy,
			query.OpJSONBExists, query.OpJSONBExistsAny, query.OpJSONBExistsAll:
			return expr, "BOOL", nil
		case query.OpAdd, query.OpSub, query.OpMul, query.OpMod:
			left, leftType, err := prepareArrayToStringElement(x.Left, lookup)
			if err != nil {
				return nil, "", err
			}
			right, rightType, err := prepareArrayToStringElement(x.Right, lookup)
			if err != nil {
				return nil, "", err
			}
			leftRank, rightRank := arrayNumericRank(leftType), arrayNumericRank(rightType)
			if leftRank < 1 || leftRank > 3 || rightRank < 1 || rightRank > 3 {
				return expr, "", nil
			}
			resultType := leftType
			if rightRank > leftRank {
				resultType = rightType
			}
			// Check the operator's width before array elements are unified.
			// TreeDB's ordinary integer arithmetic uses 64-bit values.
			result := *x
			result.Left, result.Right = left, right
			return &CastExpr{Expr: &result, TargetType: resultType}, resultType, nil
		}
	case *UnaryExpr:
		switch x.Op {
		case query.OpNot, query.OpIsNull, query.OpIsNotNull:
			child, _, err := prepareArrayToStringElement(x.Child, lookup)
			if err != nil || child == x.Child {
				return expr, "BOOL", err
			}
			result := *x
			result.Child = child
			return &result, "BOOL", nil
		case query.OpExists:
			return expr, "BOOL", nil
		case query.OpNeg:
			child, typ, err := prepareArrayToStringElement(x.Child, lookup)
			if err != nil {
				return nil, "", err
			}
			if rank := arrayNumericRank(typ); rank >= 1 && rank <= 3 {
				result := *x
				result.Child = child
				return &CastExpr{Expr: &result, TargetType: typ}, typ, nil
			}
		}
	case *CastExpr:
		typ := arrayToStringElementType(expr, lookup)
		if typ == "" || strings.HasSuffix(typ, "[]") {
			return expr, typ, nil
		}
		input, _, err := prepareArrayToStringElement(x.Expr, lookup)
		if err != nil || input == x.Expr {
			return expr, typ, err
		}
		cast := *x
		cast.Expr = input
		return &cast, typ, nil
	case *FuncExpr:
		if x.Name == "COALESCE" && len(x.Args) != 0 {
			return prepareArrayToStringCoalesce(x, lookup)
		}
	}
	return expr, arrayToStringElementType(expr, lookup), nil
}

func prepareArrayToStringCoalesce(fn *FuncExpr, lookup arrayToStringColumnLookup) (Expr, string, error) {
	result := *fn
	result.Args = make([]Expr, len(fn.Args))
	var common string
	for i, arg := range fn.Args {
		prepared, typ, err := prepareArrayToStringElement(arg, lookup)
		if err != nil {
			return nil, "", err
		}
		if typ == "" {
			switch x := arg.(type) {
			case *ParamExpr:
			case *LiteralExpr:
				if x.Val.Kind != query.KindString && !x.Val.IsNullOrMissing() {
					return fn, "", nil
				}
			default:
				return fn, "", nil
			}
		} else if strings.HasSuffix(typ, "[]") {
			return fn, "", nil
		}
		common, err = commonArrayToStringType(common, typ)
		if err != nil {
			return nil, "", err
		}
		result.Args[i] = prepared
	}
	if common == "" {
		common = "TEXT"
	}
	for i, arg := range result.Args {
		result.Args[i] = coerceArrayToStringElement(arg, arrayToStringElementType(arg, lookup), common)
	}
	return &CastExpr{Expr: &result, TargetType: common}, common, nil
}

func arrayToStringElementType(expr Expr, lookup arrayToStringColumnLookup) string {
	switch x := expr.(type) {
	case *LiteralExpr:
		switch x.Val.Kind {
		case query.KindInt64:
			if x.Val.I64 >= math.MinInt32 && x.Val.I64 <= math.MaxInt32 {
				return "INT4"
			}
			return "INT64"
		case query.KindUint64:
			return "FLOAT64"
		}
	case *CastExpr:
		if t, ok := ResolveCastTarget(x.TargetType); ok {
			if t.Kind == SQLTypeFloat4 {
				return "FLOAT4"
			}
			if t.Kind == SQLTypeNumeric {
				if norm, err := normalizeCastTargetType(x.TargetType); err == nil {
					return norm
				}
				return "NUMERIC"
			}
			return sqlTypeToArrayToStringElem(t)
		}
		typ, _ := normalizeCastTargetType(x.TargetType)
		if isTextOrVarcharNormTarget(typ) {
			return "TEXT"
		}
		return typ
	case *IdentExpr:
		if lookup != nil {
			if typ, isArray := lookup(x); !isArray {
				return typ
			}
		}
		return ""
	case *UnaryExpr:
		return arrayToStringElementType(x.Child, lookup)
	case *resolvedInSubqueryExpr, *resolvedExistsExpr:
		return "BOOL"
	}
	var scope ExprTypeScope
	if lookup != nil {
		scope.LookupIdent = func(id *IdentExpr) (SQLType, bool) {
			typ, isArray := lookup(id)
			if isArray || typ == "" {
				return SQLType{}, false
			}
			return ResolveCastTarget(typ)
		}
	}
	return sqlTypeToArrayToStringElem(InferExprType(expr, scope))
}

// sqlTypeToArrayToStringElem maps a SQLType to the canonical element type name
// expected by ARRAY_TO_STRING constructors and overload checks. Untyped string
// literals map to "" so ARRAY['1', 2] keeps literal coercion semantics.
func sqlTypeToArrayToStringElem(t SQLType) string {
	if t.Kind == SQLTypeArray {
		if t.ElemKind == SQLTypeUnknown || t.ElemKind == SQLTypeNull {
			return ""
		}
		elem := sqlTypeToArrayToStringElem(SQLType{Kind: t.ElemKind})
		if elem == "" {
			return ""
		}
		dims := t.ArrayDims
		if dims <= 0 {
			dims = 1
		}
		return elem + strings.Repeat("[]", dims)
	}
	switch t.Kind {
	case SQLTypeBool:
		return "BOOL"
	case SQLTypeInt2:
		return "INT2"
	case SQLTypeInt4:
		return "INT4"
	case SQLTypeInt8, SQLTypeUint64, SQLTypeOID:
		return "INT64"
	case SQLTypeFloat4, SQLTypeFloat8, SQLTypeNumeric:
		return "FLOAT64"
	case SQLTypeBytea:
		return "BYTEA"
	case SQLTypeText, SQLTypeVarchar, SQLTypeBPChar, SQLTypeName:
		return "TEXT"
	case SQLTypeDate:
		return "DATE"
	case SQLTypeTimestamp:
		return "TIMESTAMP"
	case SQLTypeTimestamptz:
		return "TIMESTAMPTZ"
	case SQLTypeUUID:
		return "UUID"
	case SQLTypeJSON:
		return "JSON"
	case SQLTypeJSONB:
		return "JSONB"
	default:
		return ""
	}
}

// sqlTypeToMemScalarString formats a SQLType for storage in memTable.scalarTypes,
// preserving declared non-text scalar and array types across CTEs, derived
// tables, joins, and window projections. Untyped string literals become "TEXT"
// once projected.
func sqlTypeToMemScalarString(t SQLType) string {
	if t.Kind == SQLTypeArray {
		if t.ElemKind == SQLTypeUnknown || t.ElemKind == SQLTypeNull {
			return ""
		}
		elem := sqlTypeToMemScalarString(SQLType{Kind: t.ElemKind})
		if elem == "" {
			return ""
		}
		dims := t.ArrayDims
		if dims <= 0 {
			dims = 1
		}
		return elem + strings.Repeat("[]", dims)
	}
	switch t.Kind {
	case SQLTypeBool:
		return "BOOL"
	case SQLTypeInt2:
		return "INT2"
	case SQLTypeInt4:
		return "INT4"
	case SQLTypeInt8, SQLTypeUint64, SQLTypeOID:
		return "INT64"
	case SQLTypeFloat4:
		return "FLOAT4"
	case SQLTypeFloat8, SQLTypeNumeric:
		return "FLOAT64"
	case SQLTypeBytea:
		return "BYTEA"
	case SQLTypeText, SQLTypeUntypedLiteral:
		return "TEXT"
	case SQLTypeVarchar:
		return "VARCHAR"
	case SQLTypeBPChar:
		return "BPCHAR"
	case SQLTypeName:
		return "NAME"
	case SQLTypeDate:
		return "DATE"
	case SQLTypeTimestamp:
		return "TIMESTAMP"
	case SQLTypeTimestamptz:
		return "TIMESTAMPTZ"
	case SQLTypeUUID:
		return "UUID"
	case SQLTypeJSON:
		return "JSON"
	case SQLTypeJSONB:
		return "JSONB"
	default:
		return ""
	}
}

func arrayToStringColumnScalarType(col collections.RowColumnDef) string {
	if col.ArrayElementType != "" {
		return ""
	}
	return sqlTypeToArrayToStringElem(TypeFromRowColumn(col))
}
