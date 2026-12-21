package sql

import (
	"fmt"
	"slices"
	"strings"

	"treedb.dev/query"
)

func evalParseIdent(args []query.Value) (query.Value, error) {
	if len(args) < 1 || len(args) > 2 {
		return query.Value{}, fmt.Errorf("%w: PARSE_IDENT requires 1 or 2 arguments", ErrSyntax)
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	strictMode := true
	if len(args) == 2 {
		if args[1].IsNullOrMissing() {
			return query.NullValue(), nil
		}
		var err error
		strictMode, err = pgCatalogArgAsBool(args[1])
		if err != nil {
			return query.Value{}, schemaErr("22P02", "%s", err.Error())
		}
	}
	if args[0].Kind != query.KindString {
		return query.Value{}, schemaErr("22P02", "parse_ident expects text argument, got %s", args[0].Kind)
	}

	parts, err := parsePGIdentString(args[0].AsString(), strictMode)
	if err != nil {
		return query.Value{}, err
	}
	elems := make([]query.Value, len(parts))
	for i, part := range parts {
		elems[i] = query.StringValue(part)
	}
	return query.ArrayValue(elems), nil
}

const maxParseIdentParts = 1024

// parsePGIdentString splits a PostgreSQL qualified identifier string into its
// constituent identifier names, matching PostgreSQL's parse_ident(text, bool)
// semantics:
//   - Unquoted segments fold ASCII uppercase letters to lowercase.
//   - Double-quoted segments preserve case and unescape doubled quotes ("" -> ").
//   - Empty quoted identifiers, unterminated quotes, empty inputs, leading or
//     trailing dots, and consecutive dots fail with SQLSTATE 22023.
//   - When strictMode is true, trailing characters after a valid identifier
//     list fail with SQLSTATE 22023; when false, parsing stops cleanly.
func parsePGIdentString(input string, strictMode bool) ([]string, error) {
	n := len(input)
	i := 0
	var parts []string

	for {
		for i < n && isPGIdentSpace(input[i]) {
			i++
		}
		if i >= n {
			return nil, schemaErr("22023", "string is not a valid identifier: %q", input)
		}

		var ident string
		if input[i] == '"' {
			i++ // skip opening quote
			var b strings.Builder
			closed := false
			for i < n {
				ch := input[i]
				if ch == '"' {
					if i+1 < n && input[i+1] == '"' {
						b.WriteByte('"')
						i += 2
						continue
					}
					i++ // skip closing quote
					closed = true
					break
				}
				b.WriteByte(ch)
				i++
			}
			if !closed {
				return nil, schemaErr("22023", "string is not a valid identifier: %q", input)
			}
			ident = b.String()
			if len(ident) == 0 {
				return nil, schemaErr("22023", "string is not a valid identifier: %q", input)
			}
		} else {
			start := i
			var b strings.Builder
			for i < n && isPGUnquotedIdentChar(input[i], i == start) {
				b.WriteByte(asciiToLower(input[i]))
				i++
			}
			if i == start {
				return nil, schemaErr("22023", "string is not a valid identifier: %q", input)
			}
			ident = b.String()
		}

		if len(parts) >= maxParseIdentParts {
			return nil, schemaErr("54000", "parse_ident exceeded maximum component count (%d)", maxParseIdentParts)
		}
		parts = append(parts, ident)

		for i < n && isPGIdentSpace(input[i]) {
			i++
		}
		if i >= n {
			return parts, nil
		}
		if input[i] == '.' {
			i++
			continue
		}
		if strictMode {
			return nil, schemaErr("22023", "string is not a valid identifier: %q", input)
		}
		return parts, nil
	}
}

func isPGIdentSpace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r' || b == '\v' || b == '\f'
}

func isPGUnquotedIdentChar(b byte, first bool) bool {
	if b >= 0x80 {
		return true
	}
	if (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_' {
		return true
	}
	if !first && ((b >= '0' && b <= '9') || b == '$') {
		return true
	}
	return false
}

func asciiToLower(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}

type textCoalesceColClass uint8

const (
	textCoalesceColUnknown textCoalesceColClass = iota
	textCoalesceColTextScalar
	textCoalesceColTextArray
	textCoalesceColIncompatible
)

type textCoalesceColLookup func(*IdentExpr) textCoalesceColClass

func exprIsTextScalarForCoalesce(e Expr, lookupCol textCoalesceColLookup) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr:
		return lookupCol != nil && lookupCol(n) == textCoalesceColTextScalar
	case *LiteralExpr:
		return n.Val.Kind == query.KindString
	case *CastExpr:
		if IsTextScalarCastTarget(n.TargetType) {
			return true
		}
		norm := strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(n.TargetType)), "PG_CATALOG.")
		if idx := strings.IndexByte(norm, '('); idx >= 0 && strings.HasSuffix(norm, ")") {
			norm = strings.TrimSpace(norm[:idx])
		}
		return norm == "JSONPATH"
	case *BinaryExpr:
		return n.Op == query.OpConcat && !isIncompatibleConcatOperand(n.Left, lookupCol) && !isIncompatibleConcatOperand(n.Right, lookupCol)
	case *SubscriptExpr:
		return exprIsTextArrayForCoalesce(n.Target, lookupCol)
	case *CaseExpr:
		hasText := false
		for _, w := range n.Whens {
			if lit, ok := w.Result.(*LiteralExpr); ok && lit.Val.IsNullOrMissing() {
				continue
			}
			if !exprIsTextScalarForCoalesce(w.Result, lookupCol) {
				return false
			}
			hasText = true
		}
		if n.Else != nil {
			if lit, ok := n.Else.(*LiteralExpr); !ok || !lit.Val.IsNullOrMissing() {
				if !exprIsTextScalarForCoalesce(n.Else, lookupCol) {
					return false
				}
				hasText = true
			}
		}
		return hasText
	case *FuncExpr:
		upper := strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(n.Name)), "PG_CATALOG.")
		if IsProvenTextScalarFunc(upper) {
			return true
		}
		switch upper {
		case "NULLIF":
			if len(n.Args) >= 2 && isUntypedTextArrayCandidateSQL(n.Args[0]) && exprIsTextArrayForCoalesce(n.Args[1], lookupCol) {
				return false
			}
			return len(n.Args) > 0 && exprIsTextScalarForCoalesce(n.Args[0], lookupCol)
		case "MIN", "MAX":
			return len(n.Args) > 0 && exprIsTextScalarForCoalesce(n.Args[0], lookupCol)
		case "COALESCE":
			hasText := false
			for _, arg := range n.Args {
				if lit, ok := arg.(*LiteralExpr); ok && lit.Val.IsNullOrMissing() {
					continue
				}
				if !exprIsTextScalarForCoalesce(arg, lookupCol) {
					return false
				}
				hasText = true
			}
			return hasText
		}
	}
	return false
}

func isIncompatibleConcatOperand(e Expr, lookupCol textCoalesceColLookup) bool {
	if IsJSONBConcatOperand(e) {
		return true
	}
	switch x := e.(type) {
	case *IdentExpr:
		return lookupCol != nil && lookupCol(x) == textCoalesceColIncompatible
	case *BinaryExpr:
		return x.Op == query.OpConcat && (isIncompatibleConcatOperand(x.Left, lookupCol) || isIncompatibleConcatOperand(x.Right, lookupCol))
	}
	return false
}

// IsJSONBConcatOperand reports whether e is a JSON/JSONB expression such that
// e || other performs JSONB concatenation rather than text concatenation.
func IsJSONBConcatOperand(e Expr) bool {
	if classifySQLJSONBExpr(e, nil) == sqlJSONBYes {
		return true
	}
	if x, ok := e.(*CastExpr); ok {
		norm := strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(x.TargetType)), "PG_CATALOG.")
		return norm == "JSONB" || norm == "JSON"
	}
	return false
}

// IsTextScalarCastTarget reports whether targetType (with optional PG_CATALOG.
// prefix and length modifier) names a text-family scalar cast target.
func IsTextScalarCastTarget(targetType string) bool {
	norm := strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(targetType)), "PG_CATALOG.")
	if idx := strings.IndexByte(norm, '('); idx >= 0 && strings.HasSuffix(norm, ")") {
		norm = strings.TrimSpace(norm[:idx])
	}
	switch norm {
	case "TEXT", "STRING", "VARCHAR", "CHARACTER VARYING", "NAME", "CHAR", "CHARACTER", "BPCHAR":
		return true
	}
	return false
}

// IsProvenTextScalarFunc reports whether name (with optional PG_CATALOG. prefix)
// is a built-in SQL function guaranteed to return a text scalar.
func IsProvenTextScalarFunc(name string) bool {
	upper := strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(name)), "PG_CATALOG.")
	switch upper {
	case "CONCAT", "CONCAT_WS", "LOWER", "UPPER", "TRIM", "BTRIM", "LTRIM", "RTRIM",
		"SUBSTR", "SUBSTRING", "REPLACE", "QUOTE_IDENT", "QUOTE_LITERAL", "QUOTE_NULLABLE",
		"LEFT", "RIGHT", "LPAD", "RPAD", "INITCAP", "REPEAT", "REVERSE", "MD5", "FORMAT",
		"GETDATABASEENCODING", "ARRAY_TO_STRING":
		return true
	}
	return false
}

func exprIsTextArrayForCoalesce(e Expr, lookupCol textCoalesceColLookup) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr:
		return lookupCol != nil && lookupCol(n) == textCoalesceColTextArray
	case *LiteralExpr:
		// A bare LiteralExpr with AsPGArray only records array provenance, not
		// element type (e.g., DATE[] vs TEXT[] scalar subqueries), so it cannot
		// prove text[].
		return false
	case *CastExpr:
		norm := strings.ToUpper(strings.TrimSpace(n.TargetType))
		hadArray := false
		for {
			trimmed := strings.TrimSpace(strings.TrimSuffix(norm, "[]"))
			if trimmed == norm {
				break
			}
			hadArray = true
			norm = trimmed
		}
		if strings.HasSuffix(norm, " ARRAY") {
			hadArray = true
			norm = strings.TrimSpace(strings.TrimSuffix(norm, " ARRAY"))
		}
		if !hadArray {
			return false
		}
		norm = strings.TrimPrefix(norm, "PG_CATALOG.")
		if idx := strings.IndexByte(norm, '('); idx >= 0 && strings.HasSuffix(norm, ")") {
			norm = strings.TrimSpace(norm[:idx])
		}
		return norm == "TEXT" || norm == "VARCHAR" || norm == "CHARACTER VARYING"
	case *ArrayExpr:
		if len(n.Elements) == 0 {
			return false
		}
		for _, elem := range n.Elements {
			if lit, ok := elem.(*LiteralExpr); ok && lit.Val.IsNullOrMissing() {
				continue
			}
			if exprIsTextScalarForCoalesce(elem, lookupCol) {
				continue
			}
			if exprIsTextArrayForCoalesce(elem, lookupCol) {
				continue
			}
			return false
		}
		return true
	case *CaseExpr:
		for _, w := range n.Whens {
			if exprIsTextArrayForCoalesce(w.Result, lookupCol) {
				return true
			}
		}
		return exprIsTextArrayForCoalesce(n.Else, lookupCol)
	case *FuncExpr:
		upper := strings.ToUpper(strings.TrimSpace(n.Name))
		if upper == "PARSE_IDENT" || upper == "PG_CATALOG.PARSE_IDENT" {
			return true
		}
		if upper == "NULLIF" && len(n.Args) > 0 {
			if exprIsTextArrayForCoalesce(n.Args[0], lookupCol) {
				return true
			}
			if len(n.Args) >= 2 && isUntypedTextArrayCandidateSQL(n.Args[0]) && exprIsTextArrayForCoalesce(n.Args[1], lookupCol) {
				return true
			}
			return false
		}
		if upper == "COALESCE" {
			for _, arg := range n.Args {
				if exprIsTextArrayForCoalesce(arg, lookupCol) {
					return true
				}
			}
		}
	}
	return false
}

func isUntypedTextArrayCandidateSQL(e Expr) bool {
	if e == nil {
		return false
	}
	if _, ok := e.(*ParamExpr); ok {
		return true
	}
	if lit, ok := e.(*LiteralExpr); ok {
		return lit.Val.IsNullOrMissing() || (lit.Val.Kind == query.KindString && !lit.AsPGArray)
	}
	return false
}

func evalCoerceTextArrayParam(vals []query.Value) (query.Value, error) {
	if len(vals) != 1 || vals[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	if vals[0].Kind == query.KindArray {
		return vals[0], nil
	}
	if vals[0].Kind == query.KindString {
		parsed, err := query.EvalCastValue(vals[0], "TEXT[]", nil)
		if err != nil {
			return query.Value{}, err
		}
		if parsed.Kind == query.KindArray {
			if _, err := validateSQLPGArrayShape(parsed.Elems); err != nil {
				return query.Value{}, err
			}
		}
		return parsed, nil
	}
	return query.Value{}, schemaErr("42804", "COALESCE types text[] and %s cannot be matched", vals[0].Kind)
}

func isCompatibleTextArrayCastTarget(targetType string) bool {
	if isInternalTextArrayAlias(targetType) {
		return true
	}
	norm := strings.ToUpper(strings.TrimSpace(targetType))
	hadArray := false
	for {
		trimmed := strings.TrimSpace(strings.TrimSuffix(norm, "[]"))
		if trimmed == norm {
			break
		}
		hadArray = true
		norm = trimmed
	}
	if strings.HasSuffix(norm, " ARRAY") {
		hadArray = true
		norm = strings.TrimSpace(strings.TrimSuffix(norm, " ARRAY"))
	}
	if !hadArray {
		return false
	}
	norm = strings.TrimPrefix(norm, "PG_CATALOG.")
	if idx := strings.IndexByte(norm, '('); idx >= 0 && strings.HasSuffix(norm, ")") {
		norm = strings.TrimSpace(norm[:idx])
	}
	switch norm {
	case "TEXT", "VARCHAR", "CHARACTER VARYING", "NAME", "CHAR", "CHARACTER", "BPCHAR":
		return true
	}
	return false
}

func isCompatibleTextScalarCastTarget(targetType string) bool {
	norm := strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(targetType)), "PG_CATALOG.")
	if idx := strings.IndexByte(norm, '('); idx >= 0 && strings.HasSuffix(norm, ")") {
		norm = strings.TrimSpace(norm[:idx])
	}
	switch norm {
	case "TEXT", "STRING", "VARCHAR", "CHARACTER VARYING", "NAME", "CHAR", "CHARACTER", "BPCHAR", "JSONPATH":
		return true
	}
	return false
}

func hasProvenIncompatibleArrayElem(arr *ArrayExpr, lookupCol textCoalesceColLookup) bool {
	for _, elem := range arr.Elements {
		switch x := elem.(type) {
		case *IdentExpr:
			if lookupCol != nil && lookupCol(x) == textCoalesceColIncompatible {
				return true
			}
		case *LiteralExpr:
			if !x.Val.IsNullOrMissing() && x.Val.Kind != query.KindString && !x.AsPGArray {
				return true
			}
		case *CastExpr:
			if !isCompatibleTextScalarCastTarget(x.TargetType) && !isCompatibleTextArrayCastTarget(x.TargetType) {
				return true
			}
		case *ArrayExpr:
			if hasProvenIncompatibleArrayElem(x, lookupCol) {
				return true
			}
		case *UnaryExpr, *InExpr, *BetweenExpr, *LikeExpr:
			return true
		case *CaseExpr:
			for _, w := range x.Whens {
				if hasProvenIncompatibleScalarOrElem(w.Result, lookupCol) {
					return true
				}
			}
			if hasProvenIncompatibleScalarOrElem(x.Else, lookupCol) {
				return true
			}
		case *BinaryExpr:
			if x.Op != query.OpConcat {
				switch x.Op {
				case query.OpAdd, query.OpSub, query.OpMul, query.OpDiv, query.OpMod, query.OpPow,
					query.OpBitAnd, query.OpBitOr, query.OpBitXor, query.OpBitShiftLeft, query.OpBitShiftRight,
					query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte,
					query.OpIsDistinctFrom, query.OpIsNotDistinctFrom,
					query.OpAnd, query.OpOr:
					return true
				}
			}
		default:
			if exprIsNonTextScalarFuncForCoalesce(elem) {
				return true
			}
		}
	}
	return false
}

func hasProvenIncompatibleScalarOrElem(e Expr, lookupCol textCoalesceColLookup) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *IdentExpr:
		return lookupCol != nil && lookupCol(x) == textCoalesceColIncompatible
	case *LiteralExpr:
		return !x.Val.IsNullOrMissing() && x.Val.Kind != query.KindString && !x.AsPGArray
	case *CastExpr:
		return !isCompatibleTextScalarCastTarget(x.TargetType) && !isCompatibleTextArrayCastTarget(x.TargetType)
	case *ArrayExpr:
		return hasProvenIncompatibleArrayElem(x, lookupCol)
	case *UnaryExpr, *InExpr, *BetweenExpr, *LikeExpr:
		return true
	case *CaseExpr:
		for _, w := range x.Whens {
			if hasProvenIncompatibleScalarOrElem(w.Result, lookupCol) {
				return true
			}
		}
		return hasProvenIncompatibleScalarOrElem(x.Else, lookupCol)
	case *BinaryExpr:
		if x.Op != query.OpConcat {
			switch x.Op {
			case query.OpAdd, query.OpSub, query.OpMul, query.OpDiv, query.OpMod, query.OpPow,
				query.OpBitAnd, query.OpBitOr, query.OpBitXor, query.OpBitShiftLeft, query.OpBitShiftRight,
				query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte,
				query.OpAnd, query.OpOr:
				return true
			}
		}
	default:
		return exprIsNonTextScalarFuncForCoalesce(e)
	}
	return false
}

func exprIsNonTextScalarFuncForCoalesce(e Expr) bool {
	fn, ok := e.(*FuncExpr)
	if !ok || fn == nil {
		return false
	}
	upper := strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(fn.Name)), "PG_CATALOG.")
	switch upper {
	case "LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "OCTET_LENGTH", "BIT_LENGTH",
		"STRPOS", "ASCII", "ABS", "ROUND", "FLOOR", "CEIL", "CEILING",
		"SQRT", "POW", "POWER", "SIGN", "MOD", "TRUNC", "EXP", "LN", "LOG", "RANDOM",
		"COUNT", "SUM", "AVG", "ARRAY_LENGTH", "CARDINALITY",
		"NOW", "CLOCK_TIMESTAMP", "STATEMENT_TIMESTAMP", "TRANSACTION_TIMESTAMP",
		"EXTRACT", "DATE_PART", "BOOL_AND", "BOOL_OR",
		"PG_MY_TEMP_SCHEMA", "PG_IS_OTHER_TEMP_SCHEMA", "TO_REGROLE",
		"PG_TABLE_IS_VISIBLE", "PG_TYPE_IS_VISIBLE", "PG_FUNCTION_IS_VISIBLE",
		"PG_OPERATOR_IS_VISIBLE", "PG_OPCLASS_IS_VISIBLE", "PG_OPFAMILY_IS_VISIBLE",
		"PG_TS_CONFIG_IS_VISIBLE", "PG_TS_DICT_IS_VISIBLE", "PG_TS_PARSER_IS_VISIBLE",
		"PG_TS_TEMPLATE_IS_VISIBLE", "PG_COLLATION_IS_VISIBLE", "PG_CONVERSION_IS_VISIBLE",
		"PG_STATISTICS_OBJ_IS_VISIBLE":
		return true
	}
	return false
}

func coerceTextArrayArg(a Expr, target **query.Expr, ctxName string, lookupCol textCoalesceColLookup) error {
	switch x := a.(type) {
	case *IdentExpr:
		if lookupCol != nil {
			switch lookupCol(x) {
			case textCoalesceColIncompatible:
				return schemaErr("42804", "%s types text[] and column %s cannot be matched", ctxName, x.Path())
			case textCoalesceColTextScalar:
				return schemaErr("42804", "%s types text[] and text cannot be matched", ctxName)
			}
		}
	case *LiteralExpr:
		if x.Val.Kind == query.KindArray {
			if hasNonStringArrayElem(x.Val.Elems) {
				return schemaErr("42804", "%s types text[] and non-text array cannot be matched", ctxName)
			}
			return nil
		}
		if x.Val.IsNullOrMissing() || x.AsPGArray {
			return nil
		}
		if x.Val.Kind != query.KindString {
			return schemaErr("42804", "%s types text[] and %s cannot be matched", ctxName, x.Val.Kind)
		}
		parsed, err := query.EvalCastValue(x.Val, "TEXT[]", nil)
		if err != nil {
			return err
		}
		if parsed.Kind == query.KindArray {
			if _, err := validateSQLPGArrayShape(parsed.Elems); err != nil {
				return err
			}
		}
		*target = query.Lit(parsed)
	case *CastExpr:
		if !isCompatibleTextArrayCastTarget(x.TargetType) {
			return schemaErr("42804", "%s types text[] and %s cannot be matched", ctxName, x.TargetType)
		}
		if target != nil && *target != nil {
			if (*target).Kind == query.ExprLiteral && (*target).Lit.Kind == query.KindArray {
				if _, err := validateSQLPGArrayShape((*target).Lit.Elems); err != nil {
					return err
				}
			} else {
				*target = query.CallCustom("VALIDATE_TEXT_ARRAY_SHAPE", evalValidateTextArrayShape, *target)
			}
		}
	case *ArrayExpr:
		if hasProvenIncompatibleArrayElem(x, lookupCol) {
			return schemaErr("42804", "%s types text[] and non-text array cannot be matched", ctxName)
		}
		_, hasDynamic, err := validateArrayExprShape(x, lookupCol)
		if err != nil {
			return err
		}
		if hasDynamic && target != nil && *target != nil {
			*target = query.CallCustom("VALIDATE_TEXT_ARRAY_SHAPE", evalValidateTextArrayShape, *target)
		}
	case *UnaryExpr, *InExpr, *BetweenExpr, *LikeExpr:
		return schemaErr("42804", "%s types text[] and boolean/unary expression cannot be matched", ctxName)
	case *SubscriptExpr:
		if exprIsTextArrayForCoalesce(x.Target, lookupCol) {
			return schemaErr("42804", "%s types text[] and text cannot be matched", ctxName)
		}
	case *CaseExpr:
		if !exprIsTextArrayForCoalesce(x, lookupCol) {
			for _, w := range x.Whens {
				if err := checkNonArrayScalarBranch(w.Result, ctxName, lookupCol); err != nil {
					return err
				}
			}
			if err := checkNonArrayScalarBranch(x.Else, ctxName, lookupCol); err != nil {
				return err
			}
		}
	case *FuncExpr:
		upper := strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(x.Name)), "PG_CATALOG.")
		if (upper == "NULLIF" || upper == "COALESCE") && !exprIsTextArrayForCoalesce(x, lookupCol) {
			for _, arg := range x.Args {
				if err := checkNonArrayScalarBranch(arg, ctxName, lookupCol); err != nil {
					return err
				}
			}
			return nil
		}
		if exprIsTextScalarForCoalesce(a, lookupCol) {
			return schemaErr("42804", "%s types text[] and text cannot be matched", ctxName)
		}
		if exprIsNonTextScalarFuncForCoalesce(a) {
			return schemaErr("42804", "%s types text[] and scalar function cannot be matched", ctxName)
		}
	case *ParamExpr:
		*target = query.CallCustom("COALESCE_TEXT_ARRAY_PARAM", evalCoerceTextArrayParam, *target)
	default:
		if exprIsTextScalarForCoalesce(a, lookupCol) {
			return schemaErr("42804", "%s types text[] and text cannot be matched", ctxName)
		}
		if exprIsNonTextScalarFuncForCoalesce(a) {
			return schemaErr("42804", "%s types text[] and scalar function cannot be matched", ctxName)
		}
		if bin, ok := a.(*BinaryExpr); ok {
			switch bin.Op {
			case query.OpAdd, query.OpSub, query.OpMul, query.OpDiv, query.OpMod, query.OpPow,
				query.OpBitAnd, query.OpBitOr, query.OpBitXor, query.OpBitShiftLeft, query.OpBitShiftRight,
				query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte,
				query.OpIsDistinctFrom, query.OpIsNotDistinctFrom,
				query.OpAnd, query.OpOr, query.OpConcat:
				return schemaErr("42804", "%s types text[] and scalar expression cannot be matched", ctxName)
			}
		}
	}
	return nil
}

func hasNonStringArrayElem(elems []query.Value) bool {
	for _, e := range elems {
		if e.IsNullOrMissing() {
			continue
		}
		if e.Kind == query.KindArray {
			if hasNonStringArrayElem(e.Elems) {
				return true
			}
			continue
		}
		if e.Kind != query.KindString {
			return true
		}
	}
	return false
}

func checkNonArrayScalarBranch(branch Expr, ctxName string, lookupCol textCoalesceColLookup) error {
	if branch == nil {
		return nil
	}
	if lit, ok := branch.(*LiteralExpr); ok {
		if lit.Val.IsNullOrMissing() || lit.AsPGArray {
			return nil
		}
		if lit.Val.Kind == query.KindString {
			return schemaErr("42804", "%s types text[] and text cannot be matched", ctxName)
		}
		return schemaErr("42804", "%s types text[] and %s cannot be matched", ctxName, lit.Val.Kind)
	}
	dummy := query.NullValue()
	dummyExpr := query.Lit(dummy)
	return coerceTextArrayArg(branch, &dummyExpr, ctxName, lookupCol)
}

func evalValidateTextArrayShape(vals []query.Value) (query.Value, error) {
	if len(vals) != 1 || vals[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	if vals[0].Kind == query.KindArray {
		if _, err := validateSQLPGArrayShape(vals[0].Elems); err != nil {
			return query.Value{}, err
		}
	}
	return vals[0], nil
}

func validateArrayExprShape(arr *ArrayExpr, lookupCol textCoalesceColLookup) ([]int, bool, error) {
	if arr == nil {
		return nil, false, nil
	}
	dims := []int{len(arr.Elements)}
	if len(arr.Elements) == 0 {
		return dims, false, nil
	}
	var firstSub []int
	sawSub := false
	hasDynamic := false
	for i, elem := range arr.Elements {
		sub, isSub := elem.(*ArrayExpr)
		if !isSub {
			if exprIsTextArrayForCoalesce(elem, lookupCol) {
				hasDynamic = true
				continue
			}
			if _, isLit := elem.(*LiteralExpr); !isLit {
				hasDynamic = true
				continue
			}
			if !hasDynamic && sawSub {
				return nil, false, schemaErr("2202E", "multidimensional arrays must have array expressions with matching dimensions")
			}
			continue
		}
		subDims, subDynamic, err := validateArrayExprShape(sub, lookupCol)
		if err != nil {
			return nil, false, err
		}
		if subDynamic {
			hasDynamic = true
			continue
		}
		if hasDynamic {
			continue
		}
		if i > 0 && !sawSub {
			return nil, false, schemaErr("2202E", "multidimensional arrays must have array expressions with matching dimensions")
		}
		if !sawSub {
			firstSub = subDims
			sawSub = true
		} else if !slices.Equal(subDims, firstSub) {
			return nil, false, schemaErr("2202E", "multidimensional arrays must have array expressions with matching dimensions")
		}
	}
	if hasDynamic {
		return nil, true, nil
	}
	if sawSub {
		dims = append(dims, firstSub...)
	}
	if len(dims) > 6 {
		return nil, false, schemaErr("54000", "number of array dimensions (%d) exceeds the maximum allowed (6)", len(dims))
	}
	return dims, false, nil
}

func coerceCaseTextArrayBranches(n *CaseExpr, args []*query.Expr, lookupCol textCoalesceColLookup) error {
	if n == nil || !exprIsTextArrayForCoalesce(n, lookupCol) {
		return nil
	}
	for i, w := range n.Whens {
		idx := 2*i + 1
		if idx < len(args) {
			if err := coerceTextArrayArg(w.Result, &args[idx], "CASE", lookupCol); err != nil {
				return err
			}
		}
	}
	if n.Else != nil {
		idx := 2 * len(n.Whens)
		if idx < len(args) {
			if err := coerceTextArrayArg(n.Else, &args[idx], "CASE", lookupCol); err != nil {
				return err
			}
		}
	}
	return nil
}

func coerceCoalesceParseIdentLiterals(fn *FuncExpr, args []*query.Expr) error {
	return coerceCoalesceParseIdentLiteralsWithCols(fn, args, nil)
}

// coerceCoalesceParseIdentLiteralsWithCols converts untyped string literal
// fallbacks (e.g. '{fallback}') and string-valued parameter fallbacks inside
// COALESCE and NULLIF expressions with text[] arguments (including nested
// COALESCE, CASE, NULLIF, and typed text column arrays) into native text[]
// query.Values. Malformed literals fail with SQLSTATE 22P02 and proven
// incompatible typed arguments fail with SQLSTATE 42804.
func coerceCoalesceParseIdentLiteralsWithCols(fn *FuncExpr, args []*query.Expr, lookupCol textCoalesceColLookup) error {
	if fn == nil || len(fn.Args) != len(args) {
		return nil
	}
	upperFn := strings.ToUpper(strings.TrimSpace(fn.Name))
	if upperFn != "COALESCE" && upperFn != "NULLIF" {
		return nil
	}
	hasTextArray := false
	for _, a := range fn.Args {
		if exprIsTextArrayForCoalesce(a, lookupCol) {
			hasTextArray = true
			break
		}
	}
	if !hasTextArray {
		return nil
	}
	for i, a := range fn.Args {
		if err := coerceTextArrayArg(a, &args[i], upperFn, lookupCol); err != nil {
			return err
		}
	}
	return nil
}
