package sql

import (
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"treedb.dev/collections"
	"treedb.dev/query"
)

// parseArrayColumnTypeName splits trailing "[]" dimensions from a normalized
// SQL column type name (e.g. "INT[][]" -> "INT", true).
func parseArrayColumnTypeName(rawTypeName string) (base string, isArray bool) {
	s := strings.ToUpper(strings.TrimSpace(rawTypeName))
	for strings.HasSuffix(s, "[]") {
		s = strings.TrimSpace(strings.TrimSuffix(s, "[]"))
		isArray = true
	}
	return s, isArray
}

// normalizeArrayElementType validates a scalar SQL base type for an array
// column and returns its canonical element type name stored in
// RowColumnDef.ArrayElementType.
func normalizeArrayElementType(base string) (string, bool) {
	switch strings.ToUpper(strings.TrimSpace(base)) {
	case "SMALLINT", "INT2":
		return "INT2", true
	case "INT", "INTEGER", "INT4":
		return "INT4", true
	case "BIGINT", "INT8", "INT64":
		return "INT8", true
	case "OID":
		return "OID", true
	case "FLOAT4", "REAL":
		return "FLOAT4", true
	case "FLOAT", "FLOAT8", "FLOAT64", "DOUBLE", "DOUBLE PRECISION":
		return "FLOAT8", true
	case "NUMERIC", "DECIMAL":
		return "NUMERIC", true
	case "BOOL", "BOOLEAN":
		return "BOOL", true
	case "TEXT", "STRING", "VARCHAR", "CHAR", "DATE", "TIMESTAMP", "TIMESTAMPTZ":
		return "TEXT", true
	case "NAME":
		return "NAME", true
	case "INTERVAL":
		return "INTERVAL", true
	case "INET":
		return "INET", true
	case "CIDR":
		return "CIDR", true
	case "MACADDR":
		return "MACADDR", true
	case "MACADDR8":
		return "MACADDR8", true
	case "BIT":
		return "BIT", true
	case "VARBIT", "BIT VARYING":
		return "VARBIT", true
	case "TIMETZ":
		return "TIMETZ", true
	case "MONEY":
		return "MONEY", true
	case "REGCLASS":
		return "REGCLASS", true
	case "REGTYPE":
		return "REGTYPE", true
	case "REGPROC":
		return "REGPROC", true
	case "BYTEA", "BYTES", "BLOB", "BINARY", "VARBINARY":
		return "BYTEA", true
	case "JSON", "JSONB":
		return "JSON", true
	default:
		return "", false
	}
}

func arrayCastElementTarget(elemType string) string {
	switch strings.ToUpper(strings.TrimSpace(elemType)) {
	case "JSON", "JSONB":
		return "TEXT"
	default:
		return strings.ToUpper(strings.TrimSpace(elemType))
	}
}

// encodeByteaArrayLeavesForJSON recursively converts KindBytes leaves in an
// array value to PG hex-prefixed KindString ("\x...") so they survive JSON
// storage and format back in PG array text format without base64 corruption.
func encodeByteaArrayLeavesForJSON(v query.Value) query.Value {
	switch v.Kind {
	case query.KindArray:
		out := make([]query.Value, len(v.Elems))
		for i, e := range v.Elems {
			out[i] = encodeByteaArrayLeavesForJSON(e)
		}
		return query.ArrayValue(out)
	case query.KindBytes:
		return query.StringValue(`\x` + hex.EncodeToString(v.Bytes))
	default:
		return v
	}
}

// decodeByteaArrayLeavesFromJSON recursively decodes PG hex-prefixed
// KindString ("\x...") leaves stored in a BYTEA[] JSON payload back into
// native KindBytes so expressions such as octet_length(b[1]) see raw bytes.
func decodeByteaArrayLeavesFromJSON(v query.Value) query.Value {
	switch v.Kind {
	case query.KindArray:
		out := make([]query.Value, len(v.Elems))
		for i, e := range v.Elems {
			out[i] = decodeByteaArrayLeavesFromJSON(e)
		}
		return query.ArrayValue(out)
	case query.KindString:
		s := v.AsString()
		if len(s) >= 2 && s[0] == '\\' && (s[1] == 'x' || s[1] == 'X') {
			if decoded, err := hex.DecodeString(s[2:]); err == nil {
				return query.BytesValue(decoded)
			}
		}
		return v
	default:
		return v
	}
}

// decodeFloatArrayLeavesFromJSON recursively restores KindFloat64 on integral
// numeric leaves stored in FLOAT4[]/FLOAT8[]/NUMERIC[] JSON arrays so values
// like 1000000000000000000 do not stay KindInt64 and overflow int64 arithmetic.
func decodeFloatArrayLeavesFromJSON(v query.Value, asFloat32 bool) query.Value {
	switch v.Kind {
	case query.KindArray:
		out := make([]query.Value, len(v.Elems))
		for i, e := range v.Elems {
			out[i] = decodeFloatArrayLeavesFromJSON(e, asFloat32)
		}
		return query.ArrayValue(out)
	case query.KindInt64:
		if asFloat32 {
			return query.Float64Value(float64(float32(v.I64)))
		}
		return query.Float64Value(float64(v.I64))
	case query.KindUint64:
		if asFloat32 {
			return query.Float64Value(float64(float32(v.U64)))
		}
		return query.Float64Value(float64(v.U64))
	default:
		return v
	}
}

// decodeStoredArrayLeaves restores element ValueKinds (KindBytes for BYTEA[],
// KindFloat64 for FLOAT4[]/FLOAT8[]/NUMERIC[]) when reading stored JSON array
// payloads back into query.Value.
func decodeStoredArrayLeaves(elemType string, v query.Value) query.Value {
	if v.IsNullOrMissing() {
		return v
	}
	switch strings.ToUpper(strings.TrimSpace(elemType)) {
	case "BYTEA":
		return decodeByteaArrayLeavesFromJSON(v)
	case "FLOAT4":
		return decodeFloatArrayLeavesFromJSON(v, true)
	case "FLOAT8", "NUMERIC":
		return decodeFloatArrayLeavesFromJSON(v, false)
	default:
		return v
	}
}

type arrayColStateError struct {
	code string
	msg  string
}

func (e *arrayColStateError) Error() string    { return e.msg }
func (e *arrayColStateError) SQLState() string { return e.code }

// validateRectangularArrayDims enforces PostgreSQL's rectangular multidimensional
// array invariant: all sibling elements at a nesting level must either all be
// scalars or all be subarrays with identical recursive dimensions (SQLSTATE 22P02).
func validateRectangularArrayDims(v query.Value) ([]int, error) {
	if v.Kind != query.KindArray {
		return nil, nil
	}
	n := len(v.Elems)
	if n == 0 {
		return []int{0}, nil
	}
	firstIsArr := v.Elems[0].Kind == query.KindArray
	var expectedSub []int
	if firstIsArr {
		var err error
		expectedSub, err = validateRectangularArrayDims(v.Elems[0])
		if err != nil {
			return nil, err
		}
	}
	for i := 1; i < n; i++ {
		elemIsArr := v.Elems[i].Kind == query.KindArray
		if elemIsArr != firstIsArr {
			return nil, &arrayColStateError{
				code: "22P02",
				msg:  "multidimensional arrays must have array expressions with matching dimensions",
			}
		}
		if elemIsArr {
			sub, err := validateRectangularArrayDims(v.Elems[i])
			if err != nil {
				return nil, err
			}
			if len(sub) != len(expectedSub) {
				return nil, &arrayColStateError{
					code: "22P02",
					msg:  "multidimensional arrays must have array expressions with matching dimensions",
				}
			}
			for j := range sub {
				if sub[j] != expectedSub[j] {
					return nil, &arrayColStateError{
						code: "22P02",
						msg:  "multidimensional arrays must have array expressions with matching dimensions",
					}
				}
			}
		}
	}
	if !firstIsArr {
		return []int{n}, nil
	}
	dims := make([]int, 1+len(expectedSub))
	dims[0] = n
	copy(dims[1:], expectedSub)
	return dims, nil
}

func validateNativeArrayLeafKinds(v query.Value, elemType string) error {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return nil
	case query.KindArray:
		for _, elem := range v.Elems {
			if err := validateNativeArrayLeafKinds(elem, elemType); err != nil {
				return err
			}
		}
		return nil
	}
	upper := strings.ToUpper(strings.TrimSpace(elemType))
	switch upper {
	case "INT2", "INT4", "INT8", "OID", "FLOAT4", "FLOAT8", "NUMERIC":
		switch v.Kind {
		case query.KindInt64, query.KindUint64, query.KindFloat64, query.KindBool, query.KindString:
			return nil
		default:
			return &arrayColStateError{
				code: "22P02",
				msg:  fmt.Sprintf("cannot cast array element of type %s to %s", v.Kind, upper),
			}
		}
	case "BOOL":
		switch v.Kind {
		case query.KindBool, query.KindInt64, query.KindUint64, query.KindString:
			return nil
		default:
			return &arrayColStateError{
				code: "22P02",
				msg:  fmt.Sprintf("cannot cast array element of type %s to %s", v.Kind, upper),
			}
		}
	case "BYTEA":
		switch v.Kind {
		case query.KindBytes, query.KindString:
			return nil
		default:
			return &arrayColStateError{
				code: "22P02",
				msg:  fmt.Sprintf("cannot cast array element of type %s to %s", v.Kind, upper),
			}
		}
	default:
		if v.Kind == query.KindObject {
			return &arrayColStateError{
				code: "22P02",
				msg:  fmt.Sprintf("cannot cast array element of type %s to %s", v.Kind, upper),
			}
		}
		return nil
	}
}

func checkNoUnexpectedNullLeaves(orig, casted query.Value, elemType string) error {
	if orig.IsNullOrMissing() {
		return nil
	}
	if orig.Kind == query.KindArray && casted.Kind == query.KindArray && len(orig.Elems) == len(casted.Elems) {
		for i := range orig.Elems {
			if err := checkNoUnexpectedNullLeaves(orig.Elems[i], casted.Elems[i], elemType); err != nil {
				return err
			}
		}
		return nil
	}
	if casted.IsNullOrMissing() {
		return &arrayColStateError{
			code: "22P02",
			msg:  fmt.Sprintf("cannot cast array element of type %s to %s", orig.Kind, strings.ToUpper(strings.TrimSpace(elemType))),
		}
	}
	return nil
}

func validateJSONArrayLeaves(v query.Value) error {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return nil
	case query.KindArray:
		for _, elem := range v.Elems {
			if err := validateJSONArrayLeaves(elem); err != nil {
				return err
			}
		}
		return nil
	case query.KindString, query.KindBytes:
		if !json.Valid(v.Bytes) {
			return fmt.Errorf("invalid input syntax for type json: %q", string(v.Bytes))
		}
		return nil
	default:
		return fmt.Errorf("invalid input syntax for type json: unexpected %s element", v.Kind)
	}
}

func isUUIDDeclaredType(declared string) bool {
	return strings.EqualFold(strings.TrimSpace(declared), "UUID")
}

// queryValueToRowValueForCol converts v to a RowValue for col, validating and
// coercing array columns via evalArrayColRowValue so row rewrites (ALTER TABLE,
// ON CONFLICT, FK ON UPDATE CASCADE) enforce element types and re-encode BYTEA[].
func queryValueToRowValueForCol(v query.Value, col collections.RowColumnDef) (collections.RowValue, error) {
	if col.Type == collections.RowColJSON && col.ArrayElementType != "" {
		return evalArrayColRowValue(v, col)
	}
	rv, err := queryValueToRowValue(v, col.Type)
	if err != nil {
		return collections.RowValue{}, err
	}
	if col.Type == collections.RowColString && !rv.IsNull && isUUIDDeclaredType(col.DeclaredType) {
		norm, ok := query.NormalizeUUID(rv.String)
		if !ok {
			return collections.RowValue{}, &SQLStateError{
				Code:    "22P02",
				Message: fmt.Sprintf("invalid input syntax for type uuid: %q", rv.String),
			}
		}
		rv.String = norm
	}
	return rv, nil
}

// evalArrayColQueryValue validates and converts an array column value into a
// native query.Value (preserving element ValueKinds such as KindInt64 and
// KindBytes) while enforcing rectangularity and JSON leaf validity.
func evalArrayColQueryValue(v query.Value, col collections.RowColumnDef) (query.Value, error) {
	if v.IsNullOrMissing() {
		if !col.Nullable {
			return query.Value{}, fmt.Errorf("treedb/sql: column %q is NOT NULL", col.Name)
		}
		return query.NullValue(), nil
	}
	in := v
	if in.Kind == query.KindBytes {
		in = query.StringValue(string(in.Bytes))
	}
	if in.Kind == query.KindArray {
		if err := validateNativeArrayLeafKinds(in, col.ArrayElementType); err != nil {
			return query.Value{}, fmt.Errorf("treedb/sql: column %q invalid array value: %w", col.Name, err)
		}
	}
	target := arrayCastElementTarget(col.ArrayElementType) + "[]"
	casted, err := query.EvalCastValue(in, target, nil)
	if err != nil {
		return query.Value{}, fmt.Errorf("treedb/sql: column %q invalid array value: %w", col.Name, err)
	}
	if casted.Kind != query.KindArray {
		return query.Value{}, fmt.Errorf("treedb/sql: column %q requires an array value", col.Name)
	}
	if in.Kind == query.KindArray {
		if err := checkNoUnexpectedNullLeaves(in, casted, col.ArrayElementType); err != nil {
			return query.Value{}, fmt.Errorf("treedb/sql: column %q invalid array value: %w", col.Name, err)
		}
	}
	if _, err := validateRectangularArrayDims(casted); err != nil {
		return query.Value{}, err
	}
	if strings.EqualFold(col.ArrayElementType, "JSON") {
		if err := validateJSONArrayLeaves(casted); err != nil {
			return query.Value{}, fmt.Errorf("treedb/sql: column %q invalid json array element: %w", col.Name, err)
		}
	}
	return casted, nil
}

// evalArrayColRowValue validates and converts an INSERT/UPDATE value for a
// RowSchema array column (Type == RowColJSON, ArrayElementType != "") into
// canonical RowColJSON bytes. Accepts ARRAY[...] (KindArray), PG array string
// literals ('{1,2}', '{"a","b"}', '{}', '{{1,2},{3,4}}'), and NULL.
func evalArrayColRowValue(v query.Value, col collections.RowColumnDef) (collections.RowValue, error) {
	casted, err := evalArrayColQueryValue(v, col)
	if err != nil {
		return collections.RowValue{}, err
	}
	if casted.IsNullOrMissing() {
		return collections.RowNull(), nil
	}
	if strings.EqualFold(col.ArrayElementType, "BYTEA") {
		casted = encodeByteaArrayLeavesForJSON(casted)
	}
	sanitized, _ := sanitizeForJSON(queryValueToGo(casted))
	b, err := json.Marshal(sanitized)
	if err != nil {
		return collections.RowValue{}, err
	}
	return collections.RowJSON(b), nil
}

// buildValidatedArrayValue normalizes KindMissing elements to NULL and validates
// rectangularity (SQLSTATE 2202E) and maximum dimensionality (SQLSTATE 54000)
// via validateSQLPGArrayShape.
func buildValidatedArrayValue(vals []query.Value) (query.Value, error) {
	elems := make([]query.Value, len(vals))
	for i, v := range vals {
		if v.Kind == query.KindMissing {
			elems[i] = query.NullValue()
		} else {
			elems[i] = v
		}
	}
	if _, err := validateSQLPGArrayShape(elems); err != nil {
		return query.Value{}, err
	}
	return query.ArrayValue(elems), nil
}

func evalValidatedMakeArray(vals []query.Value) (query.Value, error) {
	return buildValidatedArrayValue(vals)
}

func isTemporalCoercionElemType(elemType string) bool {
	switch strings.ToUpper(strings.TrimSpace(elemType)) {
	case "DATE", "TIMESTAMP", "TIMESTAMPTZ":
		return true
	default:
		return false
	}
}

func validateTemporalArrayLeaves(v query.Value, elemType string) error {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return nil
	case query.KindArray:
		for _, elem := range v.Elems {
			if err := validateTemporalArrayLeaves(elem, elemType); err != nil {
				return err
			}
		}
		return nil
	case query.KindString:
		return validateDeclaredScalarType(v.AsString(), elemType)
	default:
		return validateDeclaredScalarType(string(v.Bytes), elemType)
	}
}

// arrayCoercionElemTarget maps a merged SQLTypeArray to its coercion element
// target, preserving temporal types (DATE, TIMESTAMP, TIMESTAMPTZ) rather than
// collapsing them to TEXT storage as PGArrayElement does.
func arrayCoercionElemTarget(t SQLType) (string, bool) {
	if t.Kind != SQLTypeArray {
		return "", false
	}
	switch t.ElemKind {
	case SQLTypeDate:
		return "DATE", true
	case SQLTypeTimestamp:
		return "TIMESTAMP", true
	case SQLTypeTimestamptz:
		return "TIMESTAMPTZ", true
	default:
		return t.PGArrayElement()
	}
}

// coerceUntypedPGArrayValue parses and validates an untyped string literal or
// untyped string parameter into an array query.Value with element type elemType,
// reusing evalArrayColQueryValue, validateSQLPGArrayShape, and
// validateDeclaredScalarType (for temporal element types). Non-string values
// fail with SQLSTATE 42804; malformed array literals fail with SQLSTATE 22P02;
// invalid temporal elements fail with SQLSTATE 22007/22008.
func coerceUntypedPGArrayValue(v query.Value, elemType string) (query.Value, error) {
	if v.IsNullOrMissing() {
		return query.NullValue(), nil
	}
	if v.Kind != query.KindString {
		return query.Value{}, schemaErr("42804", "cannot coerce %s to %s[]", v.Kind, strings.ToLower(elemType))
	}
	isTemporal := isTemporalCoercionElemType(elemType)
	parseElem := elemType
	if isTemporal {
		parseElem = "TEXT"
	}
	col := collections.RowColumnDef{
		Type:             collections.RowColJSON,
		Nullable:         true,
		ArrayElementType: parseElem,
	}
	casted, err := evalArrayColQueryValue(v, col)
	if err != nil {
		var stater interface{ SQLState() string }
		if errors.As(err, &stater) {
			return query.Value{}, schemaErr(stater.SQLState(), "%s", err.Error())
		}
		return query.Value{}, schemaErr("22P02", "%s", err.Error())
	}
	if _, err := validateSQLPGArrayShape(casted.Elems); err != nil {
		return query.Value{}, err
	}
	if isTemporal {
		if err := validateTemporalArrayLeaves(casted, elemType); err != nil {
			return query.Value{}, err
		}
	}
	return casted, nil
}

func withRuntimeParamScope(scope ExprTypeScope, params []ParamValue) ExprTypeScope {
	if len(params) == 0 {
		return scope
	}
	baseLookup := scope.LookupParam
	scope.LookupParam = func(idx int) (SQLType, bool) {
		if baseLookup != nil {
			if t, ok := baseLookup(idx); ok && t.Kind != SQLTypeUnknown && t.Kind != SQLTypeUntypedParam {
				return t, true
			}
		}
		if idx >= 0 && idx < len(params) {
			pv := params[idx]
			if pv.IsVec {
				return SQLType{Kind: SQLTypeFloat32Vector}, true
			}
			if !pv.Val.IsNullOrMissing() {
				return inferQueryValueType(pv.Val), true
			}
		}
		return SQLType{}, false
	}
	return scope
}

func declaredParamLookup(types []SQLType) func(int) (SQLType, bool) {
	if len(types) == 0 {
		return nil
	}
	return func(idx int) (SQLType, bool) {
		if idx >= 0 && idx < len(types) && types[idx].Kind != SQLTypeUnknown {
			return types[idx], true
		}
		return SQLType{}, false
	}
}

// inferArrayBranchType returns the effective SQLType of e for array branch
// coercion and widening. It uses runtime parameter kinds (respecting declared
// LookupParam types), preserves NULLIF's un-widened first array argument type,
// recognizes ARRAY_FILL as array-producing, and preserves array identity for
// untyped-only constructors (e.g. ARRAY[$1]) across nested branches.
func inferArrayBranchType(e Expr, scope ExprTypeScope, params []ParamValue) SQLType {
	if e == nil {
		return SQLType{Kind: SQLTypeUnknown}
	}
	pScope := withRuntimeParamScope(scope, params)
	switch x := e.(type) {
	case *ArrayExpr:
		if len(x.Elements) == 0 {
			return SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeNull, ArrayDims: 1}
		}
		var stack [8]SQLType
		var elemTypes []SQLType
		if len(x.Elements) <= len(stack) {
			elemTypes = stack[:len(x.Elements)]
		} else {
			elemTypes = make([]SQLType, len(x.Elements))
		}
		allUntyped := true
		for i, elem := range x.Elements {
			et := inferArrayBranchType(elem, pScope, params)
			elemTypes[i] = et
			if et.Kind != SQLTypeUntypedParam && et.Kind != SQLTypeUntypedLiteral && et.Kind != SQLTypeNull {
				allUntyped = false
			}
		}
		merged, err := MergeBranchTypes(elemTypes)
		if err != nil {
			return SQLType{Kind: SQLTypeUnknown}
		}
		if merged.Kind == SQLTypeUnknown && allUntyped {
			merged = SQLType{Kind: SQLTypeNull}
		}
		if merged.Kind == SQLTypeArray {
			dims := merged.ArrayDims
			if dims <= 0 {
				dims = 1
			}
			return SQLType{Kind: SQLTypeArray, ElemKind: merged.ElemKind, ArrayDims: dims + 1}
		}
		if merged.Kind == SQLTypeUnknown {
			return SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeUnknown, ArrayDims: 1}
		}
		return SQLType{Kind: SQLTypeArray, ElemKind: merged.Kind, ArrayDims: 1}
	case *SubscriptExpr:
		target := inferArrayBranchType(x.Target, pScope, params)
		if target.Kind != SQLTypeArray {
			return SQLType{Kind: SQLTypeUnknown}
		}
		if target.ArrayDims > 1 {
			return SQLType{Kind: SQLTypeArray, ElemKind: target.ElemKind, ArrayDims: target.ArrayDims - 1}
		}
		return SQLType{Kind: target.ElemKind}
	case *CaseExpr:
		count := len(x.Whens)
		if x.Else != nil {
			count++
		}
		if count == 0 {
			return SQLType{Kind: SQLTypeUnknown}
		}
		var stack [8]SQLType
		var branches []SQLType
		if count <= len(stack) {
			branches = stack[:0]
		} else {
			branches = make([]SQLType, 0, count)
		}
		for _, w := range x.Whens {
			if isNullLiteralExpr(w.Result) {
				continue
			}
			branches = append(branches, inferArrayBranchType(w.Result, pScope, params))
		}
		if x.Else != nil && !isNullLiteralExpr(x.Else) {
			branches = append(branches, inferArrayBranchType(x.Else, pScope, params))
		}
		if len(branches) == 0 {
			return SQLType{Kind: SQLTypeNull}
		}
		merged, err := MergeBranchTypes(branches)
		if err != nil {
			return SQLType{Kind: SQLTypeUnknown}
		}
		return merged
	case *FuncExpr:
		switch strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(x.Name)), "PG_CATALOG.") {
		case "COALESCE":
			if len(x.Args) == 0 {
				return SQLType{Kind: SQLTypeUnknown}
			}
			var stack [8]SQLType
			var argTypes []SQLType
			if len(x.Args) <= len(stack) {
				argTypes = stack[:len(x.Args)]
			} else {
				argTypes = make([]SQLType, len(x.Args))
			}
			for i, a := range x.Args {
				argTypes[i] = inferArrayBranchType(a, pScope, params)
			}
			merged, err := MergeBranchTypes(argTypes)
			if err != nil {
				return SQLType{Kind: SQLTypeUnknown}
			}
			return merged
		case "NULLIF":
			if len(x.Args) == 0 {
				return SQLType{Kind: SQLTypeUnknown}
			}
			first := inferArrayBranchType(x.Args[0], pScope, params)
			if len(x.Args) == 1 {
				return first
			}
			second := inferArrayBranchType(x.Args[1], pScope, params)
			if second.Kind == SQLTypeNull || second.Kind == SQLTypeUntypedLiteral || second.Kind == SQLTypeUntypedParam {
				return first
			}
			// Preserve compatibility check, but return first's actual type because
			// NULLIF lowering does not widen its first array argument.
			pair := [2]SQLType{first, second}
			if _, err := MergeBranchTypes(pair[:]); err != nil {
				return SQLType{Kind: SQLTypeUnknown}
			}
			return first
		case "ARRAY_FILL":
			if len(x.Args) == 0 {
				return SQLType{Kind: SQLTypeUnknown}
			}
			elem := inferArrayBranchType(x.Args[0], pScope, params)
			dims := 1
			if len(x.Args) >= 2 {
				if arr, ok := x.Args[1].(*ArrayExpr); ok && len(arr.Elements) > 0 {
					dims = len(arr.Elements)
				}
			}
			if elem.Kind == SQLTypeUnknown || elem.Kind == SQLTypeUntypedLiteral || elem.Kind == SQLTypeUntypedParam || elem.Kind == SQLTypeNull {
				return SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeNull, ArrayDims: dims}
			}
			if elem.Kind == SQLTypeArray {
				return SQLType{Kind: SQLTypeUnknown}
			}
			return SQLType{Kind: SQLTypeArray, ElemKind: elem.Kind, ArrayDims: dims}
		}
	case *WindowExpr:
		if x.Func != nil {
			return inferArrayBranchType(x.Func, pScope, params)
		}
	}
	return InferExprType(e, pScope)
}

func scalarElementCastTarget(k SQLTypeKind) string {
	switch k {
	case SQLTypeInt2:
		return "INT2"
	case SQLTypeInt4:
		return "INT4"
	case SQLTypeInt8, SQLTypeOID, SQLTypeUint64:
		return "INT8"
	case SQLTypeFloat4:
		return "FLOAT4"
	case SQLTypeFloat8:
		return "FLOAT8"
	case SQLTypeNumeric:
		return "NUMERIC"
	case SQLTypeBool:
		return "BOOL"
	case SQLTypeUUID:
		return "UUID"
	case SQLTypeBytea:
		return "BYTEA"
	case SQLTypeDate:
		return "DATE"
	case SQLTypeTimestamp:
		return "TIMESTAMP"
	case SQLTypeTimestamptz:
		return "TIMESTAMPTZ"
	case SQLTypeJSON:
		return "JSON"
	case SQLTypeJSONB:
		return "JSONB"
	default:
		return ""
	}
}

func isValidatedOnlyScalarTarget(target string) bool {
	return isTemporalCoercionElemType(target) || target == "JSON" || target == "JSONB"
}

func castScalarArrayElemValue(v query.Value, target string) (query.Value, error) {
	if v.IsNullOrMissing() {
		return query.NullValue(), nil
	}
	if isTemporalCoercionElemType(target) {
		if v.Kind != query.KindString {
			return query.Value{}, schemaErr("42804", "cannot coerce %s to %s", v.Kind, strings.ToLower(target))
		}
		if err := validateDeclaredScalarType(v.AsString(), target); err != nil {
			return query.Value{}, err
		}
		return v, nil
	}
	if target == "JSON" || target == "JSONB" {
		if err := validateJSONArrayLeaves(query.ArrayValue([]query.Value{v})); err != nil {
			return query.Value{}, schemaErr("22P02", "%s", err.Error())
		}
		return v, nil
	}
	casted, err := query.EvalCastValue(v, target, nil)
	if err != nil {
		var stater interface{ SQLState() string }
		if errors.As(err, &stater) {
			return query.Value{}, schemaErr(stater.SQLState(), "%s", err.Error())
		}
		return query.Value{}, err
	}
	return casted, nil
}

// coerceScalarArrayElements validates scalar ARRAY[...] element compatibility
// (propagating SQLSTATE 42804 from MergeBranchTypes) and casts untyped
// literals/parameters and widened integer elements to the inferred common
// scalar element type in both static and dynamic lowering.
func coerceScalarArrayElements(scope ExprTypeScope, params []ParamValue, astArgs []Expr, args []*query.Expr) error {
	if len(astArgs) < 2 || len(args) < 2 {
		return nil
	}
	pScope := withRuntimeParamScope(scope, params)
	var stack [8]SQLType
	var elemTypes []SQLType
	if len(astArgs) <= len(stack) {
		elemTypes = stack[:len(astArgs)]
	} else {
		elemTypes = make([]SQLType, len(astArgs))
	}
	for i, a := range astArgs {
		t := InferExprType(a, pScope)
		if (t.Kind == SQLTypeUntypedLiteral || t.Kind == SQLTypeUntypedParam) &&
			i < len(args) && args[i] != nil &&
			args[i].Kind != query.ExprLiteral && args[i].Kind != query.ExprParamRef {
			t = SQLType{Kind: SQLTypeText}
		}
		if t.Kind == SQLTypeArray {
			return nil
		}
		elemTypes[i] = t
	}
	merged, err := MergeBranchTypes(elemTypes)
	if err != nil {
		return err
	}
	target := scalarElementCastTarget(merged.Kind)
	if target == "" {
		return nil
	}
	for i, t := range elemTypes {
		if i >= len(args) || args[i] == nil {
			continue
		}
		needsCast := (isFloatOrNumericKind(merged.Kind) && isIntLikeKind(t.Kind)) ||
			t.Kind == SQLTypeUntypedLiteral || t.Kind == SQLTypeUntypedParam
		if !needsCast {
			continue
		}
		switch args[i].Kind {
		case query.ExprLiteral:
			if args[i].Lit.IsNullOrMissing() {
				continue
			}
			casted, err := castScalarArrayElemValue(args[i].Lit, target)
			if err != nil {
				return err
			}
			args[i] = query.Lit(casted)
		case query.ExprParamRef:
			idx := args[i].ParamIndex
			if idx >= 0 && idx < len(params) {
				pv := params[idx]
				if pv.IsVec {
					return schemaErr("42804", "cannot coerce vector parameter to %s", strings.ToLower(target))
				}
				if pv.Val.IsNullOrMissing() {
					continue
				}
				casted, err := castScalarArrayElemValue(pv.Val, target)
				if err != nil {
					return err
				}
				args[i] = query.Lit(casted)
			} else if isValidatedOnlyScalarTarget(target) {
				// Temporal and JSON targets require explicit SQL-side validation.
			} else {
				args[i] = query.Call("CAST", args[i], query.Lit(query.StringValue(target)))
			}
		default:
			if !isValidatedOnlyScalarTarget(target) {
				args[i] = query.Call("CAST", args[i], query.Lit(query.StringValue(target)))
			}
		}
	}
	return nil
}

func arrayBranchNeedsElementCast(branch, merged SQLType) (target string, ok bool) {
	if branch.Kind != SQLTypeArray || merged.Kind != SQLTypeArray {
		return "", false
	}
	if branch.ElemKind == SQLTypeNull || branch.ElemKind == SQLTypeUnknown {
		return "", false
	}
	if merged.ElemKind == SQLTypeNull || merged.ElemKind == SQLTypeUnknown {
		return "", false
	}
	if branch.ElemKind == merged.ElemKind {
		return "", false
	}
	if branch.IsJSONArray() && merged.IsJSONArray() {
		return "", false
	}
	if isTemporalKind(branch.ElemKind) && isTemporalKind(merged.ElemKind) {
		return "", false
	}
	branchElem, bOK := branch.PGArrayElement()
	mergedElem, mOK := merged.PGArrayElement()
	if !bOK || !mOK || branchElem == mergedElem {
		return "", false
	}
	return arrayCastElementTarget(mergedElem) + "[]", true
}

func coerceUntypedArrayArg(t SQLType, arg *query.Expr, params []ParamValue, elemType string) (*query.Expr, error) {
	if arg == nil || (t.Kind != SQLTypeUntypedLiteral && t.Kind != SQLTypeUntypedParam) {
		return arg, nil
	}
	switch arg.Kind {
	case query.ExprLiteral:
		if arg.Lit.IsNullOrMissing() {
			return arg, nil
		}
		coerced, err := coerceUntypedPGArrayValue(arg.Lit, elemType)
		if err != nil {
			return nil, err
		}
		return query.Lit(coerced), nil
	case query.ExprParamRef:
		if t.Kind != SQLTypeUntypedParam {
			return arg, nil
		}
		idx := arg.ParamIndex
		if idx < 0 || idx >= len(params) {
			return arg, nil
		}
		pv := params[idx]
		if pv.IsVec {
			return nil, schemaErr("42804", "cannot coerce vector parameter to %s[]", strings.ToLower(elemType))
		}
		if pv.Val.IsNullOrMissing() || pv.Val.Kind == query.KindArray {
			return arg, nil
		}
		coerced, err := coerceUntypedPGArrayValue(pv.Val, elemType)
		if err != nil {
			return nil, err
		}
		return query.Lit(coerced), nil
	}
	return arg, nil
}

// coerceExplicitCastArraySiblings coerces untyped array literal/parameter
// siblings inside an explicitly cast multidimensional ARRAY[...] constructor
// (e.g. ARRAY[ARRAY[1], '{2}']::int8[] or ARRAY[parse_ident('a.b'), '{c,d}']::text[])
// before shape validation, while leaving scalar-element arrays untouched so
// the outer explicit cast handles them (e.g. ARRAY[1, 'abc']::text[]).
func coerceExplicitCastArraySiblings(targetElem string, scope ExprTypeScope, params []ParamValue, astArgs []Expr, args []*query.Expr) error {
	if targetElem == "" || len(astArgs) == 0 || len(args) == 0 {
		return nil
	}
	hasArray := false
	for _, a := range astArgs {
		if inferArrayBranchType(a, scope, params).Kind == SQLTypeArray {
			hasArray = true
			break
		}
	}
	if !hasArray {
		return nil
	}
	for i, a := range astArgs {
		if i >= len(args) || args[i] == nil {
			continue
		}
		coerced, err := coerceUntypedArrayArg(InferExprType(a, scope), args[i], params, targetElem)
		if err != nil {
			return err
		}
		args[i] = coerced
	}
	return nil
}

// coerceArrayBranchArgs enforces PostgreSQL-compatible array branch typing on
// COALESCE, CASE, NULLIF, and ARRAY[...] expressions using InferExprType and
// MergeBranchTypes. It is a no-op when no branch is statically array-typed.
// Incompatible typed branches fail with SQLSTATE 42804; malformed untyped
// string literals/parameters fail with SQLSTATE 22P02; compatible typed array
// branches whose element type differs from the merged type are cast element-wise.
func coerceArrayBranchArgs(scope ExprTypeScope, params []ParamValue, astArgs []Expr, args []*query.Expr) error {
	return coerceArrayBranchArgsWithMode(scope, params, astArgs, args, true)
}

func coerceArrayBranchArgsWithMode(scope ExprTypeScope, params []ParamValue, astArgs []Expr, args []*query.Expr, widenTyped bool) error {
	if len(astArgs) == 0 || len(args) == 0 {
		return nil
	}
	var stack [8]SQLType
	var branchTypes []SQLType
	if len(astArgs) <= len(stack) {
		branchTypes = stack[:len(astArgs)]
	} else {
		branchTypes = make([]SQLType, len(astArgs))
	}
	hasArray := false
	for i, a := range astArgs {
		t := InferExprType(a, scope)
		if (t.Kind == SQLTypeUntypedLiteral || t.Kind == SQLTypeUntypedParam) &&
			i < len(args) && args[i] != nil &&
			args[i].Kind != query.ExprLiteral && args[i].Kind != query.ExprParamRef {
			// Non-literal untyped expressions (e.g. NULLIF('abc', 'def')) resolve
			// to text when mixed with array branches, matching PostgreSQL.
			t = SQLType{Kind: SQLTypeText}
		} else if t.Kind != SQLTypeUntypedParam && t.Kind != SQLTypeUntypedLiteral && t.Kind != SQLTypeNull {
			t = inferArrayBranchType(a, scope, params)
		}
		branchTypes[i] = t
		if t.Kind == SQLTypeArray {
			hasArray = true
		}
	}
	if !hasArray {
		return nil
	}
	merged, err := MergeBranchTypes(branchTypes)
	if err != nil {
		return err
	}
	if merged.Kind != SQLTypeArray {
		return nil
	}
	elemType, ok := arrayCoercionElemTarget(merged)
	if !ok {
		elemType = "TEXT"
	}
	for i, t := range branchTypes {
		if i >= len(args) || args[i] == nil {
			continue
		}
		if t.Kind == SQLTypeArray && args[i].Kind == query.ExprParamRef {
			idx := args[i].ParamIndex
			if idx >= 0 && idx < len(params) && !params[idx].IsVec && params[idx].Val.Kind == query.KindString {
				paramElem, ok := arrayCoercionElemTarget(t)
				if !ok {
					paramElem = elemType
				}
				coerced, err := coerceUntypedPGArrayValue(params[idx].Val, paramElem)
				if err != nil {
					return err
				}
				args[i] = query.Lit(coerced)
			}
		}
		if widenTyped {
			if target, needsCast := arrayBranchNeedsElementCast(t, merged); needsCast {
				if args[i].Kind == query.ExprLiteral {
					if args[i].Lit.IsNullOrMissing() {
						continue
					}
					casted, err := query.EvalCastValue(args[i].Lit, target, nil)
					if err != nil {
						var stater interface{ SQLState() string }
						if errors.As(err, &stater) {
							return schemaErr(stater.SQLState(), "%s", err.Error())
						}
						return err
					}
					args[i] = query.Lit(casted)
				} else {
					args[i] = query.Call("CAST", args[i], query.Lit(query.StringValue(target)))
				}
				continue
			}
		}
		coerced, err := coerceUntypedArrayArg(t, args[i], params, elemType)
		if err != nil {
			return err
		}
		args[i] = coerced
	}
	return nil
}

func coerceFuncArrayBranchArgs(scope ExprTypeScope, params []ParamValue, fnName string, astArgs []Expr, args []*query.Expr) error {
	switch strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(fnName)), "PG_CATALOG.") {
	case "COALESCE":
		return coerceArrayBranchArgsWithMode(scope, params, astArgs, args, true)
	case "NULLIF":
		return coerceArrayBranchArgsWithMode(scope, params, astArgs, args, false)
	}
	return nil
}

func coerceCaseBranchArgs(scope ExprTypeScope, params []ParamValue, n *CaseExpr, args []*query.Expr) error {
	count := len(n.Whens)
	if n.Else != nil {
		count++
	}
	if count == 0 {
		return nil
	}
	var branchASTStack [8]Expr
	var branchArgStack [8]*query.Expr
	var branchASTs []Expr
	var branchArgs []*query.Expr
	if count <= len(branchASTStack) {
		branchASTs = branchASTStack[:0]
		branchArgs = branchArgStack[:0]
	} else {
		branchASTs = make([]Expr, 0, count)
		branchArgs = make([]*query.Expr, 0, count)
	}
	for i, w := range n.Whens {
		idx := 2*i + 1
		if idx < len(args) {
			branchASTs = append(branchASTs, w.Result)
			branchArgs = append(branchArgs, args[idx])
		}
	}
	if n.Else != nil && len(args)%2 == 1 {
		branchASTs = append(branchASTs, n.Else)
		branchArgs = append(branchArgs, args[len(args)-1])
	}
	if err := coerceArrayBranchArgs(scope, params, branchASTs, branchArgs); err != nil {
		return err
	}
	bi := 0
	for i := range n.Whens {
		idx := 2*i + 1
		if idx < len(args) {
			args[idx] = branchArgs[bi]
			bi++
		}
	}
	if n.Else != nil && len(args)%2 == 1 {
		args[len(args)-1] = branchArgs[bi]
	}
	return nil
}

// lowerValidatedArrayExpr lowers a SQL ARRAY[...] constructor with shared
// array-branch coercion and construction-time rectangularity/6D validation via
// validateSQLPGArrayShape.
// evalValidatedStaticArrayExpr evaluates a static ARRAY[...] constructor with
// the same shared branch coercion (coerceArrayBranchArgs) and shape/6D
// validation (buildValidatedArrayValue) used by lowered array constructors.
func evalValidatedStaticArrayExpr(n *ArrayExpr, scope ExprTypeScope, params []ParamValue, eval func(Expr) (query.Value, error)) (query.Value, error) {
	return evalValidatedStaticArrayExprWithMode(n, scope, params, true, "", eval)
}

// evalValidatedStaticArrayExprShapeOnly evaluates a static ARRAY[...] under an
// explicit array cast target, preserving rectangularity (2202E) and 6D (54000)
// validation and coercing untyped array siblings at every nesting level while
// letting the explicit cast convert scalar elements.
func evalValidatedStaticArrayExprShapeOnly(n *ArrayExpr, targetElem string, scope ExprTypeScope, params []ParamValue, eval func(Expr) (query.Value, error)) (query.Value, error) {
	return evalValidatedStaticArrayExprWithMode(n, scope, params, false, targetElem, func(elem Expr) (query.Value, error) {
		if nested, ok := elem.(*ArrayExpr); ok {
			return evalValidatedStaticArrayExprShapeOnly(nested, targetElem, scope, params, eval)
		}
		return eval(elem)
	})
}

func evalValidatedStaticArrayExprWithMode(n *ArrayExpr, scope ExprTypeScope, params []ParamValue, coerceBranches bool, explicitTargetElem string, eval func(Expr) (query.Value, error)) (query.Value, error) {
	args := make([]*query.Expr, len(n.Elements))
	for i, elem := range n.Elements {
		v, err := eval(elem)
		if err != nil {
			return query.Value{}, err
		}
		if v.Kind == query.KindMissing {
			v = query.NullValue()
		}
		args[i] = query.Lit(v)
	}
	if len(n.Elements) > 0 {
		if coerceBranches {
			if err := coerceArrayBranchArgs(scope, params, n.Elements, args); err != nil {
				return query.Value{}, err
			}
			if err := coerceScalarArrayElements(scope, params, n.Elements, args); err != nil {
				return query.Value{}, err
			}
		} else if explicitTargetElem != "" {
			if err := coerceExplicitCastArraySiblings(explicitTargetElem, scope, params, n.Elements, args); err != nil {
				return query.Value{}, err
			}
		}
	}
	vals := make([]query.Value, len(args))
	for i, a := range args {
		vals[i] = a.Lit
	}
	return buildValidatedArrayValue(vals)
}

func explicitArrayCastElemTarget(targetType string) (string, bool) {
	dt, ok := ResolveCastTarget(targetType)
	if !ok || dt.Kind != SQLTypeArray {
		return "", false
	}
	elem, ok := arrayCoercionElemTarget(dt)
	if !ok {
		return "TEXT", true
	}
	return elem, true
}

func lowerValidatedArrayExpr(n *ArrayExpr, scope ExprTypeScope, params []ParamValue, lower func(Expr) (*query.Expr, error)) (*query.Expr, error) {
	return lowerValidatedArrayExprWithMode(n, scope, params, true, "", lower)
}

// lowerValidatedArrayExprShapeOnly lowers an already type-resolved ARRAY[...]
// constructor (e.g. from an explicit array cast target or array_to_string)
// while coercing untyped array siblings and enforcing rectangularity (2202E)
// and 6D max dimensions (54000) via validateSQLPGArrayShape at every level.
func lowerValidatedArrayExprShapeOnly(n *ArrayExpr, targetElem string, scope ExprTypeScope, params []ParamValue, lower func(Expr) (*query.Expr, error)) (*query.Expr, error) {
	return lowerValidatedArrayExprWithMode(n, scope, params, false, targetElem, func(elem Expr) (*query.Expr, error) {
		if nested, ok := elem.(*ArrayExpr); ok {
			return lowerValidatedArrayExprShapeOnly(nested, targetElem, scope, params, lower)
		}
		return lower(elem)
	})
}

func lowerValidatedArrayExprWithMode(n *ArrayExpr, scope ExprTypeScope, params []ParamValue, coerceBranches bool, explicitTargetElem string, lower func(Expr) (*query.Expr, error)) (*query.Expr, error) {
	args := make([]*query.Expr, len(n.Elements))
	for i, elem := range n.Elements {
		le, err := lower(elem)
		if err != nil {
			return nil, err
		}
		args[i] = le
	}
	if len(n.Elements) > 0 {
		if coerceBranches {
			if err := coerceArrayBranchArgs(scope, params, n.Elements, args); err != nil {
				return nil, err
			}
			if err := coerceScalarArrayElements(scope, params, n.Elements, args); err != nil {
				return nil, err
			}
		} else if explicitTargetElem != "" {
			if err := coerceExplicitCastArraySiblings(explicitTargetElem, scope, params, n.Elements, args); err != nil {
				return nil, err
			}
		}
	}
	allLit := true
	for _, a := range args {
		if a == nil || a.Kind != query.ExprLiteral {
			allLit = false
			break
		}
	}
	if allLit {
		vals := make([]query.Value, len(args))
		for i, a := range args {
			vals[i] = a.Lit
		}
		arr, err := buildValidatedArrayValue(vals)
		if err != nil {
			return nil, err
		}
		return query.Lit(arr), nil
	}
	return query.CallCustom("MAKE_ARRAY", evalValidatedMakeArray, args...), nil
}

// queryValueToPGArrayDriverValue formats a query.Value belonging to an array
// column in PostgreSQL array text format (e.g. "{1,2,3}", "{a,\"b c\",NULL}").
func queryValueToPGArrayDriverValue(v query.Value) (driver.Value, error) {
	if v.IsNullOrMissing() {
		return nil, nil
	}
	if v.Kind == query.KindArray {
		dims, err := validateSQLPGArrayShape(v.Elems)
		if err != nil {
			return nil, err
		}
		for _, d := range dims {
			if d == 0 {
				return "{}", nil
			}
		}
		b, err := query.FormatValueString(v, nil)
		if err != nil {
			return nil, err
		}
		return string(b), nil
	}
	return queryValueToDriverValue(v)
}

const sqlPGMaxArrayDimensions = 6

func validateSQLPGArrayShape(elems []query.Value) ([]int, error) {
	var hasArray, hasScalar bool
	var firstDims []int
	for _, e := range elems {
		if e.Kind == query.KindArray {
			hasArray = true
			childDims, err := validateSQLPGArrayShape(e.Elems)
			if err != nil {
				return nil, err
			}
			if firstDims == nil {
				firstDims = childDims
			} else if len(childDims) != len(firstDims) {
				return nil, schemaErr("2202E", "multidimensional arrays must have array expressions with matching dimensions")
			} else {
				for i := range firstDims {
					if childDims[i] != firstDims[i] {
						return nil, schemaErr("2202E", "multidimensional arrays must have array expressions with matching dimensions")
					}
				}
			}
		} else {
			hasScalar = true
		}
		if hasArray && hasScalar {
			return nil, schemaErr("2202E", "multidimensional arrays must have array expressions with matching dimensions")
		}
	}
	dims := make([]int, 1+len(firstDims))
	dims[0] = len(elems)
	copy(dims[1:], firstDims)
	if len(dims) > sqlPGMaxArrayDimensions {
		return nil, schemaErr("54000", "number of array dimensions exceeds the maximum allowed (%d)", sqlPGMaxArrayDimensions)
	}
	return dims, nil
}

func rowSchemaHasArrayCol(schema *collections.RowSchema, colName string) bool {
	if schema == nil || colName == "" {
		return false
	}
	for _, c := range schema.Columns {
		if c.Name == colName {
			return c.ArrayElementType != ""
		}
	}
	return false
}

func rowSchemaArrayReadDecodeTarget(schema *collections.RowSchema, colName string) (string, bool) {
	if schema == nil || colName == "" {
		return "", false
	}
	for _, c := range schema.Columns {
		if c.Name != colName {
			continue
		}
		switch strings.ToUpper(strings.TrimSpace(c.ArrayElementType)) {
		case "BYTEA":
			return "BYTEA[]", true
		case "FLOAT4":
			return "FLOAT4[]", true
		case "FLOAT8":
			return "FLOAT8[]", true
		case "NUMERIC":
			return "NUMERIC[]", true
		}
		return "", false
	}
	return "", false
}

func markAsPGArrayCol(flags *[]bool, idx int) {
	if idx < 0 {
		return
	}
	if len(*flags) <= idx {
		grown := make([]bool, idx+1)
		copy(grown, *flags)
		*flags = grown
	}
	(*flags)[idx] = true
}

func markMemTablePGArrayCols(tbl *memTable, schema *collections.RowSchema) {
	if tbl == nil || schema == nil || len(schema.Columns) == 0 || len(tbl.columns) == 0 {
		return
	}
	colByName := make(map[string]collections.RowColumnDef, len(schema.Columns))
	for _, col := range schema.Columns {
		colByName[col.Name] = col
	}
	for i, cn := range tbl.columns {
		sc, ok := colByName[cn]
		if !ok {
			continue
		}
		if sc.ArrayElementType != "" {
			markAsPGArrayCol(&tbl.asPGArrayCols, i)
			if strings.EqualFold(sc.ArrayElementType, "JSON") || strings.EqualFold(sc.ArrayElementType, "JSONB") {
				setMemScalarType(&tbl.scalarTypes, i, "JSONB[]")
			}
		}
		if sc.Type == collections.RowColString && isUUIDDeclaredType(sc.DeclaredType) {
			setMemScalarType(&tbl.scalarTypes, i, "UUID")
		}
	}
}

// exprProducesPGArray reports whether e evaluates to a value preserving the
// array-column output format of an underlying SQL array column (through direct
// references, CASE, COALESCE, NULLIF, and value-preserving aggregate/window functions).
func exprProducesPGArray(e Expr, isIdentArray func(*IdentExpr) bool) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *LiteralExpr:
		return n.AsPGArray
	case *IdentExpr:
		return isIdentArray(n)
	case *CastExpr:
		if _, isArr := parseArrayColumnTypeName(n.TargetType); isArr {
			return exprProducesPGArray(n.Expr, isIdentArray)
		}
		return false
	case *ArrayExpr:
		for _, elem := range n.Elements {
			if exprProducesPGArray(elem, isIdentArray) {
				return true
			}
		}
		return false
	case *CaseExpr:
		for _, w := range n.Whens {
			if exprProducesPGArray(w.Result, isIdentArray) {
				return true
			}
		}
		return exprProducesPGArray(n.Else, isIdentArray)
	case *FuncExpr:
		switch strings.ToUpper(n.Name) {
		case "PARSE_IDENT", "PG_CATALOG.PARSE_IDENT":
			return true
		case "COALESCE":
			for _, arg := range n.Args {
				if exprProducesPGArray(arg, isIdentArray) {
					return true
				}
			}
			return false
		case "LEAD", "LAG":
			if len(n.Args) > 0 && exprProducesPGArray(n.Args[0], isIdentArray) {
				return true
			}
			if len(n.Args) >= 3 && exprProducesPGArray(n.Args[2], isIdentArray) {
				return true
			}
			return false
		case "NULLIF", "MIN", "MAX", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE":
			if len(n.Args) > 0 {
				return exprProducesPGArray(n.Args[0], isIdentArray)
			}
			return false
		}
	case *WindowExpr:
		if n.Func != nil {
			return exprProducesPGArray(n.Func, isIdentArray)
		}
	}
	return false
}

func rowColDefToCatalogMeta(sc collections.RowColumnDef) (oid int64, typlen int64, dataType, udtName string) {
	return TypeFromRowColumn(sc).ToCatalogMeta()
}
