package sql

import (
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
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

// evalArrayColRowValue validates and converts an INSERT/UPDATE value for a
// RowSchema array column (Type == RowColJSON, ArrayElementType != "") into
// canonical RowColJSON bytes. Accepts ARRAY[...] (KindArray), PG array string
// literals ('{1,2}', '{"a","b"}', '{}', '{{1,2},{3,4}}'), and NULL.
func evalArrayColRowValue(v query.Value, col collections.RowColumnDef) (collections.RowValue, error) {
	if v.IsNullOrMissing() {
		if !col.Nullable {
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q is NOT NULL", col.Name)
		}
		return collections.RowNull(), nil
	}
	in := v
	if in.Kind == query.KindBytes {
		in = query.StringValue(string(in.Bytes))
	}
	if in.Kind == query.KindArray {
		if err := validateNativeArrayLeafKinds(in, col.ArrayElementType); err != nil {
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q invalid array value: %w", col.Name, err)
		}
	}
	target := arrayCastElementTarget(col.ArrayElementType) + "[]"
	casted, err := query.EvalCastValue(in, target, nil)
	if err != nil {
		return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q invalid array value: %w", col.Name, err)
	}
	if casted.Kind != query.KindArray {
		return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q requires an array value", col.Name)
	}
	if in.Kind == query.KindArray {
		if err := checkNoUnexpectedNullLeaves(in, casted, col.ArrayElementType); err != nil {
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q invalid array value: %w", col.Name, err)
		}
	}
	if _, err := validateRectangularArrayDims(casted); err != nil {
		return collections.RowValue{}, err
	}
	if strings.EqualFold(col.ArrayElementType, "JSON") {
		if err := validateJSONArrayLeaves(casted); err != nil {
			return collections.RowValue{}, fmt.Errorf("treedb/sql: column %q invalid json array element: %w", col.Name, err)
		}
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
	if sc.ArrayElementType != "" {
		// The declaration carries SQL identity where array storage uses a
		// shared element encoding, for example DATE and VARCHAR as TEXT.
		base, _ := parseArrayColumnTypeName(sc.DeclaredType)
		base, _, _ = strings.Cut(base, "(")
		switch base {
		case "CHAR":
			return 1014, -1, "ARRAY", "_bpchar"
		case "VARCHAR":
			return 1015, -1, "ARRAY", "_varchar"
		case "TIMESTAMP":
			return 1115, -1, "ARRAY", "_timestamp"
		case "DATE":
			return 1182, -1, "ARRAY", "_date"
		case "TIMESTAMPTZ":
			return 1185, -1, "ARRAY", "_timestamptz"
		case "JSONB":
			return 3807, -1, "ARRAY", "_jsonb"
		}
		switch strings.ToUpper(sc.ArrayElementType) {
		case "INT2":
			return 1005, -1, "ARRAY", "_int2"
		case "INT4":
			return 1007, -1, "ARRAY", "_int4"
		case "INT8":
			return 1016, -1, "ARRAY", "_int8"
		case "OID":
			return 1028, -1, "ARRAY", "_oid"
		case "FLOAT4":
			return 1021, -1, "ARRAY", "_float4"
		case "FLOAT8":
			return 1022, -1, "ARRAY", "_float8"
		case "NUMERIC":
			return 1231, -1, "ARRAY", "_numeric"
		case "BOOL":
			return 1000, -1, "ARRAY", "_bool"
		case "BYTEA":
			return 1001, -1, "ARRAY", "_bytea"
		case "NAME":
			return 1003, -1, "ARRAY", "_name"
		case "JSON":
			return 199, -1, "ARRAY", "_json"
		default:
			return 1009, -1, "ARRAY", "_text"
		}
	}
	if sc.Type == collections.RowColString && sc.DeclaredType != "" {
		if isUUIDDeclaredType(sc.DeclaredType) {
			return 2950, 16, "uuid", "uuid"
		}
		decl := strings.ToUpper(strings.TrimSpace(sc.DeclaredType))
		if idx := strings.IndexByte(decl, '('); idx >= 0 {
			prefix := strings.TrimSpace(decl[:idx])
			if end := strings.IndexByte(decl[idx+1:], ')'); end >= 0 {
				suffix := strings.TrimSpace(decl[idx+1+end+1:])
				if suffix != "" {
					decl = prefix + " " + suffix
				} else {
					decl = prefix
				}
			} else {
				decl = prefix
			}
		}
		switch decl {
		case "DATE":
			return 1082, 4, "date", "date"
		case "TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE":
			return 1114, 8, "timestamp without time zone", "timestamp"
		case "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE":
			return 1184, 8, "timestamp with time zone", "timestamptz"
		}
	}
	return rowColTypeToCatalogMeta(sc.Type)
}
