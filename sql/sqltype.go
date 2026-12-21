package sql

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"treedb.dev/collections"
	"treedb.dev/query"
)

// SQLTypeKind identifies the logical SQL type of an expression or column.
type SQLTypeKind uint8

const (
	SQLTypeUnknown SQLTypeKind = iota
	SQLTypeNull
	SQLTypeUntypedLiteral
	SQLTypeUntypedParam
	SQLTypeBool
	SQLTypeInt2
	SQLTypeInt4
	SQLTypeInt8
	SQLTypeUint64
	SQLTypeOID
	SQLTypeFloat4
	SQLTypeFloat8
	SQLTypeNumeric
	SQLTypeText
	SQLTypeVarchar
	SQLTypeBPChar
	SQLTypeName
	SQLTypeBytea
	SQLTypeDate
	SQLTypeTimestamp
	SQLTypeTimestamptz
	SQLTypeUUID
	SQLTypeJSON
	SQLTypeJSONB
	SQLTypeFloat32Vector
	SQLTypeVoid
	SQLTypeArray
)

// String returns the canonical lowercase SQL type kind name.
func (k SQLTypeKind) String() string {
	switch k {
	case SQLTypeNull:
		return "null"
	case SQLTypeUntypedLiteral:
		return "untyped_literal"
	case SQLTypeUntypedParam:
		return "untyped_param"
	case SQLTypeBool:
		return "bool"
	case SQLTypeInt2:
		return "int2"
	case SQLTypeInt4:
		return "int4"
	case SQLTypeInt8:
		return "int8"
	case SQLTypeUint64:
		return "uint64"
	case SQLTypeOID:
		return "oid"
	case SQLTypeFloat4:
		return "float4"
	case SQLTypeFloat8:
		return "float8"
	case SQLTypeNumeric:
		return "numeric"
	case SQLTypeText:
		return "text"
	case SQLTypeVarchar:
		return "varchar"
	case SQLTypeBPChar:
		return "bpchar"
	case SQLTypeName:
		return "name"
	case SQLTypeBytea:
		return "bytea"
	case SQLTypeDate:
		return "date"
	case SQLTypeTimestamp:
		return "timestamp"
	case SQLTypeTimestamptz:
		return "timestamptz"
	case SQLTypeUUID:
		return "uuid"
	case SQLTypeJSON:
		return "json"
	case SQLTypeJSONB:
		return "jsonb"
	case SQLTypeFloat32Vector:
		return "float32_vector"
	case SQLTypeVoid:
		return "void"
	case SQLTypeArray:
		return "array"
	default:
		return "unknown"
	}
}

// SQLType is an immutable value representing the statically inferred logical
// SQL type of an expression or schema column.
//
// When Kind == SQLTypeArray, ElemKind holds the scalar element kind (never
// SQLTypeArray) and ArrayDims records the dimensionality (>= 1 when known, or
// 0 when unspecified). Scalar JSON/JSONB (Kind == SQLTypeJSON|SQLTypeJSONB) and
// JSON arrays (Kind == SQLTypeArray, ElemKind == SQLTypeJSON|SQLTypeJSONB) are
// mutually exclusive by construction.
//
// MayOverflowInt64 is wire-encoding metadata only; it is excluded from Equal
// and from MergeBranchTypes compatibility checks so consumers can distinguish
// Describe/result mode (e.g. OIDText) from param/ANY($1) mode (e.g. INT8[]).
type SQLType struct {
	Kind             SQLTypeKind
	ElemKind         SQLTypeKind
	ArrayDims        int
	RawDeclared      string
	MayOverflowInt64 bool
}

// Equal reports logical type equality, excluding MayOverflowInt64 and optional
// RawDeclared display spelling.
func (t SQLType) Equal(other SQLType) bool {
	return t.Kind == other.Kind && t.ElemKind == other.ElemKind && t.ArrayDims == other.ArrayDims
}

// String formats t as a human-readable SQL type name.
func (t SQLType) String() string {
	if t.Kind == SQLTypeArray {
		dims := t.ArrayDims
		if dims <= 0 {
			dims = 1
		}
		return t.ElemKind.String() + strings.Repeat("[]", dims)
	}
	return t.Kind.String()
}

// IsUUID reports whether t is a scalar UUID type.
func (t SQLType) IsUUID() bool {
	return t.Kind == SQLTypeUUID
}

// IsJSONScalar reports whether t is a scalar JSON or JSONB value (mutually
// exclusive with IsJSONArray).
func (t SQLType) IsJSONScalar() bool {
	return t.Kind == SQLTypeJSON || t.Kind == SQLTypeJSONB
}

// IsJSONArray reports whether t is an array of JSON or JSONB elements (mutually
// exclusive with IsJSONScalar).
func (t SQLType) IsJSONArray() bool {
	return t.Kind == SQLTypeArray && (t.ElemKind == SQLTypeJSON || t.ElemKind == SQLTypeJSONB)
}

// IsTemporal reports whether t is DATE, TIMESTAMP, or TIMESTAMPTZ.
func (t SQLType) IsTemporal() bool {
	return t.Kind == SQLTypeDate || t.Kind == SQLTypeTimestamp || t.Kind == SQLTypeTimestamptz
}

// RowColType returns the underlying collections.RowColumnType storage type for
// t, or "" if t has no row storage representation (unknown, null, untyped, void).
func (t SQLType) RowColType() collections.RowColumnType {
	switch t.Kind {
	case SQLTypeBool:
		return collections.RowColBool
	case SQLTypeInt2, SQLTypeInt4, SQLTypeInt8, SQLTypeOID:
		return collections.RowColInt64
	case SQLTypeUint64:
		return collections.RowColUint64
	case SQLTypeFloat4, SQLTypeFloat8, SQLTypeNumeric:
		return collections.RowColFloat64
	case SQLTypeBytea:
		return collections.RowColBytes
	case SQLTypeJSON, SQLTypeJSONB, SQLTypeArray:
		return collections.RowColJSON
	case SQLTypeFloat32Vector:
		return collections.RowColFloat32Vector
	case SQLTypeText, SQLTypeVarchar, SQLTypeBPChar, SQLTypeName,
		SQLTypeDate, SQLTypeTimestamp, SQLTypeTimestamptz, SQLTypeUUID:
		return collections.RowColString
	default:
		return ""
	}
}

// PGArrayElement returns the canonical element type name stored in
// collections.RowColumnDef.ArrayElementType when t is a typed array.
func (t SQLType) PGArrayElement() (string, bool) {
	if t.Kind != SQLTypeArray {
		return "", false
	}
	switch t.ElemKind {
	case SQLTypeBool:
		return "BOOL", true
	case SQLTypeInt2:
		return "INT2", true
	case SQLTypeInt4:
		return "INT4", true
	case SQLTypeInt8, SQLTypeUint64:
		return "INT8", true
	case SQLTypeOID:
		return "OID", true
	case SQLTypeFloat4:
		return "FLOAT4", true
	case SQLTypeFloat8:
		return "FLOAT8", true
	case SQLTypeNumeric:
		return "NUMERIC", true
	case SQLTypeBytea:
		return "BYTEA", true
	case SQLTypeName:
		return "NAME", true
	case SQLTypeUUID:
		return "UUID", true
	case SQLTypeJSON, SQLTypeJSONB:
		return "JSON", true
	case SQLTypeText, SQLTypeVarchar, SQLTypeBPChar,
		SQLTypeDate, SQLTypeTimestamp, SQLTypeTimestamptz:
		return "TEXT", true
	default:
		return "", false
	}
}

// ToCatalogMeta returns PostgreSQL catalog metadata (OID, typlen,
// information_schema data_type, and udt_name) for t.
func (t SQLType) ToCatalogMeta() (oid int64, typlen int64, dataType, udtName string) {
	if t.Kind == SQLTypeArray {
		switch t.ElemKind {
		case SQLTypeBool:
			return 1000, -1, "ARRAY", "_bool"
		case SQLTypeBytea:
			return 1001, -1, "ARRAY", "_bytea"
		case SQLTypeName:
			return 1003, -1, "ARRAY", "_name"
		case SQLTypeInt2:
			return 1005, -1, "ARRAY", "_int2"
		case SQLTypeInt4:
			return 1007, -1, "ARRAY", "_int4"
		case SQLTypeInt8, SQLTypeUint64:
			return 1016, -1, "ARRAY", "_int8"
		case SQLTypeOID:
			return 1028, -1, "ARRAY", "_oid"
		case SQLTypeFloat4:
			return 1021, -1, "ARRAY", "_float4"
		case SQLTypeFloat8:
			return 1022, -1, "ARRAY", "_float8"
		case SQLTypeNumeric:
			return 1231, -1, "ARRAY", "_numeric"
		case SQLTypeBPChar:
			return 1014, -1, "ARRAY", "_bpchar"
		case SQLTypeVarchar:
			return 1015, -1, "ARRAY", "_varchar"
		case SQLTypeTimestamp:
			return 1115, -1, "ARRAY", "_timestamp"
		case SQLTypeDate:
			return 1182, -1, "ARRAY", "_date"
		case SQLTypeTimestamptz:
			return 1185, -1, "ARRAY", "_timestamptz"
		case SQLTypeUUID:
			return 2951, -1, "ARRAY", "_uuid"
		case SQLTypeJSON:
			return 199, -1, "ARRAY", "_json"
		case SQLTypeJSONB:
			return 3807, -1, "ARRAY", "_jsonb"
		default:
			return 1009, -1, "ARRAY", "_text"
		}
	}
	switch t.Kind {
	case SQLTypeBool:
		return 16, 1, "boolean", "bool"
	case SQLTypeBytea:
		return 17, -1, "bytea", "bytea"
	case SQLTypeName:
		return 19, 64, "name", "name"
	case SQLTypeInt8, SQLTypeUint64:
		return 20, 8, "bigint", "int8"
	case SQLTypeInt2:
		return 21, 2, "smallint", "int2"
	case SQLTypeInt4:
		return 23, 4, "integer", "int4"
	case SQLTypeText:
		return 25, -1, "text", "text"
	case SQLTypeOID:
		return 26, 4, "oid", "oid"
	case SQLTypeJSON:
		return 114, -1, "json", "json"
	case SQLTypeFloat4:
		return 700, 4, "real", "float4"
	case SQLTypeFloat8:
		return 701, 8, "double precision", "float8"
	case SQLTypeBPChar:
		return 1042, -1, "character", "bpchar"
	case SQLTypeVarchar:
		return 1043, -1, "character varying", "varchar"
	case SQLTypeDate:
		return 1082, 4, "date", "date"
	case SQLTypeTimestamp:
		return 1114, 8, "timestamp without time zone", "timestamp"
	case SQLTypeTimestamptz:
		return 1184, 8, "timestamp with time zone", "timestamptz"
	case SQLTypeNumeric:
		return 1700, -1, "numeric", "numeric"
	case SQLTypeVoid:
		return 2278, 4, "void", "void"
	case SQLTypeUUID:
		return 2950, 16, "uuid", "uuid"
	case SQLTypeJSONB:
		return 3802, -1, "jsonb", "jsonb"
	case SQLTypeFloat32Vector:
		return 1021, -1, "ARRAY", "_float4"
	default:
		return 25, -1, "text", "text"
	}
}

// ExprTypeScope provides stack-allocatable lookup hooks for InferExprType.
type ExprTypeScope struct {
	LookupIdent    func(id *IdentExpr) (SQLType, bool)
	LookupParam    func(idx int) (SQLType, bool)
	LookupSubquery func(s *SelectStmt) (SQLType, bool)
}

// TypeFromRowColumn maps a collections.RowColumnDef (including DeclaredType
// modifiers, ArrayElementType, and legacy SQLIntegerBits via
// rowDeclaredSQLType) to its logical SQLType.
func TypeFromRowColumn(col collections.RowColumnDef) SQLType {
	declared := rowDeclaredSQLType(col)
	baseDecl, isDeclaredArr := parseArrayColumnTypeName(declared)
	if col.ArrayElementType != "" || isDeclaredArr {
		dims := countSQLArrayDims(declared)
		if dims <= 0 {
			dims = 1
		}
		elemKind := SQLTypeUnknown
		if baseDecl != "" {
			if dt, ok := ResolveCastTarget(baseDecl); ok && dt.Kind != SQLTypeArray {
				elemKind = dt.Kind
			}
		}
		if elemKind == SQLTypeUnknown && col.ArrayElementType != "" {
			if et, ok := ResolveCastTarget(col.ArrayElementType); ok && et.Kind != SQLTypeArray {
				elemKind = et.Kind
			}
		}
		if elemKind == SQLTypeUnknown {
			elemKind = SQLTypeText
		}
		return SQLType{
			Kind:        SQLTypeArray,
			ElemKind:    elemKind,
			ArrayDims:   dims,
			RawDeclared: strings.ToUpper(strings.TrimSpace(declared)),
		}
	}

	rawDecl := strings.ToUpper(strings.TrimSpace(declared))
	if col.Type == collections.RowColUint64 {
		return SQLType{
			Kind:             SQLTypeUint64,
			RawDeclared:      rawDecl,
			MayOverflowInt64: true,
		}
	}
	if declared != "" {
		if dt, ok := ResolveCastTarget(declared); ok && dt.Kind != SQLTypeArray {
			return dt
		}
	}
	switch col.Type {
	case collections.RowColInt64:
		return SQLType{Kind: SQLTypeInt8, RawDeclared: rawDecl}
	case collections.RowColFloat64:
		return SQLType{Kind: SQLTypeFloat8, RawDeclared: rawDecl}
	case collections.RowColBool:
		return SQLType{Kind: SQLTypeBool, RawDeclared: rawDecl}
	case collections.RowColString:
		return SQLType{Kind: SQLTypeText, RawDeclared: rawDecl}
	case collections.RowColBytes:
		return SQLType{Kind: SQLTypeBytea, RawDeclared: rawDecl}
	case collections.RowColJSON:
		return SQLType{Kind: SQLTypeJSONB, RawDeclared: rawDecl}
	case collections.RowColFloat32Vector:
		return SQLType{Kind: SQLTypeFloat32Vector, RawDeclared: rawDecl}
	default:
		return SQLType{Kind: SQLTypeUnknown}
	}
}

func countSQLArrayDims(raw string) int {
	s := strings.ToUpper(strings.TrimSpace(raw))
	dims := 0
	for {
		switch {
		case strings.HasSuffix(s, "[]"):
			s = strings.TrimSpace(strings.TrimSuffix(s, "[]"))
			dims++
		case strings.HasSuffix(s, " ARRAY"):
			s = strings.TrimSpace(strings.TrimSuffix(s, " ARRAY"))
			dims++
		default:
			return dims
		}
	}
}

// ResolveCastTarget resolves a SQL or PostgreSQL cast target spelling (handling
// PG_CATALOG. prefix stripping, type modifiers, underscore array aliases like
// _text/_varchar, and arbitrary T[] / T[][] / T ARRAY forms) to a SQLType.
func ResolveCastTarget(target string) (SQLType, bool) {
	s := strings.ToUpper(strings.TrimSpace(target))
	if s == "" {
		return SQLType{}, false
	}

	dims := countSQLArrayDims(s)
	if base, isArr := parseArrayColumnTypeName(s); isArr {
		s = base
	}
	for strings.HasSuffix(s, " ARRAY") {
		s = strings.TrimSpace(strings.TrimSuffix(s, " ARRAY"))
	}
	s = strings.TrimSpace(strings.TrimPrefix(s, "PG_CATALOG."))
	if s == "" {
		return SQLType{}, false
	}

	// Underscore-prefixed PostgreSQL array type names (e.g. _text, _varchar).
	if dims == 0 && len(s) > 1 && s[0] == '_' {
		if elem, ok := resolveScalarCastTarget(s[1:]); ok {
			return SQLType{
				Kind:        SQLTypeArray,
				ElemKind:    elem.Kind,
				ArrayDims:   1,
				RawDeclared: elem.RawDeclared + "[]",
			}, true
		}
	}

	scalar, ok := resolveScalarCastTarget(s)
	if !ok {
		return SQLType{}, false
	}
	if dims > 0 {
		return SQLType{
			Kind:        SQLTypeArray,
			ElemKind:    scalar.Kind,
			ArrayDims:   dims,
			RawDeclared: scalar.RawDeclared + strings.Repeat("[]", dims),
		}, true
	}
	return scalar, true
}

func resolveScalarCastTarget(upper string) (SQLType, bool) {
	s := strings.TrimSpace(strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(upper)), "PG_CATALOG."))
	if s == "" {
		return SQLType{}, false
	}

	baseNoMod := s
	hasMod := false
	modStr := ""
	if lp := strings.IndexByte(s, '('); lp >= 0 {
		rp := strings.IndexByte(s[lp+1:], ')')
		if rp < 0 {
			return SQLType{}, false
		}
		rp += lp + 1
		baseNoMod = strings.TrimSpace(s[:lp] + s[rp+1:])
		modStr = strings.TrimSpace(s[lp+1 : rp])
		hasMod = true
	}

	// Handle uint64 extensions before deferring modifier validation to
	// normalizeCastTargetType (which intentionally rejects non-PG scalar names).
	if baseNoMod == "UINT64" || baseNoMod == "UBIGINT" {
		if hasMod {
			return SQLType{}, false
		}
		return SQLType{Kind: SQLTypeUint64, RawDeclared: baseNoMod, MayOverflowInt64: true}, true
	}
	if baseNoMod == "VOID" {
		if hasMod {
			return SQLType{}, false
		}
		return SQLType{Kind: SQLTypeVoid, RawDeclared: "VOID"}, true
	}

	// Reuse normalizeCastTargetType to validate modifiers when recognized.
	norm, normErr := normalizeCastTargetType(s)
	if normErr != nil {
		// Accept legacy/alias spellings not handled by normalizeCastTargetType
		// when no modifiers are attached.
		if hasMod {
			return SQLType{}, false
		}
		switch baseNoMod {
		case "BYTES", "BLOB", "BINARY", "VARBINARY":
			return SQLType{Kind: SQLTypeBytea, RawDeclared: "BYTEA"}, true
		default:
			return SQLType{}, false
		}
	}

	switch baseNoMod {
	case "INT2", "SMALLINT", "SMALLSERIAL":
		return SQLType{Kind: SQLTypeInt2, RawDeclared: "INT2"}, true
	case "INT", "INT4", "INTEGER", "SERIAL":
		return SQLType{Kind: SQLTypeInt4, RawDeclared: "INT4"}, true
	case "INT8", "INT64", "BIGINT", "BIGSERIAL":
		return SQLType{Kind: SQLTypeInt8, RawDeclared: "INT8"}, true
	case "OID":
		return SQLType{Kind: SQLTypeOID, RawDeclared: "OID"}, true
	case "FLOAT4", "REAL":
		return SQLType{Kind: SQLTypeFloat4, RawDeclared: "FLOAT4"}, true
	case "FLOAT":
		if hasMod {
			if n, err := strconv.Atoi(modStr); err == nil && n <= 24 {
				return SQLType{Kind: SQLTypeFloat4, RawDeclared: "FLOAT4"}, true
			}
		}
		return SQLType{Kind: SQLTypeFloat8, RawDeclared: "FLOAT8"}, true
	case "FLOAT8", "FLOAT64", "DOUBLE", "DOUBLE PRECISION":
		return SQLType{Kind: SQLTypeFloat8, RawDeclared: "FLOAT8"}, true
	case "NUMERIC", "DECIMAL":
		raw := "NUMERIC"
		if hasMod && strings.HasPrefix(norm, "NUMERIC(") {
			raw = norm
		}
		return SQLType{Kind: SQLTypeNumeric, RawDeclared: raw}, true
	case "BOOL", "BOOLEAN":
		return SQLType{Kind: SQLTypeBool, RawDeclared: "BOOL"}, true
	case "BYTEA":
		return SQLType{Kind: SQLTypeBytea, RawDeclared: "BYTEA"}, true
	case "TEXT", "STRING":
		return SQLType{Kind: SQLTypeText, RawDeclared: "TEXT"}, true
	case "VARCHAR", "CHARACTER VARYING":
		raw := "VARCHAR"
		if hasMod && strings.HasPrefix(norm, "VARCHAR(") {
			raw = norm
		}
		return SQLType{Kind: SQLTypeVarchar, RawDeclared: raw}, true
	case "CHAR", "CHARACTER", "BPCHAR":
		raw := "BPCHAR"
		if hasMod && strings.HasPrefix(norm, "CHAR(") {
			raw = norm
		}
		return SQLType{Kind: SQLTypeBPChar, RawDeclared: raw}, true
	case "NAME":
		return SQLType{Kind: SQLTypeName, RawDeclared: "NAME"}, true
	case "DATE":
		return SQLType{Kind: SQLTypeDate, RawDeclared: "DATE"}, true
	case "TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE":
		raw := "TIMESTAMP"
		if hasMod {
			raw = "TIMESTAMP(" + modStr + ")"
		}
		return SQLType{Kind: SQLTypeTimestamp, RawDeclared: raw}, true
	case "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE":
		raw := "TIMESTAMPTZ"
		if hasMod {
			raw = "TIMESTAMPTZ(" + modStr + ")"
		}
		return SQLType{Kind: SQLTypeTimestamptz, RawDeclared: raw}, true
	case "UUID":
		return SQLType{Kind: SQLTypeUUID, RawDeclared: "UUID"}, true
	case "JSON":
		return SQLType{Kind: SQLTypeJSON, RawDeclared: "JSON"}, true
	case "JSONB":
		return SQLType{Kind: SQLTypeJSONB, RawDeclared: "JSONB"}, true
	default:
		return SQLType{}, false
	}
}

// CatalogFuncReturnType returns the static return SQLType for a built-in SQL
// or pg_catalog function call. It strips an optional PG_CATALOG. prefix and
// dispatches via an uppercase switch with zero map allocations.
func CatalogFuncReturnType(name string, argTypes []SQLType) (SQLType, bool) {
	fn := strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(name)), "PG_CATALOG.")
	switch fn {
	// Bool
	case "PG_INPUT_IS_VALID",
		"PG_TABLE_IS_VISIBLE",
		"PG_IS_OTHER_TEMP_SCHEMA",
		"PG_TRY_ADVISORY_LOCK",
		"PG_TRY_ADVISORY_LOCK_SHARED",
		"PG_TRY_ADVISORY_XACT_LOCK",
		"PG_TRY_ADVISORY_XACT_LOCK_SHARED",
		"PG_ADVISORY_UNLOCK",
		"PG_ADVISORY_UNLOCK_SHARED",
		"JSONB_PATH_EXISTS",
		"JSONB_PATH_EXISTS_TZ",
		"JSONB_PATH_MATCH",
		"JSONB_PATH_MATCH_TZ",
		"BOOLEQ",
		"BOOLNE",
		"BOOLLT",
		"BOOLGT",
		"BOOLLE",
		"BOOLGE":
		return SQLType{Kind: SQLTypeBool}, true

	// Void
	case "PG_ADVISORY_LOCK",
		"PG_ADVISORY_LOCK_SHARED",
		"PG_ADVISORY_XACT_LOCK",
		"PG_ADVISORY_XACT_LOCK_SHARED",
		"PG_ADVISORY_UNLOCK_ALL":
		return SQLType{Kind: SQLTypeVoid}, true

	// OID
	case "PG_MY_TEMP_SCHEMA",
		"TO_REGTYPE",
		"TO_REGCLASS",
		"TO_REGNAMESPACE":
		return SQLType{Kind: SQLTypeOID}, true
	case "TO_REGROLE":
		if len(argTypes) != 1 || !isToRegRoleTextOrNullKind(argTypes[0].Kind) {
			return SQLType{Kind: SQLTypeUnknown}, false
		}
		return SQLType{Kind: SQLTypeOID}, true

	// Int8
	case "COUNT",
		"LENGTH",
		"CHAR_LENGTH",
		"CHARACTER_LENGTH",
		"OCTET_LENGTH",
		"BIT_LENGTH",
		"STRPOS",
		"WIDTH_BUCKET",
		"ASCII",
		"GCD",
		"LCM",
		"DIV",
		"REGEXP_INSTR",
		"NEXTVAL",
		"CURRVAL",
		"LASTVAL",
		"SETVAL",
		"TXID_CURRENT",
		"PG_CURRENT_XACT_ID",
		"PG_BACKEND_PID":
		return SQLType{Kind: SQLTypeInt8}, true

	// Float8
	case "AVG",
		"BM25_SCORE",
		"VECTOR_DISTANCE",
		"ROUND",
		"RANDOM":
		return SQLType{Kind: SQLTypeFloat8}, true

	case "MOD":
		for _, a := range argTypes {
			if isFloatOrNumericKind(a.Kind) {
				return SQLType{Kind: SQLTypeFloat8}, true
			}
		}
		return SQLType{Kind: SQLTypeInt8}, true

	case "SUM":
		if len(argTypes) > 0 && isFloatOrNumericKind(argTypes[0].Kind) {
			return SQLType{Kind: SQLTypeFloat8}, true
		}
		return SQLType{Kind: SQLTypeInt8, MayOverflowInt64: true}, true

	case "ABS":
		if len(argTypes) == 0 {
			return SQLType{Kind: SQLTypeUnknown}, false
		}
		a := argTypes[0]
		switch {
		case a.Kind == SQLTypeOID:
			return SQLType{Kind: SQLTypeInt8, MayOverflowInt64: false}, true
		case isSignedIntKind(a.Kind):
			return SQLType{Kind: SQLTypeInt8, MayOverflowInt64: true}, true
		case a.Kind == SQLTypeUint64:
			return SQLType{Kind: SQLTypeUint64, MayOverflowInt64: true}, true
		default:
			return a, a.Kind != SQLTypeUnknown
		}

	// Text
	case "CONCAT",
		"CONCAT_WS",
		"QUOTE_IDENT",
		"QUOTE_LITERAL",
		"QUOTE_NULLABLE",
		"LEFT",
		"RIGHT",
		"LPAD",
		"RPAD",
		"REPLACE",
		"SUBSTR",
		"SUBSTRING",
		"TRIM",
		"BTRIM",
		"LTRIM",
		"RTRIM",
		"LOWER",
		"UPPER",
		"INITCAP",
		"REPEAT",
		"REVERSE",
		"MD5",
		"FORMAT",
		"VERSION",
		"SPLIT_PART",
		"TIMEOFDAY",
		"CURRENT_DATABASE",
		"CURRENT_SCHEMA",
		"CURRENT_USER",
		"SESSION_USER",
		"GETDATABASEENCODING",
		"ARRAY_TO_STRING",
		"PG_GET_INDEXDEF",
		"PG_GET_VIEWDEF",
		"CURRENT_SETTING",
		"SET_CONFIG",
		"JSONB_PATH_QUERY",
		"JSONB_PATH_QUERY_TZ",
		"JSONB_PATH_QUERY_FIRST",
		"JSONB_PATH_QUERY_FIRST_TZ",
		"JSONB_PATH_QUERY_ARRAY",
		"JSONB_PATH_QUERY_ARRAY_TZ":
		return SQLType{Kind: SQLTypeText}, true

	// Text[] / Name[]
	case "PARSE_IDENT":
		return SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeText, ArrayDims: 1}, true
	case "CURRENT_SCHEMAS":
		return SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeName, ArrayDims: 1}, true

	// Temporal / UUID / JSONB
	case "NOW", "CURRENT_TIMESTAMP":
		return SQLType{Kind: SQLTypeTimestamptz}, true
	case "CURRENT_DATE":
		return SQLType{Kind: SQLTypeDate}, true
	case "GEN_RANDOM_UUID", "UUID_GENERATE_V4":
		return SQLType{Kind: SQLTypeUUID}, true
	case "JSONB_BUILD_OBJECT":
		return SQLType{Kind: SQLTypeJSONB}, true

	// Polymorphic / Aggregates / Window functions
	case "MIN", "MAX", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE":
		if len(argTypes) == 0 {
			return SQLType{Kind: SQLTypeUnknown}, false
		}
		return argTypes[0], true

	case "ARRAY_AGG":
		if len(argTypes) == 0 {
			return SQLType{Kind: SQLTypeUnknown}, false
		}
		a := argTypes[0]
		if a.Kind == SQLTypeUnknown {
			return SQLType{Kind: SQLTypeUnknown}, false
		}
		if a.Kind == SQLTypeArray {
			dims := a.ArrayDims
			if dims <= 0 {
				dims = 1
			}
			return SQLType{Kind: SQLTypeArray, ElemKind: a.ElemKind, ArrayDims: dims + 1, MayOverflowInt64: a.MayOverflowInt64}, true
		}
		return SQLType{Kind: SQLTypeArray, ElemKind: a.Kind, ArrayDims: 1, MayOverflowInt64: a.MayOverflowInt64}, true

	case "NULLIF":
		if len(argTypes) == 0 {
			return SQLType{Kind: SQLTypeUnknown}, false
		}
		if len(argTypes) == 1 ||
			argTypes[1].Kind == SQLTypeNull ||
			argTypes[1].Kind == SQLTypeUntypedLiteral ||
			argTypes[1].Kind == SQLTypeUntypedParam {
			return argTypes[0], true
		}
		merged, err := MergeBranchTypes(argTypes[:2])
		if err != nil {
			return SQLType{Kind: SQLTypeUnknown}, false
		}
		return merged, true

	case "COALESCE":
		if len(argTypes) == 0 {
			return SQLType{Kind: SQLTypeUnknown}, false
		}
		merged, err := MergeBranchTypes(argTypes)
		if err != nil {
			return SQLType{Kind: SQLTypeUnknown}, false
		}
		return merged, true

	case "LAG", "LEAD":
		if len(argTypes) == 0 {
			return SQLType{Kind: SQLTypeUnknown}, false
		}
		if len(argTypes) >= 3 {
			pair := [2]SQLType{argTypes[0], argTypes[2]}
			merged, err := MergeBranchTypes(pair[:])
			if err != nil {
				return SQLType{Kind: SQLTypeUnknown}, false
			}
			return merged, true
		}
		return argTypes[0], true

	default:
		return SQLType{Kind: SQLTypeUnknown}, false
	}
}

func isToRegRoleTextOrNullKind(k SQLTypeKind) bool {
	switch k {
	case SQLTypeText, SQLTypeVarchar, SQLTypeBPChar, SQLTypeName,
		SQLTypeNull, SQLTypeUntypedLiteral, SQLTypeUntypedParam:
		return true
	default:
		return false
	}
}

// MergeBranchTypes unifies branch SQLTypes (for CASE, COALESCE, ARRAY[...],
// LAG/LEAD, NULLIF). Returns *SQLStateError{Code: "42804"} for incompatible
// types or array/scalar/dimension mismatches.
//
// MayOverflowInt64 is excluded from compatibility checks and logically OR'd
// across surviving numeric branches.
func canOverflowInt64(t SQLType) bool {
	return isNumericKind(t.Kind) || (t.Kind == SQLTypeArray && isNumericKind(t.ElemKind))
}

func MergeBranchTypes(types []SQLType) (SQLType, error) {
	if len(types) == 0 {
		return SQLType{Kind: SQLTypeUnknown}, nil
	}
	var (
		hasTyped        bool
		cur             SQLType
		sawNull         bool
		sawUntypedLit   bool
		sawUntypedParam bool
		sawUnknown      bool
		mayOverflow     bool
	)
	for _, t := range types {
		switch t.Kind {
		case SQLTypeNull:
			sawNull = true
			continue
		case SQLTypeUntypedLiteral:
			sawUntypedLit = true
			continue
		case SQLTypeUntypedParam:
			sawUntypedParam = true
			continue
		case SQLTypeUnknown:
			sawUnknown = true
			continue
		}
		if t.MayOverflowInt64 && canOverflowInt64(t) {
			mayOverflow = true
		}
		if !hasTyped {
			cur = t
			cur.MayOverflowInt64 = false
			hasTyped = true
			continue
		}
		merged, err := mergeTwoTyped(cur, t)
		if err != nil {
			return SQLType{}, err
		}
		cur = merged
	}
	if sawUnknown {
		return SQLType{Kind: SQLTypeUnknown}, nil
	}
	if !hasTyped {
		if sawUntypedParam {
			return SQLType{Kind: SQLTypeUnknown}, nil
		}
		if sawUntypedLit {
			return SQLType{Kind: SQLTypeText}, nil
		}
		if sawNull {
			return SQLType{Kind: SQLTypeNull}, nil
		}
		return SQLType{Kind: SQLTypeUnknown}, nil
	}
	if cur.Kind == SQLTypeArray && cur.ElemKind == SQLTypeNull && cur.ArrayDims <= 0 {
		cur.ArrayDims = 1
	}
	if canOverflowInt64(cur) {
		cur.MayOverflowInt64 = mayOverflow
	}
	return cur, nil
}

func mergeTwoTyped(a, b SQLType) (SQLType, error) {
	if a.Kind == SQLTypeArray || b.Kind == SQLTypeArray {
		if a.Kind != SQLTypeArray || b.Kind != SQLTypeArray {
			return SQLType{}, &SQLStateError{
				Code:    "42804",
				Message: fmt.Sprintf("incompatible types %s and %s", a, b),
			}
		}
		// ArrayDims mismatch (when both non-zero) -> 42804.
		if a.ArrayDims > 0 && b.ArrayDims > 0 && a.ArrayDims != b.ArrayDims {
			return SQLType{}, &SQLStateError{
				Code:    "42804",
				Message: fmt.Sprintf("incompatible array dimensions %s and %s", a, b),
			}
		}
		dims := a.ArrayDims
		if b.ArrayDims > dims {
			dims = b.ArrayDims
		}
		if dims <= 0 {
			dims = 1
		}
		if a.ElemKind == SQLTypeNull && b.ElemKind == SQLTypeNull {
			return SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeNull, ArrayDims: dims}, nil
		}
		if a.ElemKind == SQLTypeNull {
			return SQLType{Kind: SQLTypeArray, ElemKind: b.ElemKind, ArrayDims: dims}, nil
		}
		if b.ElemKind == SQLTypeNull {
			return SQLType{Kind: SQLTypeArray, ElemKind: a.ElemKind, ArrayDims: dims}, nil
		}
		elemKind, err := mergeScalarKinds(a.ElemKind, b.ElemKind)
		if err != nil {
			return SQLType{}, &SQLStateError{
				Code:    "42804",
				Message: fmt.Sprintf("incompatible array element types %s and %s", a, b),
			}
		}
		return SQLType{Kind: SQLTypeArray, ElemKind: elemKind, ArrayDims: dims}, nil
	}

	kind, err := mergeScalarKinds(a.Kind, b.Kind)
	if err != nil {
		return SQLType{}, &SQLStateError{
			Code:    "42804",
			Message: fmt.Sprintf("incompatible types %s and %s", a, b),
		}
	}
	raw := ""
	if a.Kind == kind && b.Kind == kind && a.RawDeclared == b.RawDeclared {
		raw = a.RawDeclared
	}
	return SQLType{Kind: kind, RawDeclared: raw}, nil
}

func mergeScalarKinds(a, b SQLTypeKind) (SQLTypeKind, error) {
	if a == b {
		return a, nil
	}
	// Numeric widening: Int2 < Int4 < Int8 < Numeric < Float4/Float8 (-> Float8 when mixed).
	if isNumericKind(a) && isNumericKind(b) {
		if isFloatKind(a) || isFloatKind(b) {
			return SQLTypeFloat8, nil
		}
		if a == SQLTypeNumeric || b == SQLTypeNumeric {
			return SQLTypeNumeric, nil
		}
		if a == SQLTypeUint64 || b == SQLTypeUint64 {
			return SQLTypeUint64, nil
		}
		if a == SQLTypeInt8 || b == SQLTypeInt8 || a == SQLTypeOID || b == SQLTypeOID {
			return SQLTypeInt8, nil
		}
		if a == SQLTypeInt4 || b == SQLTypeInt4 {
			return SQLTypeInt4, nil
		}
		return SQLTypeInt2, nil
	}
	// Text family: BPChar / Varchar / Text (and Name) -> Text when mixed.
	if isTextFamilyKind(a) && isTextFamilyKind(b) {
		return SQLTypeText, nil
	}
	// JSON family: JSON + JSONB -> JSONB.
	if (a == SQLTypeJSON || a == SQLTypeJSONB) && (b == SQLTypeJSON || b == SQLTypeJSONB) {
		return SQLTypeJSONB, nil
	}
	// Temporal family: Date < Timestamp < Timestamptz.
	if isTemporalKind(a) && isTemporalKind(b) {
		if a == SQLTypeTimestamptz || b == SQLTypeTimestamptz {
			return SQLTypeTimestamptz, nil
		}
		return SQLTypeTimestamp, nil
	}
	return SQLTypeUnknown, &SQLStateError{
		Code:    "42804",
		Message: fmt.Sprintf("incompatible types %s and %s", a, b),
	}
}

func isSignedIntKind(k SQLTypeKind) bool {
	return k == SQLTypeInt2 || k == SQLTypeInt4 || k == SQLTypeInt8
}

func isIntLikeKind(k SQLTypeKind) bool {
	return k == SQLTypeInt2 || k == SQLTypeInt4 || k == SQLTypeInt8 || k == SQLTypeUint64 || k == SQLTypeOID
}

func isFloatKind(k SQLTypeKind) bool {
	return k == SQLTypeFloat4 || k == SQLTypeFloat8
}

func isFloatOrNumericKind(k SQLTypeKind) bool {
	return k == SQLTypeFloat4 || k == SQLTypeFloat8 || k == SQLTypeNumeric
}

func isNumericKind(k SQLTypeKind) bool {
	return isIntLikeKind(k) || isFloatOrNumericKind(k)
}

func isTextFamilyKind(k SQLTypeKind) bool {
	return k == SQLTypeText || k == SQLTypeVarchar || k == SQLTypeBPChar || k == SQLTypeName
}

func isTemporalKind(k SQLTypeKind) bool {
	return k == SQLTypeDate || k == SQLTypeTimestamp || k == SQLTypeTimestamptz
}

// InferExprType statically infers the logical SQLType of AST expression e
// within scope. It never panics on nil expressions, empty scopes, empty
// COALESCE/ArrayExpr/CaseExpr nodes, or out-of-range parameter/subscript indices.
func InferExprType(e Expr, scope ExprTypeScope) SQLType {
	if e == nil {
		return SQLType{Kind: SQLTypeUnknown}
	}
	if isNullLiteralExpr(e) {
		return SQLType{Kind: SQLTypeNull}
	}
	switch x := e.(type) {
	case *LiteralExpr:
		return inferQueryValueType(x.Val)
	case *IdentExpr:
		if scope.LookupIdent != nil {
			if t, ok := scope.LookupIdent(x); ok {
				return t
			}
		}
		return SQLType{Kind: SQLTypeUnknown}
	case *ParamExpr:
		if scope.LookupParam != nil {
			if t, ok := scope.LookupParam(x.Index); ok && t.Kind != SQLTypeUnknown {
				return t
			}
		}
		return SQLType{Kind: SQLTypeUntypedParam}
	case *CastExpr:
		if t, ok := ResolveCastTarget(x.TargetType); ok {
			return t
		}
		return SQLType{Kind: SQLTypeUnknown}
	case *BinaryExpr:
		return inferBinaryExprType(x, scope)
	case *UnaryExpr:
		return inferUnaryExprType(x, scope)
	case *InExpr, *InSubqueryExpr, *BetweenExpr, *LikeExpr, *ExistsExpr:
		return SQLType{Kind: SQLTypeBool}
	case *JSONPathExpr:
		if x.AsText {
			return SQLType{Kind: SQLTypeText}
		}
		return SQLType{Kind: SQLTypeUnknown}
	case *SubscriptExpr:
		target := InferExprType(x.Target, scope)
		if target.Kind != SQLTypeArray {
			return SQLType{Kind: SQLTypeUnknown}
		}
		if target.ArrayDims > 1 {
			return SQLType{Kind: SQLTypeArray, ElemKind: target.ElemKind, ArrayDims: target.ArrayDims - 1, MayOverflowInt64: target.MayOverflowInt64}
		}
		return SQLType{Kind: target.ElemKind, MayOverflowInt64: target.MayOverflowInt64}
	case *ArrayExpr:
		if len(x.Elements) == 0 {
			return SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeNull, ArrayDims: 1}
		}
		var elemStack [8]SQLType
		var elems []SQLType
		if len(x.Elements) <= len(elemStack) {
			elems = elemStack[:len(x.Elements)]
		} else {
			elems = make([]SQLType, len(x.Elements))
		}
		for i, elem := range x.Elements {
			elems[i] = InferExprType(elem, scope)
		}
		merged, err := MergeBranchTypes(elems)
		if err != nil || merged.Kind == SQLTypeUnknown {
			return SQLType{Kind: SQLTypeUnknown}
		}
		if merged.Kind == SQLTypeArray {
			dims := merged.ArrayDims
			if dims <= 0 {
				dims = 1
			}
			return SQLType{Kind: SQLTypeArray, ElemKind: merged.ElemKind, ArrayDims: dims + 1, MayOverflowInt64: merged.MayOverflowInt64}
		}
		return SQLType{Kind: SQLTypeArray, ElemKind: merged.Kind, ArrayDims: 1, MayOverflowInt64: merged.MayOverflowInt64}
	case *CaseExpr:
		count := len(x.Whens)
		if x.Else != nil {
			count++
		}
		if count == 0 {
			return SQLType{Kind: SQLTypeUnknown}
		}
		var branchStack [8]SQLType
		var branches []SQLType
		if count <= len(branchStack) {
			branches = branchStack[:0]
		} else {
			branches = make([]SQLType, 0, count)
		}
		for _, w := range x.Whens {
			if isNullLiteralExpr(w.Result) {
				continue
			}
			branches = append(branches, InferExprType(w.Result, scope))
		}
		if x.Else != nil && !isNullLiteralExpr(x.Else) {
			branches = append(branches, InferExprType(x.Else, scope))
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
		var argStack [8]SQLType
		var argTypes []SQLType
		if len(x.Args) > 0 {
			if len(x.Args) <= len(argStack) {
				argTypes = argStack[:len(x.Args)]
			} else {
				argTypes = make([]SQLType, len(x.Args))
			}
			for i, a := range x.Args {
				argTypes[i] = InferExprType(a, scope)
			}
		}
		if t, ok := CatalogFuncReturnType(x.Name, argTypes); ok {
			return t
		}
		return SQLType{Kind: SQLTypeUnknown}
	case *WindowExpr:
		if x.Func == nil {
			return SQLType{Kind: SQLTypeUnknown}
		}
		return InferExprType(x.Func, scope)
	case *SubqueryExpr:
		if scope.LookupSubquery != nil && x.Query != nil {
			if t, ok := scope.LookupSubquery(x.Query); ok {
				return t
			}
		}
		return SQLType{Kind: SQLTypeUnknown}
	default:
		return SQLType{Kind: SQLTypeUnknown}
	}
}

func inferQueryValueType(v query.Value) SQLType {
	switch v.Kind {
	case query.KindNull, query.KindMissing:
		return SQLType{Kind: SQLTypeNull}
	case query.KindBool:
		return SQLType{Kind: SQLTypeBool}
	case query.KindInt64:
		return SQLType{Kind: SQLTypeInt8}
	case query.KindUint64:
		return SQLType{Kind: SQLTypeUint64, MayOverflowInt64: v.U64 > math.MaxInt64}
	case query.KindFloat64:
		return SQLType{Kind: SQLTypeFloat8}
	case query.KindString:
		return SQLType{Kind: SQLTypeUntypedLiteral}
	case query.KindBytes:
		return SQLType{Kind: SQLTypeBytea}
	case query.KindDateTime:
		return SQLType{Kind: SQLTypeTimestamptz}
	case query.KindObject:
		return SQLType{Kind: SQLTypeJSONB}
	case query.KindArray:
		if len(v.Elems) == 0 {
			return SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeNull, ArrayDims: 1}
		}
		elems := make([]SQLType, len(v.Elems))
		for i, elem := range v.Elems {
			elems[i] = inferQueryValueType(elem)
		}
		merged, err := MergeBranchTypes(elems)
		if err != nil || merged.Kind == SQLTypeUnknown {
			return SQLType{Kind: SQLTypeUnknown}
		}
		if merged.Kind == SQLTypeArray {
			dims := merged.ArrayDims
			if dims <= 0 {
				dims = 1
			}
			return SQLType{Kind: SQLTypeArray, ElemKind: merged.ElemKind, ArrayDims: dims + 1, MayOverflowInt64: merged.MayOverflowInt64}
		}
		return SQLType{Kind: SQLTypeArray, ElemKind: merged.Kind, ArrayDims: 1, MayOverflowInt64: merged.MayOverflowInt64}
	default:
		return SQLType{Kind: SQLTypeUnknown}
	}
}

func inferBinaryExprType(x *BinaryExpr, scope ExprTypeScope) SQLType {
	switch x.Op {
	case query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte,
		query.OpIsDistinctFrom, query.OpIsNotDistinctFrom,
		query.OpAnd, query.OpOr,
		query.OpRegexMatch, query.OpRegexIMatch, query.OpRegexNotMatch, query.OpRegexNotIMatch,
		query.OpTextSearchMatch,
		query.OpJSONBContains, query.OpJSONBContainedBy,
		query.OpJSONBExists, query.OpJSONBExistsAny, query.OpJSONBExistsAll:
		return SQLType{Kind: SQLTypeBool}
	case query.OpDiv, query.OpPow:
		return SQLType{Kind: SQLTypeFloat8}
	case query.OpConcat:
		return SQLType{Kind: SQLTypeText}
	case query.OpJSONBDeletePath, query.OpJSONBConcat:
		return SQLType{Kind: SQLTypeJSONB}
	case query.OpBitAnd, query.OpBitOr, query.OpBitXor, query.OpBitShiftLeft, query.OpBitShiftRight:
		l := InferExprType(x.Left, scope)
		r := InferExprType(x.Right, scope)
		if isIntLikeKind(l.Kind) && isIntLikeKind(r.Kind) {
			return SQLType{Kind: SQLTypeInt8}
		}
		return SQLType{Kind: SQLTypeUnknown}
	case query.OpAdd, query.OpSub, query.OpMul:
		l := InferExprType(x.Left, scope)
		r := InferExprType(x.Right, scope)
		if isIntLikeKind(l.Kind) && isIntLikeKind(r.Kind) {
			return SQLType{Kind: SQLTypeInt8, MayOverflowInt64: true}
		}
		if (isFloatOrNumericKind(l.Kind) && isNumericKind(r.Kind)) ||
			(isFloatOrNumericKind(r.Kind) && isNumericKind(l.Kind)) {
			return SQLType{Kind: SQLTypeFloat8}
		}
		return SQLType{Kind: SQLTypeUnknown}
	case query.OpMod:
		l := InferExprType(x.Left, scope)
		r := InferExprType(x.Right, scope)
		if isIntLikeKind(l.Kind) && isIntLikeKind(r.Kind) {
			return SQLType{Kind: SQLTypeInt8}
		}
		if (isFloatOrNumericKind(l.Kind) && isNumericKind(r.Kind)) ||
			(isFloatOrNumericKind(r.Kind) && isNumericKind(l.Kind)) {
			return SQLType{Kind: SQLTypeFloat8}
		}
		return SQLType{Kind: SQLTypeUnknown}
	default:
		return SQLType{Kind: SQLTypeUnknown}
	}
}

func inferUnaryExprType(x *UnaryExpr, scope ExprTypeScope) SQLType {
	switch x.Op {
	case query.OpNot, query.OpIsNull, query.OpIsNotNull, query.OpExists:
		return SQLType{Kind: SQLTypeBool}
	case query.OpNeg:
		inner := InferExprType(x.Child, scope)
		if inner.Kind == SQLTypeUnknown {
			return SQLType{Kind: SQLTypeUnknown}
		}
		if inner.Kind == SQLTypeOID {
			return SQLType{Kind: SQLTypeInt8, MayOverflowInt64: false}
		}
		if isSignedIntKind(inner.Kind) || inner.Kind == SQLTypeUint64 {
			return SQLType{Kind: SQLTypeInt8, MayOverflowInt64: true}
		}
		return inner
	case query.OpBitNot:
		inner := InferExprType(x.Child, scope)
		if isSignedIntKind(inner.Kind) || inner.Kind == SQLTypeOID || inner.Kind == SQLTypeUint64 {
			return SQLType{Kind: SQLTypeInt8}
		}
		return SQLType{Kind: SQLTypeUnknown}
	default:
		return SQLType{Kind: SQLTypeUnknown}
	}
}
