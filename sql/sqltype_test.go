package sql

import (
	"errors"
	"math"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func assertSQLState(t *testing.T, err error, wantCode string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected SQLState %s error, got nil", wantCode)
	}
	var se *SQLStateError
	if !errors.As(err, &se) {
		t.Fatalf("expected *SQLStateError(%s), got %T: %v", wantCode, err, err)
	}
	if se.SQLState() != wantCode {
		t.Fatalf("got SQLState %q (%s), want %q", se.SQLState(), se.Error(), wantCode)
	}
}

func assertSQLTypeEq(t *testing.T, label string, got, want SQLType) {
	t.Helper()
	if !got.Equal(want) {
		t.Fatalf("%s: got %+v (%s), want %+v (%s)", label, got, got, want, want)
	}
	if got.MayOverflowInt64 != want.MayOverflowInt64 {
		t.Fatalf("%s: MayOverflowInt64 got %v, want %v (type=%s)", label, got.MayOverflowInt64, want.MayOverflowInt64, got)
	}
}

func TestSQLTypePredicatesAndMutualExclusivity(t *testing.T) {
	scalarJSON := SQLType{Kind: SQLTypeJSON}
	scalarJSONB := SQLType{Kind: SQLTypeJSONB}
	arrJSON := SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeJSON, ArrayDims: 1}
	arrJSONB := SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: 1}
	arrText := SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeText, ArrayDims: 1}
	arrNull := SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeNull, ArrayDims: 1}

	if !scalarJSON.IsJSONScalar() || scalarJSON.IsJSONArray() {
		t.Fatalf("json must be scalar JSON only")
	}
	if !scalarJSONB.IsJSONScalar() || scalarJSONB.IsJSONArray() {
		t.Fatalf("jsonb must be scalar JSON only")
	}
	if arrJSON.IsJSONScalar() || !arrJSON.IsJSONArray() {
		t.Fatalf("json[] must be JSON array only")
	}
	if arrJSONB.IsJSONScalar() || !arrJSONB.IsJSONArray() {
		t.Fatalf("jsonb[] must be JSON array only")
	}
	if arrText.IsJSONScalar() || arrText.IsJSONArray() {
		t.Fatalf("text[] must be neither scalar JSON nor JSON array")
	}
	// Even a malformed struct literal with Kind=SQLTypeJSONB and ElemKind=SQLTypeJSONB
	// cannot simultaneously report IsJSONScalar and IsJSONArray.
	malformed := SQLType{Kind: SQLTypeJSONB, ElemKind: SQLTypeJSONB, ArrayDims: 1}
	if malformed.IsJSONScalar() && malformed.IsJSONArray() {
		t.Fatalf("IsJSONScalar and IsJSONArray must be mutually exclusive")
	}

	if !(SQLType{Kind: SQLTypeUUID}).IsUUID() {
		t.Fatalf("expected IsUUID true")
	}
	if (SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeUUID, ArrayDims: 1}).IsUUID() {
		t.Fatalf("uuid[] must not report scalar IsUUID true")
	}

	for _, k := range []SQLTypeKind{SQLTypeDate, SQLTypeTimestamp, SQLTypeTimestamptz} {
		if !(SQLType{Kind: k}).IsTemporal() {
			t.Fatalf("%s must report IsTemporal true", k)
		}
	}
	for _, k := range []SQLTypeKind{SQLTypeText, SQLTypeInt8, SQLTypeUUID, SQLTypeArray} {
		if (SQLType{Kind: k}).IsTemporal() {
			t.Fatalf("%s must report IsTemporal false", k)
		}
	}

	if elem, ok := arrJSONB.PGArrayElement(); !ok || elem != "JSON" {
		t.Fatalf("jsonb[].PGArrayElement() = (%q, %v), want (\"JSON\", true)", elem, ok)
	}
	if elem, ok := arrNull.PGArrayElement(); ok || elem != "" {
		t.Fatalf("null[].PGArrayElement() = (%q, %v), want (\"\", false)", elem, ok)
	}
	if elem, ok := scalarJSONB.PGArrayElement(); ok || elem != "" {
		t.Fatalf("jsonb.PGArrayElement() = (%q, %v), want (\"\", false)", elem, ok)
	}

	// MayOverflowInt64 is excluded from logical Equal().
	a := SQLType{Kind: SQLTypeInt8, MayOverflowInt64: true}
	b := SQLType{Kind: SQLTypeInt8, MayOverflowInt64: false}
	if !a.Equal(b) || !b.Equal(a) {
		t.Fatalf("Equal() must ignore MayOverflowInt64")
	}
	// RawDeclared is also excluded from logical Equal().
	v1 := SQLType{Kind: SQLTypeVarchar, RawDeclared: "VARCHAR(10)"}
	v2 := SQLType{Kind: SQLTypeVarchar, RawDeclared: "VARCHAR(32)"}
	if !v1.Equal(v2) {
		t.Fatalf("Equal() must treat matching logical kinds as equal regardless of RawDeclared")
	}
	// ArrayDims IS part of logical Equal().
	d1 := SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeInt8, ArrayDims: 1}
	d2 := SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeInt8, ArrayDims: 2}
	if d1.Equal(d2) {
		t.Fatalf("Equal() must distinguish ArrayDims 1 vs 2")
	}
}

func TestSQLTypeRowColTypeAndCatalogMeta(t *testing.T) {
	cases := []struct {
		typ          SQLType
		wantRowType  collections.RowColumnType
		wantOID      int64
		wantTyplen   int64
		wantDataType string
		wantUDTName  string
	}{
		{SQLType{Kind: SQLTypeBool}, collections.RowColBool, 16, 1, "boolean", "bool"},
		{SQLType{Kind: SQLTypeBytea}, collections.RowColBytes, 17, -1, "bytea", "bytea"},
		{SQLType{Kind: SQLTypeName}, collections.RowColString, 19, 64, "name", "name"},
		{SQLType{Kind: SQLTypeInt8}, collections.RowColInt64, 20, 8, "bigint", "int8"},
		{SQLType{Kind: SQLTypeUint64, MayOverflowInt64: true}, collections.RowColUint64, 20, 8, "bigint", "int8"},
		{SQLType{Kind: SQLTypeInt2}, collections.RowColInt64, 21, 2, "smallint", "int2"},
		{SQLType{Kind: SQLTypeInt4}, collections.RowColInt64, 23, 4, "integer", "int4"},
		{SQLType{Kind: SQLTypeText}, collections.RowColString, 25, -1, "text", "text"},
		{SQLType{Kind: SQLTypeOID}, collections.RowColInt64, 26, 4, "oid", "oid"},
		{SQLType{Kind: SQLTypeJSON}, collections.RowColJSON, 114, -1, "json", "json"},
		{SQLType{Kind: SQLTypeFloat4}, collections.RowColFloat64, 700, 4, "real", "float4"},
		{SQLType{Kind: SQLTypeFloat8}, collections.RowColFloat64, 701, 8, "double precision", "float8"},
		{SQLType{Kind: SQLTypeBPChar}, collections.RowColString, 1042, -1, "character", "bpchar"},
		{SQLType{Kind: SQLTypeVarchar}, collections.RowColString, 1043, -1, "character varying", "varchar"},
		{SQLType{Kind: SQLTypeDate}, collections.RowColString, 1082, 4, "date", "date"},
		{SQLType{Kind: SQLTypeTimestamp}, collections.RowColString, 1114, 8, "timestamp without time zone", "timestamp"},
		{SQLType{Kind: SQLTypeTimestamptz}, collections.RowColString, 1184, 8, "timestamp with time zone", "timestamptz"},
		{SQLType{Kind: SQLTypeNumeric}, collections.RowColFloat64, 1700, -1, "numeric", "numeric"},
		{SQLType{Kind: SQLTypeVoid}, "", 2278, 4, "void", "void"},
		{SQLType{Kind: SQLTypeUUID}, collections.RowColString, 2950, 16, "uuid", "uuid"},
		{SQLType{Kind: SQLTypeJSONB}, collections.RowColJSON, 3802, -1, "jsonb", "jsonb"},
		{SQLType{Kind: SQLTypeFloat32Vector}, collections.RowColFloat32Vector, 1021, -1, "ARRAY", "_float4"},
		// Arrays
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeJSON, ArrayDims: 1}, collections.RowColJSON, 199, -1, "ARRAY", "_json"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeBool, ArrayDims: 1}, collections.RowColJSON, 1000, -1, "ARRAY", "_bool"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeBytea, ArrayDims: 1}, collections.RowColJSON, 1001, -1, "ARRAY", "_bytea"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeName, ArrayDims: 1}, collections.RowColJSON, 1003, -1, "ARRAY", "_name"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeInt2, ArrayDims: 1}, collections.RowColJSON, 1005, -1, "ARRAY", "_int2"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeInt4, ArrayDims: 1}, collections.RowColJSON, 1007, -1, "ARRAY", "_int4"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeText, ArrayDims: 1}, collections.RowColJSON, 1009, -1, "ARRAY", "_text"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeBPChar, ArrayDims: 1}, collections.RowColJSON, 1014, -1, "ARRAY", "_bpchar"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeVarchar, ArrayDims: 1}, collections.RowColJSON, 1015, -1, "ARRAY", "_varchar"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeInt8, ArrayDims: 1}, collections.RowColJSON, 1016, -1, "ARRAY", "_int8"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeFloat4, ArrayDims: 1}, collections.RowColJSON, 1021, -1, "ARRAY", "_float4"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeFloat8, ArrayDims: 1}, collections.RowColJSON, 1022, -1, "ARRAY", "_float8"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeOID, ArrayDims: 1}, collections.RowColJSON, 1028, -1, "ARRAY", "_oid"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeTimestamp, ArrayDims: 1}, collections.RowColJSON, 1115, -1, "ARRAY", "_timestamp"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeDate, ArrayDims: 1}, collections.RowColJSON, 1182, -1, "ARRAY", "_date"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeTimestamptz, ArrayDims: 1}, collections.RowColJSON, 1185, -1, "ARRAY", "_timestamptz"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeNumeric, ArrayDims: 1}, collections.RowColJSON, 1231, -1, "ARRAY", "_numeric"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeUUID, ArrayDims: 1}, collections.RowColJSON, 2951, -1, "ARRAY", "_uuid"},
		{SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: 1}, collections.RowColJSON, 3807, -1, "ARRAY", "_jsonb"},
		// Unknown / Null / Untyped
		{SQLType{Kind: SQLTypeUnknown}, "", 25, -1, "text", "text"},
		{SQLType{Kind: SQLTypeNull}, "", 25, -1, "text", "text"},
		{SQLType{Kind: SQLTypeUntypedLiteral}, "", 25, -1, "text", "text"},
		{SQLType{Kind: SQLTypeUntypedParam}, "", 25, -1, "text", "text"},
	}

	for _, tc := range cases {
		if got := tc.typ.RowColType(); got != tc.wantRowType {
			t.Errorf("%s.RowColType() = %q, want %q", tc.typ, got, tc.wantRowType)
		}
		oid, typlen, dt, udt := tc.typ.ToCatalogMeta()
		if oid != tc.wantOID || typlen != tc.wantTyplen || dt != tc.wantDataType || udt != tc.wantUDTName {
			t.Errorf("%s.ToCatalogMeta() = (%d, %d, %q, %q), want (%d, %d, %q, %q)",
				tc.typ, oid, typlen, dt, udt, tc.wantOID, tc.wantTyplen, tc.wantDataType, tc.wantUDTName)
		}
	}
}

func TestSQLTypeFromRowColumn(t *testing.T) {
	cases := []struct {
		name string
		col  collections.RowColumnDef
		want SQLType
	}{
		{
			name: "legacy SQLIntegerBits 16",
			col:  collections.RowColumnDef{Type: collections.RowColInt64, SQLIntegerBits: 16},
			want: SQLType{Kind: SQLTypeInt2},
		},
		{
			name: "legacy SQLIntegerBits 32",
			col:  collections.RowColumnDef{Type: collections.RowColInt64, SQLIntegerBits: 32},
			want: SQLType{Kind: SQLTypeInt4},
		},
		{
			name: "plain int64",
			col:  collections.RowColumnDef{Type: collections.RowColInt64},
			want: SQLType{Kind: SQLTypeInt8},
		},
		{
			name: "uint64 sets MayOverflowInt64",
			col:  collections.RowColumnDef{Type: collections.RowColUint64},
			want: SQLType{Kind: SQLTypeUint64, MayOverflowInt64: true},
		},
		{
			name: "oid declared",
			col:  collections.RowColumnDef{Type: collections.RowColInt64, DeclaredType: "OID"},
			want: SQLType{Kind: SQLTypeOID},
		},
		{
			name: "varchar with modifier",
			col:  collections.RowColumnDef{Type: collections.RowColString, DeclaredType: "VARCHAR(64)"},
			want: SQLType{Kind: SQLTypeVarchar},
		},
		{
			name: "char with modifier",
			col:  collections.RowColumnDef{Type: collections.RowColString, DeclaredType: "CHAR(2)"},
			want: SQLType{Kind: SQLTypeBPChar},
		},
		{
			name: "uuid declared",
			col:  collections.RowColumnDef{Type: collections.RowColString, DeclaredType: "UUID"},
			want: SQLType{Kind: SQLTypeUUID},
		},
		{
			name: "date declared",
			col:  collections.RowColumnDef{Type: collections.RowColString, DeclaredType: "DATE"},
			want: SQLType{Kind: SQLTypeDate},
		},
		{
			name: "timestamp declared",
			col:  collections.RowColumnDef{Type: collections.RowColString, DeclaredType: "TIMESTAMP(3)"},
			want: SQLType{Kind: SQLTypeTimestamp},
		},
		{
			name: "timestamptz declared",
			col:  collections.RowColumnDef{Type: collections.RowColString, DeclaredType: "TIMESTAMPTZ"},
			want: SQLType{Kind: SQLTypeTimestamptz},
		},
		{
			name: "json declared",
			col:  collections.RowColumnDef{Type: collections.RowColJSON, DeclaredType: "JSON"},
			want: SQLType{Kind: SQLTypeJSON},
		},
		{
			name: "jsonb default for RowColJSON",
			col:  collections.RowColumnDef{Type: collections.RowColJSON},
			want: SQLType{Kind: SQLTypeJSONB},
		},
		{
			name: "float32 vector",
			col:  collections.RowColumnDef{Type: collections.RowColFloat32Vector},
			want: SQLType{Kind: SQLTypeFloat32Vector},
		},
		{
			name: "varchar(32)[] preserves varchar over shared TEXT storage",
			col:  collections.RowColumnDef{Type: collections.RowColJSON, DeclaredType: "VARCHAR(32)[]", ArrayElementType: "TEXT"},
			want: SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeVarchar, ArrayDims: 1},
		},
		{
			name: "date[] preserves date over shared TEXT storage",
			col:  collections.RowColumnDef{Type: collections.RowColJSON, DeclaredType: "DATE[]", ArrayElementType: "TEXT"},
			want: SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeDate, ArrayDims: 1},
		},
		{
			name: "jsonb[] preserves jsonb over shared JSON storage",
			col:  collections.RowColumnDef{Type: collections.RowColJSON, DeclaredType: "JSONB[]", ArrayElementType: "JSON"},
			want: SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: 1},
		},
		{
			name: "int4[][] preserves dims 2",
			col:  collections.RowColumnDef{Type: collections.RowColJSON, DeclaredType: "INT[][]", ArrayElementType: "INT4"},
			want: SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeInt4, ArrayDims: 2},
		},
		{
			name: "array fallback without declared type",
			col:  collections.RowColumnDef{Type: collections.RowColJSON, ArrayElementType: "INT8"},
			want: SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeInt8, ArrayDims: 1},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := TypeFromRowColumn(tc.col)
			assertSQLTypeEq(t, tc.name, got, tc.want)
			if got.Kind == SQLTypeArray && got.IsJSONScalar() {
				t.Fatalf("array column must not report IsJSONScalar")
			}
		})
	}
}

func TestSQLTypeResolveCastTarget(t *testing.T) {
	cases := []struct {
		target string
		want   SQLType
		wantOK bool
	}{
		{"INT2", SQLType{Kind: SQLTypeInt2}, true},
		{"SMALLINT", SQLType{Kind: SQLTypeInt2}, true},
		{"INT4", SQLType{Kind: SQLTypeInt4}, true},
		{"INTEGER", SQLType{Kind: SQLTypeInt4}, true},
		{"INT", SQLType{Kind: SQLTypeInt4}, true},
		{"INT8", SQLType{Kind: SQLTypeInt8}, true},
		{"BIGINT", SQLType{Kind: SQLTypeInt8}, true},
		{"OID", SQLType{Kind: SQLTypeOID}, true},
		{"pg_catalog.oid", SQLType{Kind: SQLTypeOID}, true},
		{"FLOAT4", SQLType{Kind: SQLTypeFloat4}, true},
		{"REAL", SQLType{Kind: SQLTypeFloat4}, true},
		{"FLOAT(24)", SQLType{Kind: SQLTypeFloat4}, true},
		{"FLOAT8", SQLType{Kind: SQLTypeFloat8}, true},
		{"DOUBLE PRECISION", SQLType{Kind: SQLTypeFloat8}, true},
		{"FLOAT(53)", SQLType{Kind: SQLTypeFloat8}, true},
		{"NUMERIC", SQLType{Kind: SQLTypeNumeric}, true},
		{"DECIMAL(12, 3)", SQLType{Kind: SQLTypeNumeric}, true},
		{"BOOL", SQLType{Kind: SQLTypeBool}, true},
		{"BOOLEAN", SQLType{Kind: SQLTypeBool}, true},
		{"BYTEA", SQLType{Kind: SQLTypeBytea}, true},
		{"TEXT", SQLType{Kind: SQLTypeText}, true},
		{"STRING", SQLType{Kind: SQLTypeText}, true},
		{"VARCHAR", SQLType{Kind: SQLTypeVarchar}, true},
		{"VARCHAR(64)", SQLType{Kind: SQLTypeVarchar}, true},
		{"CHARACTER VARYING(12)", SQLType{Kind: SQLTypeVarchar}, true},
		{"CHAR", SQLType{Kind: SQLTypeBPChar}, true},
		{"CHAR(8)", SQLType{Kind: SQLTypeBPChar}, true},
		{"BPCHAR", SQLType{Kind: SQLTypeBPChar}, true},
		{"NAME", SQLType{Kind: SQLTypeName}, true},
		{"DATE", SQLType{Kind: SQLTypeDate}, true},
		{"TIMESTAMP", SQLType{Kind: SQLTypeTimestamp}, true},
		{"TIMESTAMP(3)", SQLType{Kind: SQLTypeTimestamp}, true},
		{"TIMESTAMPTZ", SQLType{Kind: SQLTypeTimestamptz}, true},
		{"TIMESTAMP WITH TIME ZONE", SQLType{Kind: SQLTypeTimestamptz}, true},
		{"UUID", SQLType{Kind: SQLTypeUUID}, true},
		{"pg_catalog.uuid", SQLType{Kind: SQLTypeUUID}, true},
		{"JSON", SQLType{Kind: SQLTypeJSON}, true},
		{"JSONB", SQLType{Kind: SQLTypeJSONB}, true},
		{"_text", SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeText, ArrayDims: 1}, true},
		{"pg_catalog._text", SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeText, ArrayDims: 1}, true},
		{"_varchar", SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeVarchar, ArrayDims: 1}, true},
		{"_int4", SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeInt4, ArrayDims: 1}, true},
		{"_jsonb", SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: 1}, true},
		{"text[]", SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeText, ArrayDims: 1}, true},
		{"text[][]", SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeText, ArrayDims: 2}, true},
		{"pg_catalog.varchar(16)[]", SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeVarchar, ArrayDims: 1}, true},
		{"jsonb[]", SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: 1}, true},
		{"TEXT ARRAY", SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeText, ArrayDims: 1}, true},
		{"UNKNOWN_CUSTOM_TYPE", SQLType{}, false},
		{"", SQLType{}, false},
		{"VARCHAR(0)", SQLType{}, false},
		{"VARCHAR(", SQLType{}, false},
	}

	for _, tc := range cases {
		got, ok := ResolveCastTarget(tc.target)
		if ok != tc.wantOK {
			t.Errorf("ResolveCastTarget(%q) ok = %v, want %v (got=%+v)", tc.target, ok, tc.wantOK, got)
			continue
		}
		if ok {
			assertSQLTypeEq(t, "ResolveCastTarget("+tc.target+")", got, tc.want)
		}
	}
}

func TestSQLTypeCatalogFuncReturnType(t *testing.T) {
	boolFuncs := []string{
		"PG_INPUT_IS_VALID", "PG_TABLE_IS_VISIBLE", "PG_IS_OTHER_TEMP_SCHEMA",
		"PG_TRY_ADVISORY_LOCK", "PG_TRY_ADVISORY_LOCK_SHARED",
		"PG_TRY_ADVISORY_XACT_LOCK", "PG_TRY_ADVISORY_XACT_LOCK_SHARED",
		"PG_ADVISORY_UNLOCK", "PG_ADVISORY_UNLOCK_SHARED",
		"JSONB_PATH_EXISTS", "JSONB_PATH_EXISTS_TZ", "JSONB_PATH_MATCH", "JSONB_PATH_MATCH_TZ",
		"BOOLEQ", "BOOLNE", "BOOLLT", "BOOLGT", "BOOLLE", "BOOLGE",
	}
	for _, fn := range boolFuncs {
		for _, name := range []string{fn, "pg_catalog." + fn} {
			got, ok := CatalogFuncReturnType(name, nil)
			if !ok {
				t.Fatalf("%s: expected ok=true", name)
			}
			assertSQLTypeEq(t, name, got, SQLType{Kind: SQLTypeBool})
		}
	}

	voidFuncs := []string{
		"PG_ADVISORY_LOCK", "PG_ADVISORY_LOCK_SHARED",
		"PG_ADVISORY_XACT_LOCK", "PG_ADVISORY_XACT_LOCK_SHARED",
		"PG_ADVISORY_UNLOCK_ALL",
	}
	for _, fn := range voidFuncs {
		got, ok := CatalogFuncReturnType(fn, nil)
		if !ok {
			t.Fatalf("%s: expected ok=true", fn)
		}
		assertSQLTypeEq(t, fn, got, SQLType{Kind: SQLTypeVoid})
	}

	oidFuncs := []string{"PG_MY_TEMP_SCHEMA", "TO_REGTYPE", "TO_REGCLASS", "TO_REGNAMESPACE"}
	for _, fn := range oidFuncs {
		got, ok := CatalogFuncReturnType(fn, []SQLType{{Kind: SQLTypeText}})
		if !ok {
			t.Fatalf("%s: expected ok=true", fn)
		}
		assertSQLTypeEq(t, fn, got, SQLType{Kind: SQLTypeOID})
	}

	// TO_REGROLE accepts text/varchar/char/name/null/untyped only.
	for _, okArg := range []SQLType{
		{Kind: SQLTypeText}, {Kind: SQLTypeVarchar}, {Kind: SQLTypeBPChar},
		{Kind: SQLTypeName}, {Kind: SQLTypeNull}, {Kind: SQLTypeUntypedLiteral},
		{Kind: SQLTypeUntypedParam},
	} {
		got, ok := CatalogFuncReturnType("TO_REGROLE", []SQLType{okArg})
		if !ok {
			t.Fatalf("TO_REGROLE(%s): expected ok=true", okArg)
		}
		assertSQLTypeEq(t, "TO_REGROLE("+okArg.String()+")", got, SQLType{Kind: SQLTypeOID})
	}
	for _, badArg := range []SQLType{{Kind: SQLTypeInt8}, {Kind: SQLTypeBool}, {Kind: SQLTypeOID}, {Kind: SQLTypeUUID}} {
		got, ok := CatalogFuncReturnType("TO_REGROLE", []SQLType{badArg})
		if ok || got.Kind != SQLTypeUnknown {
			t.Fatalf("TO_REGROLE(%s) = (%+v, %v), want (Unknown, false)", badArg, got, ok)
		}
	}
	if got, ok := CatalogFuncReturnType("TO_REGROLE", nil); ok || got.Kind != SQLTypeUnknown {
		t.Fatalf("TO_REGROLE() = (%+v, %v), want (Unknown, false)", got, ok)
	}

	int8Funcs := []string{
		"COUNT", "LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "OCTET_LENGTH",
		"BIT_LENGTH", "STRPOS", "WIDTH_BUCKET", "ASCII", "GCD", "LCM", "DIV",
		"REGEXP_INSTR", "NEXTVAL", "CURRVAL", "LASTVAL", "SETVAL",
		"TXID_CURRENT", "PG_CURRENT_XACT_ID", "PG_BACKEND_PID",
	}
	for _, fn := range int8Funcs {
		got, ok := CatalogFuncReturnType(fn, nil)
		if !ok {
			t.Fatalf("%s: expected ok=true", fn)
		}
		assertSQLTypeEq(t, fn, got, SQLType{Kind: SQLTypeInt8})
	}

	float8Funcs := []string{"AVG", "BM25_SCORE", "VECTOR_DISTANCE", "ROUND", "RANDOM"}
	for _, fn := range float8Funcs {
		got, ok := CatalogFuncReturnType(fn, nil)
		if !ok {
			t.Fatalf("%s: expected ok=true", fn)
		}
		assertSQLTypeEq(t, fn, got, SQLType{Kind: SQLTypeFloat8})
	}

	// MOD
	if got, ok := CatalogFuncReturnType("MOD", []SQLType{{Kind: SQLTypeInt4}, {Kind: SQLTypeInt8}}); !ok {
		t.Fatalf("MOD int: expected ok=true")
	} else {
		assertSQLTypeEq(t, "MOD(int4, int8)", got, SQLType{Kind: SQLTypeInt8})
	}
	if got, ok := CatalogFuncReturnType("MOD", []SQLType{{Kind: SQLTypeInt4}, {Kind: SQLTypeNumeric}}); !ok {
		t.Fatalf("MOD numeric: expected ok=true")
	} else {
		assertSQLTypeEq(t, "MOD(int4, numeric)", got, SQLType{Kind: SQLTypeFloat8})
	}
	if got, ok := CatalogFuncReturnType("MOD", []SQLType{{Kind: SQLTypeFloat4}, {Kind: SQLTypeInt8}}); !ok {
		t.Fatalf("MOD float: expected ok=true")
	} else {
		assertSQLTypeEq(t, "MOD(float4, int8)", got, SQLType{Kind: SQLTypeFloat8})
	}

	// SUM vs ABS overflow rules
	sumInt, ok := CatalogFuncReturnType("SUM", []SQLType{{Kind: SQLTypeInt4}})
	if !ok {
		t.Fatalf("SUM(int4): expected ok=true")
	}
	assertSQLTypeEq(t, "SUM(int4)", sumInt, SQLType{Kind: SQLTypeInt8, MayOverflowInt64: true})

	sumOID, ok := CatalogFuncReturnType("SUM", []SQLType{{Kind: SQLTypeOID}})
	if !ok {
		t.Fatalf("SUM(oid): expected ok=true")
	}
	assertSQLTypeEq(t, "SUM(oid)", sumOID, SQLType{Kind: SQLTypeInt8, MayOverflowInt64: true})

	sumFloat, ok := CatalogFuncReturnType("SUM", []SQLType{{Kind: SQLTypeFloat8}})
	if !ok {
		t.Fatalf("SUM(float8): expected ok=true")
	}
	assertSQLTypeEq(t, "SUM(float8)", sumFloat, SQLType{Kind: SQLTypeFloat8})

	absInt, ok := CatalogFuncReturnType("ABS", []SQLType{{Kind: SQLTypeInt8}})
	if !ok {
		t.Fatalf("ABS(int8): expected ok=true")
	}
	assertSQLTypeEq(t, "ABS(int8)", absInt, SQLType{Kind: SQLTypeInt8, MayOverflowInt64: true})

	absOID, ok := CatalogFuncReturnType("ABS", []SQLType{{Kind: SQLTypeOID}})
	if !ok {
		t.Fatalf("ABS(oid): expected ok=true")
	}
	assertSQLTypeEq(t, "ABS(oid)", absOID, SQLType{Kind: SQLTypeInt8, MayOverflowInt64: false})

	absFloat, ok := CatalogFuncReturnType("ABS", []SQLType{{Kind: SQLTypeFloat8}})
	if !ok {
		t.Fatalf("ABS(float8): expected ok=true")
	}
	assertSQLTypeEq(t, "ABS(float8)", absFloat, SQLType{Kind: SQLTypeFloat8})

	textFuncs := []string{
		"CONCAT", "CONCAT_WS", "QUOTE_IDENT", "QUOTE_LITERAL", "QUOTE_NULLABLE",
		"LEFT", "RIGHT", "LPAD", "RPAD", "REPLACE", "SUBSTR", "SUBSTRING",
		"TRIM", "BTRIM", "LTRIM", "RTRIM", "LOWER", "UPPER", "INITCAP",
		"REPEAT", "REVERSE", "MD5", "FORMAT", "VERSION", "SPLIT_PART", "TIMEOFDAY",
		"CURRENT_DATABASE", "CURRENT_SCHEMA", "CURRENT_USER", "SESSION_USER",
		"GETDATABASEENCODING", "ARRAY_TO_STRING", "PG_GET_INDEXDEF", "PG_GET_VIEWDEF",
		"CURRENT_SETTING", "SET_CONFIG",
		"JSONB_PATH_QUERY", "JSONB_PATH_QUERY_TZ",
		"JSONB_PATH_QUERY_FIRST", "JSONB_PATH_QUERY_FIRST_TZ",
		"JSONB_PATH_QUERY_ARRAY", "JSONB_PATH_QUERY_ARRAY_TZ",
	}
	for _, fn := range textFuncs {
		got, ok := CatalogFuncReturnType(fn, nil)
		if !ok {
			t.Fatalf("%s: expected ok=true", fn)
		}
		assertSQLTypeEq(t, fn, got, SQLType{Kind: SQLTypeText})
	}

	if got, ok := CatalogFuncReturnType("PARSE_IDENT", nil); !ok {
		t.Fatalf("PARSE_IDENT: expected ok=true")
	} else {
		assertSQLTypeEq(t, "PARSE_IDENT", got, SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeText, ArrayDims: 1})
	}
	if got, ok := CatalogFuncReturnType("CURRENT_SCHEMAS", nil); !ok {
		t.Fatalf("CURRENT_SCHEMAS: expected ok=true")
	} else {
		assertSQLTypeEq(t, "CURRENT_SCHEMAS", got, SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeName, ArrayDims: 1})
	}

	// Temporal / UUID / JSONB
	if got, ok := CatalogFuncReturnType("NOW", nil); !ok {
		t.Fatalf("NOW: expected ok=true")
	} else {
		assertSQLTypeEq(t, "NOW", got, SQLType{Kind: SQLTypeTimestamptz})
	}
	if got, ok := CatalogFuncReturnType("CURRENT_TIMESTAMP", nil); !ok {
		t.Fatalf("CURRENT_TIMESTAMP: expected ok=true")
	} else {
		assertSQLTypeEq(t, "CURRENT_TIMESTAMP", got, SQLType{Kind: SQLTypeTimestamptz})
	}
	if got, ok := CatalogFuncReturnType("CURRENT_DATE", nil); !ok {
		t.Fatalf("CURRENT_DATE: expected ok=true")
	} else {
		assertSQLTypeEq(t, "CURRENT_DATE", got, SQLType{Kind: SQLTypeDate})
	}
	for _, fn := range []string{"GEN_RANDOM_UUID", "UUID_GENERATE_V4"} {
		got, ok := CatalogFuncReturnType(fn, nil)
		if !ok {
			t.Fatalf("%s: expected ok=true", fn)
		}
		assertSQLTypeEq(t, fn, got, SQLType{Kind: SQLTypeUUID})
	}
	if got, ok := CatalogFuncReturnType("JSONB_BUILD_OBJECT", nil); !ok {
		t.Fatalf("JSONB_BUILD_OBJECT: expected ok=true")
	} else {
		assertSQLTypeEq(t, "JSONB_BUILD_OBJECT", got, SQLType{Kind: SQLTypeJSONB})
	}

	// Polymorphic: MIN, MAX, ARRAY_AGG, NULLIF, COALESCE, windows
	if got, ok := CatalogFuncReturnType("MIN", []SQLType{{Kind: SQLTypeUUID}}); !ok {
		t.Fatalf("MIN: expected ok=true")
	} else {
		assertSQLTypeEq(t, "MIN(uuid)", got, SQLType{Kind: SQLTypeUUID})
	}
	if got, ok := CatalogFuncReturnType("MAX", []SQLType{{Kind: SQLTypeDate}}); !ok {
		t.Fatalf("MAX: expected ok=true")
	} else {
		assertSQLTypeEq(t, "MAX(date)", got, SQLType{Kind: SQLTypeDate})
	}
	if got, ok := CatalogFuncReturnType("ARRAY_AGG", []SQLType{{Kind: SQLTypeJSONB}}); !ok {
		t.Fatalf("ARRAY_AGG(jsonb): expected ok=true")
	} else {
		assertSQLTypeEq(t, "ARRAY_AGG(jsonb)", got, SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: 1})
	}
	if got, ok := CatalogFuncReturnType("ARRAY_AGG", []SQLType{{Kind: SQLTypeArray, ElemKind: SQLTypeInt4, ArrayDims: 1}}); !ok {
		t.Fatalf("ARRAY_AGG(int4[]): expected ok=true")
	} else {
		assertSQLTypeEq(t, "ARRAY_AGG(int4[])", got, SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeInt4, ArrayDims: 2})
	}
	if got, ok := CatalogFuncReturnType("NULLIF", []SQLType{{Kind: SQLTypeUUID}, {Kind: SQLTypeUntypedLiteral}}); !ok {
		t.Fatalf("NULLIF(uuid, lit): expected ok=true")
	} else {
		assertSQLTypeEq(t, "NULLIF(uuid, lit)", got, SQLType{Kind: SQLTypeUUID})
	}
	if got, ok := CatalogFuncReturnType("NULLIF", []SQLType{{Kind: SQLTypeInt4}, {Kind: SQLTypeInt8}}); !ok {
		t.Fatalf("NULLIF(int4, int8): expected ok=true")
	} else {
		assertSQLTypeEq(t, "NULLIF(int4, int8)", got, SQLType{Kind: SQLTypeInt8})
	}
	if got, ok := CatalogFuncReturnType("COALESCE", nil); ok || got.Kind != SQLTypeUnknown {
		t.Fatalf("COALESCE() = (%+v, %v), want (Unknown, false)", got, ok)
	}
	if got, ok := CatalogFuncReturnType("FIRST_VALUE", []SQLType{{Kind: SQLTypeVarchar}}); !ok {
		t.Fatalf("FIRST_VALUE: expected ok=true")
	} else {
		assertSQLTypeEq(t, "FIRST_VALUE", got, SQLType{Kind: SQLTypeVarchar})
	}
	if got, ok := CatalogFuncReturnType("LAST_VALUE", []SQLType{{Kind: SQLTypeUUID}}); !ok {
		t.Fatalf("LAST_VALUE: expected ok=true")
	} else {
		assertSQLTypeEq(t, "LAST_VALUE", got, SQLType{Kind: SQLTypeUUID})
	}
	if got, ok := CatalogFuncReturnType("NTH_VALUE", []SQLType{{Kind: SQLTypeInt4}, {Kind: SQLTypeInt8}}); !ok {
		t.Fatalf("NTH_VALUE: expected ok=true")
	} else {
		assertSQLTypeEq(t, "NTH_VALUE", got, SQLType{Kind: SQLTypeInt4})
	}
	if got, ok := CatalogFuncReturnType("LAG", []SQLType{{Kind: SQLTypeInt4}}); !ok {
		t.Fatalf("LAG 1-arg: expected ok=true")
	} else {
		assertSQLTypeEq(t, "LAG 1-arg", got, SQLType{Kind: SQLTypeInt4})
	}
	if got, ok := CatalogFuncReturnType("LAG", []SQLType{{Kind: SQLTypeInt4}, {Kind: SQLTypeInt8}, {Kind: SQLTypeInt8}}); !ok {
		t.Fatalf("LAG 3-arg: expected ok=true")
	} else {
		assertSQLTypeEq(t, "LAG 3-arg", got, SQLType{Kind: SQLTypeInt8})
	}
	if got, ok := CatalogFuncReturnType("LEAD", []SQLType{{Kind: SQLTypeVarchar}, {Kind: SQLTypeInt8}, {Kind: SQLTypeUntypedLiteral}}); !ok {
		t.Fatalf("LEAD 3-arg: expected ok=true")
	} else {
		assertSQLTypeEq(t, "LEAD 3-arg", got, SQLType{Kind: SQLTypeVarchar})
	}
	if got, ok := CatalogFuncReturnType("LEAD", []SQLType{{Kind: SQLTypeInt8}, {Kind: SQLTypeInt8}, {Kind: SQLTypeText}}); ok || got.Kind != SQLTypeUnknown {
		t.Fatalf("LEAD incompatible default = (%+v, %v), want (Unknown, false)", got, ok)
	}
	if got, ok := CatalogFuncReturnType("NO_SUCH_FUNC", nil); ok || got.Kind != SQLTypeUnknown {
		t.Fatalf("NO_SUCH_FUNC = (%+v, %v), want (Unknown, false)", got, ok)
	}
}

func TestSQLTypeMergeBranchTypes(t *testing.T) {
	okCases := []struct {
		name string
		in   []SQLType
		want SQLType
	}{
		{"empty", nil, SQLType{Kind: SQLTypeUnknown}},
		{"all null", []SQLType{{Kind: SQLTypeNull}, {Kind: SQLTypeNull}}, SQLType{Kind: SQLTypeNull}},
		{"only untyped literals", []SQLType{{Kind: SQLTypeUntypedLiteral}, {Kind: SQLTypeNull}}, SQLType{Kind: SQLTypeText}},
		{"only untyped params", []SQLType{{Kind: SQLTypeUntypedParam}}, SQLType{Kind: SQLTypeUnknown}},
		{"untyped param + literal", []SQLType{{Kind: SQLTypeUntypedLiteral}, {Kind: SQLTypeUntypedParam}}, SQLType{Kind: SQLTypeUnknown}},
		{"uuid + untyped literal", []SQLType{{Kind: SQLTypeUUID}, {Kind: SQLTypeUntypedLiteral}}, SQLType{Kind: SQLTypeUUID}},
		{"varchar[] + untyped literal", []SQLType{{Kind: SQLTypeArray, ElemKind: SQLTypeVarchar, ArrayDims: 1}, {Kind: SQLTypeUntypedLiteral}}, SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeVarchar, ArrayDims: 1}},
		{"varchar + null + lit preserves varchar", []SQLType{{Kind: SQLTypeVarchar}, {Kind: SQLTypeNull}, {Kind: SQLTypeUntypedLiteral}}, SQLType{Kind: SQLTypeVarchar}},
		{"text + varchar -> text", []SQLType{{Kind: SQLTypeText}, {Kind: SQLTypeVarchar}}, SQLType{Kind: SQLTypeText}},
		{"bpchar + varchar -> text", []SQLType{{Kind: SQLTypeBPChar}, {Kind: SQLTypeVarchar}}, SQLType{Kind: SQLTypeText}},
		{"int2 + int4 -> int4", []SQLType{{Kind: SQLTypeInt2}, {Kind: SQLTypeInt4}}, SQLType{Kind: SQLTypeInt4}},
		{"int4 + int8 -> int8", []SQLType{{Kind: SQLTypeInt4}, {Kind: SQLTypeInt8}}, SQLType{Kind: SQLTypeInt8}},
		{"int8 + numeric -> numeric", []SQLType{{Kind: SQLTypeInt8}, {Kind: SQLTypeNumeric}}, SQLType{Kind: SQLTypeNumeric}},
		{"int8 + float4 -> float8", []SQLType{{Kind: SQLTypeInt8}, {Kind: SQLTypeFloat4}}, SQLType{Kind: SQLTypeFloat8}},
		{"numeric + float8 -> float8", []SQLType{{Kind: SQLTypeNumeric}, {Kind: SQLTypeFloat8}}, SQLType{Kind: SQLTypeFloat8}},
		{"float4 + float8 -> float8", []SQLType{{Kind: SQLTypeFloat4}, {Kind: SQLTypeFloat8}}, SQLType{Kind: SQLTypeFloat8}},
		{"json + jsonb -> jsonb", []SQLType{{Kind: SQLTypeJSON}, {Kind: SQLTypeJSONB}}, SQLType{Kind: SQLTypeJSONB}},
		{"overflow OR across int8", []SQLType{{Kind: SQLTypeInt8, MayOverflowInt64: true}, {Kind: SQLTypeInt8}}, SQLType{Kind: SQLTypeInt8, MayOverflowInt64: true}},
		{"array(null) standalone", []SQLType{{Kind: SQLTypeArray, ElemKind: SQLTypeNull, ArrayDims: 1}}, SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeNull, ArrayDims: 1}},
		{"array(null) + array(jsonb)", []SQLType{{Kind: SQLTypeArray, ElemKind: SQLTypeNull, ArrayDims: 1}, {Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: 1}}, SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: 1}},
		{"array(null, 0) + array(jsonb, 2)", []SQLType{{Kind: SQLTypeArray, ElemKind: SQLTypeNull, ArrayDims: 0}, {Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: 2}}, SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: 2}},
		{"text[] + varchar[] -> text[]", []SQLType{{Kind: SQLTypeArray, ElemKind: SQLTypeText, ArrayDims: 1}, {Kind: SQLTypeArray, ElemKind: SQLTypeVarchar, ArrayDims: 1}}, SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeText, ArrayDims: 1}},
		{"int4[] + int8[] -> int8[]", []SQLType{{Kind: SQLTypeArray, ElemKind: SQLTypeInt4, ArrayDims: 1}, {Kind: SQLTypeArray, ElemKind: SQLTypeInt8, ArrayDims: 1}}, SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeInt8, ArrayDims: 1}},
		{"json[] + jsonb[] -> jsonb[]", []SQLType{{Kind: SQLTypeArray, ElemKind: SQLTypeJSON, ArrayDims: 1}, {Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: 1}}, SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: 1}},
		{"unknown branch collapses to unknown", []SQLType{{Kind: SQLTypeInt8}, {Kind: SQLTypeUnknown}}, SQLType{Kind: SQLTypeUnknown}},
	}
	for _, tc := range okCases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := MergeBranchTypes(tc.in)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			assertSQLTypeEq(t, tc.name, got, tc.want)
		})
	}

	errCases := []struct {
		name string
		in   []SQLType
	}{
		{"array(jsonb) + scalar jsonb", []SQLType{{Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: 1}, {Kind: SQLTypeJSONB}}},
		{"array(text) + scalar int8", []SQLType{{Kind: SQLTypeArray, ElemKind: SQLTypeText, ArrayDims: 1}, {Kind: SQLTypeInt8}}},
		{"array dims mismatch 1 vs 2", []SQLType{{Kind: SQLTypeArray, ElemKind: SQLTypeInt8, ArrayDims: 1}, {Kind: SQLTypeArray, ElemKind: SQLTypeInt8, ArrayDims: 2}}},
		{"array(null,1) + array(int8,2)", []SQLType{{Kind: SQLTypeArray, ElemKind: SQLTypeNull, ArrayDims: 1}, {Kind: SQLTypeArray, ElemKind: SQLTypeInt8, ArrayDims: 2}}},
		{"array(int8) + array(text)", []SQLType{{Kind: SQLTypeArray, ElemKind: SQLTypeInt8, ArrayDims: 1}, {Kind: SQLTypeArray, ElemKind: SQLTypeText, ArrayDims: 1}}},
		{"array(jsonb) + array(text)", []SQLType{{Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: 1}, {Kind: SQLTypeArray, ElemKind: SQLTypeText, ArrayDims: 1}}},
		{"int8 + text", []SQLType{{Kind: SQLTypeInt8}, {Kind: SQLTypeText}}},
		{"uuid + int8", []SQLType{{Kind: SQLTypeUUID}, {Kind: SQLTypeInt8}}},
		{"bool + text", []SQLType{{Kind: SQLTypeBool}, {Kind: SQLTypeText}}},
	}
	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := MergeBranchTypes(tc.in)
			assertSQLState(t, err, "42804")
		})
	}
}

func TestSQLTypeInferExprType(t *testing.T) {
	// Never panics on nil expr / empty scope.
	assertSQLTypeEq(t, "nil expr", InferExprType(nil, ExprTypeScope{}), SQLType{Kind: SQLTypeUnknown})
	assertSQLTypeEq(t, "empty CASE", InferExprType(&CaseExpr{}, ExprTypeScope{}), SQLType{Kind: SQLTypeUnknown})
	assertSQLTypeEq(t, "empty ArrayExpr", InferExprType(&ArrayExpr{}, ExprTypeScope{}), SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeNull, ArrayDims: 1})
	assertSQLTypeEq(t, "empty COALESCE", InferExprType(&FuncExpr{Name: "COALESCE"}, ExprTypeScope{}), SQLType{Kind: SQLTypeUnknown})
	assertSQLTypeEq(t, "nil WindowExpr.Func", InferExprType(&WindowExpr{}, ExprTypeScope{}), SQLType{Kind: SQLTypeUnknown})
	assertSQLTypeEq(t, "out-of-range param", InferExprType(&ParamExpr{Index: 99}, ExprTypeScope{}), SQLType{Kind: SQLTypeUntypedParam})
	assertSQLTypeEq(t, "negative param", InferExprType(&ParamExpr{Index: -1}, ExprTypeScope{}), SQLType{Kind: SQLTypeUntypedParam})

	scope := ExprTypeScope{
		LookupIdent: func(id *IdentExpr) (SQLType, bool) {
			switch id.Path() {
			case "u":
				return SQLType{Kind: SQLTypeUUID}, true
			case "o":
				return SQLType{Kind: SQLTypeOID}, true
			case "i":
				return SQLType{Kind: SQLTypeInt4}, true
			case "j":
				return SQLType{Kind: SQLTypeJSONB}, true
			case "arr1d":
				return SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeText, ArrayDims: 1}, true
			case "arr2d":
				return SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeInt4, ArrayDims: 2}, true
			default:
				return SQLType{}, false
			}
		},
		LookupParam: func(idx int) (SQLType, bool) {
			if idx == 0 {
				return SQLType{Kind: SQLTypeUUID}, true
			}
			return SQLType{}, false
		},
		LookupSubquery: func(s *SelectStmt) (SQLType, bool) {
			if s != nil {
				return SQLType{Kind: SQLTypeInt8}, true
			}
			return SQLType{}, false
		},
	}

	// Literals
	assertSQLTypeEq(t, "null lit", InferExprType(&LiteralExpr{Val: query.NullValue()}, scope), SQLType{Kind: SQLTypeNull})
	assertSQLTypeEq(t, "bool lit", InferExprType(&LiteralExpr{Val: query.BoolValue(true)}, scope), SQLType{Kind: SQLTypeBool})
	assertSQLTypeEq(t, "int64 lit", InferExprType(&LiteralExpr{Val: query.Int64Value(42)}, scope), SQLType{Kind: SQLTypeInt8})
	assertSQLTypeEq(t, "uint64 safe lit", InferExprType(&LiteralExpr{Val: query.Uint64Value(math.MaxInt64)}, scope), SQLType{Kind: SQLTypeUint64, MayOverflowInt64: false})
	assertSQLTypeEq(t, "uint64 overflow lit", InferExprType(&LiteralExpr{Val: query.Uint64Value(uint64(math.MaxInt64) + 1)}, scope), SQLType{Kind: SQLTypeUint64, MayOverflowInt64: true})
	assertSQLTypeEq(t, "float64 lit", InferExprType(&LiteralExpr{Val: query.Float64Value(3.5)}, scope), SQLType{Kind: SQLTypeFloat8})
	assertSQLTypeEq(t, "string lit untyped", InferExprType(&LiteralExpr{Val: query.StringValue("abc")}, scope), SQLType{Kind: SQLTypeUntypedLiteral})
	assertSQLTypeEq(t, "bytes lit", InferExprType(&LiteralExpr{Val: query.BytesValue([]byte{1, 2})}, scope), SQLType{Kind: SQLTypeBytea})

	// Known typed param must never downgrade to UntypedParam.
	assertSQLTypeEq(t, "typed param $1", InferExprType(&ParamExpr{Index: 0}, scope), SQLType{Kind: SQLTypeUUID})
	assertSQLTypeEq(t, "untyped param $2", InferExprType(&ParamExpr{Index: 1}, scope), SQLType{Kind: SQLTypeUntypedParam})

	// Binary ops & overflow
	addExpr := &BinaryExpr{Op: query.OpAdd, Left: &LiteralExpr{Val: query.Int64Value(1)}, Right: &LiteralExpr{Val: query.Int64Value(0)}}
	assertSQLTypeEq(t, "1+0", InferExprType(addExpr, scope), SQLType{Kind: SQLTypeInt8, MayOverflowInt64: true})
	assertSQLTypeEq(t, "1-0", InferExprType(&BinaryExpr{Op: query.OpSub, Left: &LiteralExpr{Val: query.Int64Value(1)}, Right: &LiteralExpr{Val: query.Int64Value(0)}}, scope), SQLType{Kind: SQLTypeInt8, MayOverflowInt64: true})
	assertSQLTypeEq(t, "2*3", InferExprType(&BinaryExpr{Op: query.OpMul, Left: &LiteralExpr{Val: query.Int64Value(2)}, Right: &LiteralExpr{Val: query.Int64Value(3)}}, scope), SQLType{Kind: SQLTypeInt8, MayOverflowInt64: true})
	assertSQLTypeEq(t, "1+0.5", InferExprType(&BinaryExpr{Op: query.OpAdd, Left: &LiteralExpr{Val: query.Int64Value(1)}, Right: &LiteralExpr{Val: query.Float64Value(0.5)}}, scope), SQLType{Kind: SQLTypeFloat8})
	assertSQLTypeEq(t, "COALESCE(1+0, 0)", InferExprType(&FuncExpr{Name: "COALESCE", Args: []Expr{addExpr, &LiteralExpr{Val: query.Int64Value(0)}}}, scope), SQLType{Kind: SQLTypeInt8, MayOverflowInt64: true})
	assertSQLTypeEq(t, "1/2", InferExprType(&BinaryExpr{Op: query.OpDiv, Left: &LiteralExpr{Val: query.Int64Value(1)}, Right: &LiteralExpr{Val: query.Int64Value(2)}}, scope), SQLType{Kind: SQLTypeFloat8})
	assertSQLTypeEq(t, "1%2", InferExprType(&BinaryExpr{Op: query.OpMod, Left: &LiteralExpr{Val: query.Int64Value(1)}, Right: &LiteralExpr{Val: query.Int64Value(2)}}, scope), SQLType{Kind: SQLTypeInt8})
	assertSQLTypeEq(t, "a||b", InferExprType(&BinaryExpr{Op: query.OpConcat, Left: &LiteralExpr{Val: query.StringValue("a")}, Right: &LiteralExpr{Val: query.StringValue("b")}}, scope), SQLType{Kind: SQLTypeText})
	assertSQLTypeEq(t, "1=2", InferExprType(&BinaryExpr{Op: query.OpEq, Left: &LiteralExpr{Val: query.Int64Value(1)}, Right: &LiteralExpr{Val: query.Int64Value(2)}}, scope), SQLType{Kind: SQLTypeBool})
	assertSQLTypeEq(t, "1&2", InferExprType(&BinaryExpr{Op: query.OpBitAnd, Left: &LiteralExpr{Val: query.Int64Value(1)}, Right: &LiteralExpr{Val: query.Int64Value(2)}}, scope), SQLType{Kind: SQLTypeInt8})

	// Unary ops
	assertSQLTypeEq(t, "-i", InferExprType(&UnaryExpr{Op: query.OpNeg, Child: &IdentExpr{Parts: []string{"i"}}}, scope), SQLType{Kind: SQLTypeInt8, MayOverflowInt64: true})
	assertSQLTypeEq(t, "-o", InferExprType(&UnaryExpr{Op: query.OpNeg, Child: &IdentExpr{Parts: []string{"o"}}}, scope), SQLType{Kind: SQLTypeInt8, MayOverflowInt64: false})
	assertSQLTypeEq(t, "~i", InferExprType(&UnaryExpr{Op: query.OpBitNot, Child: &IdentExpr{Parts: []string{"i"}}}, scope), SQLType{Kind: SQLTypeInt8})
	assertSQLTypeEq(t, "NOT true", InferExprType(&UnaryExpr{Op: query.OpNot, Child: &LiteralExpr{Val: query.BoolValue(true)}}, scope), SQLType{Kind: SQLTypeBool})
	assertSQLTypeEq(t, "IS NULL", InferExprType(&UnaryExpr{Op: query.OpIsNull, Child: &IdentExpr{Parts: []string{"i"}}}, scope), SQLType{Kind: SQLTypeBool})

	// Predicate nodes
	assertSQLTypeEq(t, "InExpr", InferExprType(&InExpr{}, scope), SQLType{Kind: SQLTypeBool})
	assertSQLTypeEq(t, "InSubqueryExpr", InferExprType(&InSubqueryExpr{}, scope), SQLType{Kind: SQLTypeBool})
	assertSQLTypeEq(t, "BetweenExpr", InferExprType(&BetweenExpr{}, scope), SQLType{Kind: SQLTypeBool})
	assertSQLTypeEq(t, "LikeExpr", InferExprType(&LikeExpr{}, scope), SQLType{Kind: SQLTypeBool})
	assertSQLTypeEq(t, "ExistsExpr", InferExprType(&ExistsExpr{}, scope), SQLType{Kind: SQLTypeBool})

	// JSONPathExpr
	assertSQLTypeEq(t, "j->>'a'", InferExprType(&JSONPathExpr{Target: &IdentExpr{Parts: []string{"j"}}, Path: []string{"a"}, AsText: true}, scope), SQLType{Kind: SQLTypeText})
	assertSQLTypeEq(t, "j->'a'", InferExprType(&JSONPathExpr{Target: &IdentExpr{Parts: []string{"j"}}, Path: []string{"a"}, AsText: false}, scope), SQLType{Kind: SQLTypeUnknown})

	// SubscriptExpr on 1D, 2D, and non-array
	assertSQLTypeEq(t, "arr1d[1]", InferExprType(&SubscriptExpr{Target: &IdentExpr{Parts: []string{"arr1d"}}, Index: &LiteralExpr{Val: query.Int64Value(1)}}, scope), SQLType{Kind: SQLTypeText})
	assertSQLTypeEq(t, "arr2d[1]", InferExprType(&SubscriptExpr{Target: &IdentExpr{Parts: []string{"arr2d"}}, Index: &LiteralExpr{Val: query.Int64Value(1)}}, scope), SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeInt4, ArrayDims: 1})
	assertSQLTypeEq(t, "j['k'] via SubscriptExpr", InferExprType(&SubscriptExpr{Target: &IdentExpr{Parts: []string{"j"}}, Index: &LiteralExpr{Val: query.StringValue("k")}}, scope), SQLType{Kind: SQLTypeUnknown})
	assertSQLTypeEq(t, "out-of-range subscript", InferExprType(&SubscriptExpr{Target: &IdentExpr{Parts: []string{"arr1d"}}, Index: &LiteralExpr{Val: query.Int64Value(999)}}, scope), SQLType{Kind: SQLTypeText})

	// ArrayExpr
	assertSQLTypeEq(t, "ARRAY['a','b']", InferExprType(&ArrayExpr{Elements: []Expr{
		&LiteralExpr{Val: query.StringValue("a")},
		&LiteralExpr{Val: query.StringValue("b")},
	}}, scope), SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeText, ArrayDims: 1})
	assertSQLTypeEq(t, "ARRAY[ARRAY[1], ARRAY[2]]", InferExprType(&ArrayExpr{Elements: []Expr{
		&ArrayExpr{Elements: []Expr{&LiteralExpr{Val: query.Int64Value(1)}}},
		&ArrayExpr{Elements: []Expr{&LiteralExpr{Val: query.Int64Value(2)}}},
	}}, scope), SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeInt8, ArrayDims: 2})
	assertSQLTypeEq(t, "ARRAY[jsonb_build_object(), NULL]", InferExprType(&ArrayExpr{Elements: []Expr{
		&FuncExpr{Name: "JSONB_BUILD_OBJECT"},
		&LiteralExpr{Val: query.NullValue()},
	}}, scope), SQLType{Kind: SQLTypeArray, ElemKind: SQLTypeJSONB, ArrayDims: 1})
	assertSQLTypeEq(t, "ARRAY[ARRAY[1], 2] ragged", InferExprType(&ArrayExpr{Elements: []Expr{
		&ArrayExpr{Elements: []Expr{&LiteralExpr{Val: query.Int64Value(1)}}},
		&LiteralExpr{Val: query.Int64Value(2)},
	}}, scope), SQLType{Kind: SQLTypeUnknown})

	// CaseExpr (searched & simple)
	assertSQLTypeEq(t, "CASE UUID + lit", InferExprType(&CaseExpr{
		Whens: []CaseWhen{{Cond: &LiteralExpr{Val: query.BoolValue(true)}, Result: &IdentExpr{Parts: []string{"u"}}}},
		Else:  &LiteralExpr{Val: query.StringValue("00000000-0000-0000-0000-000000000000")},
	}, scope), SQLType{Kind: SQLTypeUUID})
	assertSQLTypeEq(t, "CASE mismatch", InferExprType(&CaseExpr{
		Whens: []CaseWhen{{Cond: &LiteralExpr{Val: query.BoolValue(true)}, Result: &IdentExpr{Parts: []string{"i"}}}},
		Else:  &CastExpr{Expr: &LiteralExpr{Val: query.StringValue("x")}, TargetType: "TEXT"},
	}, scope), SQLType{Kind: SQLTypeUnknown})

	// CastExpr, FuncExpr, WindowExpr, SubqueryExpr
	assertSQLTypeEq(t, "CastExpr", InferExprType(&CastExpr{Expr: &LiteralExpr{Val: query.StringValue("1")}, TargetType: "pg_catalog.int4"}, scope), SQLType{Kind: SQLTypeInt4})
	assertSQLTypeEq(t, "COUNT(*)", InferExprType(&FuncExpr{Name: "COUNT", Star: true}, scope), SQLType{Kind: SQLTypeInt8})
	assertSQLTypeEq(t, "SUM(o)", InferExprType(&FuncExpr{Name: "SUM", Args: []Expr{&IdentExpr{Parts: []string{"o"}}}}, scope), SQLType{Kind: SQLTypeInt8, MayOverflowInt64: true})
	assertSQLTypeEq(t, "ABS(o)", InferExprType(&FuncExpr{Name: "ABS", Args: []Expr{&IdentExpr{Parts: []string{"o"}}}}, scope), SQLType{Kind: SQLTypeInt8, MayOverflowInt64: false})
	assertSQLTypeEq(t, "WindowExpr NTH_VALUE", InferExprType(&WindowExpr{Func: &FuncExpr{Name: "NTH_VALUE", Args: []Expr{&IdentExpr{Parts: []string{"i"}}, &LiteralExpr{Val: query.Int64Value(2)}}}}, scope), SQLType{Kind: SQLTypeInt4})
	assertSQLTypeEq(t, "SubqueryExpr", InferExprType(&SubqueryExpr{Query: &SelectStmt{}}, scope), SQLType{Kind: SQLTypeInt8})

	// MayOverflowInt64 propagates through ARRAY[...], nested arrays, ARRAY_AGG, and subscripting.
	overflowAdd := &BinaryExpr{Op: query.OpAdd, Left: &LiteralExpr{Val: query.Int64Value(math.MaxInt64)}, Right: &LiteralExpr{Val: query.Int64Value(1)}}
	arrOverflow := InferExprType(&ArrayExpr{Elements: []Expr{overflowAdd}}, scope)
	if arrOverflow.Kind != SQLTypeArray || arrOverflow.ElemKind != SQLTypeInt8 || arrOverflow.ArrayDims != 1 || !arrOverflow.MayOverflowInt64 {
		t.Fatalf("ARRAY[MaxInt64+1] = %+v, want int8[] MayOverflowInt64=true", arrOverflow)
	}
	nestedArrOverflow := InferExprType(&ArrayExpr{Elements: []Expr{&ArrayExpr{Elements: []Expr{overflowAdd}}}}, scope)
	if nestedArrOverflow.Kind != SQLTypeArray || nestedArrOverflow.ElemKind != SQLTypeInt8 || nestedArrOverflow.ArrayDims != 2 || !nestedArrOverflow.MayOverflowInt64 {
		t.Fatalf("ARRAY[ARRAY[MaxInt64+1]] = %+v, want int8[][] MayOverflowInt64=true", nestedArrOverflow)
	}
	subOverflow := InferExprType(&SubscriptExpr{Target: &ArrayExpr{Elements: []Expr{overflowAdd}}, Index: &LiteralExpr{Val: query.Int64Value(1)}}, scope)
	if subOverflow.Kind != SQLTypeInt8 || !subOverflow.MayOverflowInt64 {
		t.Fatalf("(ARRAY[MaxInt64+1])[1] = %+v, want int8 MayOverflowInt64=true", subOverflow)
	}
	aggOverflow, ok := CatalogFuncReturnType("ARRAY_AGG", []SQLType{{Kind: SQLTypeInt8, MayOverflowInt64: true}})
	if !ok || aggOverflow.Kind != SQLTypeArray || aggOverflow.ElemKind != SQLTypeInt8 || !aggOverflow.MayOverflowInt64 {
		t.Fatalf("ARRAY_AGG(overflow int8) = (%+v, %v), want int8[] MayOverflowInt64=true", aggOverflow, ok)
	}
	u64ArrOverflow := InferExprType(&LiteralExpr{Val: query.ArrayValue([]query.Value{query.Uint64Value(math.MaxInt64 + 1)})}, scope)
	if u64ArrOverflow.Kind != SQLTypeArray || u64ArrOverflow.ElemKind != SQLTypeUint64 || !u64ArrOverflow.MayOverflowInt64 {
		t.Fatalf("literal uint64[] overflow = %+v, want uint64[] MayOverflowInt64=true", u64ArrOverflow)
	}
}
