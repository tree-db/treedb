package sql

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"treedb.dev/collections"
	"treedb.dev/query"
)

type sessionParamLookupCtxKey struct{}
type sessionParamSetterCtxKey struct{}
type implicitBatchCtxKey struct{}

// WithImplicitBatch marks ctx as executing inside a multi-statement simple-query
// implicit batch so set_config('search_path', ..., true) applies for the batch
// even before a storage transaction is opened.
func WithImplicitBatch(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, implicitBatchCtxKey{}, true)
}

// ImplicitBatchFromContext reports whether ctx is executing inside an implicit
// multi-statement simple-query batch.
func ImplicitBatchFromContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(implicitBatchCtxKey{}).(bool)
	return v
}

// WithSessionParamLookup attaches a connection-scoped GUC/setting lookup
// callback (e.g. from pgwire's active session state) to ctx so SQL
// current_setting() reflects live SET changes.
func WithSessionParamLookup(ctx context.Context, fn func(string) (string, bool)) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, sessionParamLookupCtxKey{}, fn)
}

// SessionParamLookupFromContext returns the connection-scoped GUC lookup
// callback attached via WithSessionParamLookup, or nil if unset.
func SessionParamLookupFromContext(ctx context.Context) func(string) (string, bool) {
	if ctx == nil {
		return nil
	}
	fn, _ := ctx.Value(sessionParamLookupCtxKey{}).(func(string) (string, bool))
	return fn
}

// WithSessionParamSetter attaches a connection-scoped GUC/setting mutation
// callback (e.g. from pgwire's active session state) to ctx so SQL
// set_config(name, value, is_local) updates or resets live session settings.
func WithSessionParamSetter(ctx context.Context, fn func(name, value string, isLocal, reset bool) (string, error)) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, sessionParamSetterCtxKey{}, fn)
}

// SessionParamSetterFromContext returns the connection-scoped GUC mutation
// callback attached via WithSessionParamSetter, or nil if unset.
func SessionParamSetterFromContext(ctx context.Context) func(name, value string, isLocal, reset bool) (string, error) {
	if ctx == nil {
		return nil
	}
	fn, _ := ctx.Value(sessionParamSetterCtxKey{}).(func(name, value string, isLocal, reset bool) (string, error))
	return fn
}

// lowerPGCatalogFunc lowers PostgreSQL catalog and introspection scalar
// functions to query.CallCustom expressions. It returns (nil, false, nil) if
// name is not handled here.
func lowerPGCatalogFunc(fn *FuncExpr, args []*query.Expr, sessionLookup func(string) (string, bool), ctx context.Context, lookupCol sqlColTypeLookup, isJSONArrCol ...func(*IdentExpr) bool) (*query.Expr, bool, error) {
	upper := strings.ToUpper(strings.TrimSpace(fn.Name))
	switch upper {
	case "PG_GET_VIEWDEF":
		if len(args) < 1 || len(args) > 2 {
			return nil, true, schemaErr("42883", "pg_get_viewdef expects one or two arguments")
		}
		if err := checkViewSignature(fn.Args); err != nil {
			return nil, true, err
		}
		cast, ok := fn.Args[0].(*CastExpr)
		regclass := ok && strings.EqualFold(cast.TargetType, "REGCLASS")
		return query.CallCustom(upper, func(v []query.Value) (query.Value, error) { return pgViewDef(ctx, v, regclass) }, args...), true, nil
	case "PG_TABLE_IS_VISIBLE":
		if len(args) != 1 {
			return nil, true, fmt.Errorf("%w: PG_TABLE_IS_VISIBLE requires 1 argument", ErrSyntax)
		}
		return query.CallCustom(upper, evalPGTableIsVisible, args...), true, nil

	case "PG_MY_TEMP_SCHEMA", "PG_CATALOG.PG_MY_TEMP_SCHEMA":
		if fn.Star || len(args) != 0 {
			return nil, true, schemaErr("42883", "pg_my_temp_schema() requires 0 arguments")
		}
		return query.CallCustom(upper, evalPGMyTempSchema, args...), true, nil

	case "PG_IS_OTHER_TEMP_SCHEMA", "PG_CATALOG.PG_IS_OTHER_TEMP_SCHEMA":
		if len(args) != 1 {
			return nil, true, schemaErr("42883", "pg_is_other_temp_schema(oid) requires 1 argument")
		}
		return query.CallCustom(upper, evalPGIsOtherTempSchema, args...), true, nil

	case "CURRENT_SCHEMAS":
		if len(args) != 1 {
			return nil, true, fmt.Errorf("%w: CURRENT_SCHEMAS requires 1 argument", ErrSyntax)
		}
		return query.CallCustom(upper, evalCurrentSchemas, args...), true, nil

	case "PARSE_IDENT", "PG_CATALOG.PARSE_IDENT":
		if len(args) < 1 || len(args) > 2 {
			return nil, true, fmt.Errorf("%w: PARSE_IDENT requires 1 or 2 arguments", ErrSyntax)
		}
		return query.CallCustom(upper, evalParseIdent, args...), true, nil

	case "FORMAT_TYPE":
		if len(args) != 2 {
			return nil, true, fmt.Errorf("%w: FORMAT_TYPE requires 2 arguments", ErrSyntax)
		}
		return query.CallCustom(upper, evalFormatType, args...), true, nil

	case "PG_GET_INDEXDEF", "PG_CATALOG.PG_GET_INDEXDEF":
		if len(args) != 1 && len(args) != 3 {
			return nil, true, fmt.Errorf("%w: PG_GET_INDEXDEF requires 1 or 3 arguments", ErrSyntax)
		}
		return query.CallCustom(upper, newPGGetIndexDefFunc(ctx), args...), true, nil

	case "PG_GET_EXPR":
		if len(args) < 2 || len(args) > 3 {
			return nil, true, fmt.Errorf("%w: PG_GET_EXPR requires 2 or 3 arguments", ErrSyntax)
		}
		return query.CallCustom(upper, evalPGGetExpr, args...), true, nil

	case "PG_ENCODING_TO_CHAR":
		if len(args) != 1 {
			return nil, true, fmt.Errorf("%w: PG_ENCODING_TO_CHAR requires 1 argument", ErrSyntax)
		}
		return query.CallCustom(upper, evalPGEncodingToChar, args...), true, nil

	case "TO_REGTYPE":
		if len(args) != 1 {
			return nil, true, fmt.Errorf("%w: TO_REGTYPE requires 1 argument", ErrSyntax)
		}
		return query.CallCustom(upper, evalToRegType, args...), true, nil

	case "TO_REGROLE", "PG_CATALOG.TO_REGROLE":
		if len(args) != 1 {
			return nil, true, schemaErr("42883", "to_regrole(text) requires 1 argument")
		}
		return query.CallCustom(upper, func(v []query.Value) (query.Value, error) {
			return evalToRegRole(ctx, v)
		}, args...), true, nil

	case "TO_REGCLASS", "PG_CATALOG.TO_REGCLASS":
		if len(args) != 1 {
			return nil, true, schemaErr("42883", "to_regclass(text) requires 1 argument")
		}
		return query.CallCustom(upper, func(v []query.Value) (query.Value, error) {
			return evalToRegClass(ctx, sessionLookup, v)
		}, args...), true, nil

	case "TO_REGNAMESPACE", "PG_CATALOG.TO_REGNAMESPACE":
		if len(args) != 1 {
			return nil, true, schemaErr("42883", "to_regnamespace(text) requires 1 argument")
		}
		return query.CallCustom(upper, func(v []query.Value) (query.Value, error) {
			return evalToRegNamespace(ctx, v)
		}, args...), true, nil

	case "SET_CONFIG", "PG_CATALOG.SET_CONFIG":
		if len(args) != 3 {
			return nil, true, schemaErr("42883", "set_config(text, text, boolean) requires 3 arguments")
		}
		return query.CallCustom(upper, func(v []query.Value) (query.Value, error) {
			return evalSetConfig(ctx, v)
		}, args...), true, nil

	case "JSONB_BUILD_OBJECT", "PG_CATALOG.JSONB_BUILD_OBJECT":
		if len(args)%2 != 0 {
			return nil, true, schemaErr("22023", "argument list must have even number of elements")
		}
		var jsonArrFn func(*IdentExpr) bool
		if len(isJSONArrCol) > 0 {
			jsonArrFn = isJSONArrCol[0]
		}
		shapes := make([]jsonbValueShape, len(args)/2)
		for i := 1; i < len(fn.Args); i += 2 {
			shapes[i/2] = classifyJSONBValueShape(fn.Args[i], lookupCol, jsonArrFn)
		}
		var maxBytes int64
		if conn := catalogConn(ctx); conn != nil {
			maxBytes = conn.effectiveQueryOptsWithCtx(ctx).MaxMemoryBytes
		} else {
			maxBytes = effectiveMaxMemBytesFromCtx(ctx, query.DefaultMaxMemoryBytes)
		}
		if maxBytes <= 0 {
			maxBytes = query.DefaultMaxMemoryBytes
		}
		return query.CallCustom(upper, func(v []query.Value) (query.Value, error) {
			return evalJSONBBuildObjectShaped(v, shapes, maxBytes)
		}, args...), true, nil

	case "CURRENT_SETTING", "PG_CATALOG.CURRENT_SETTING":
		if len(args) < 1 || len(args) > 2 {
			return nil, true, fmt.Errorf("%w: CURRENT_SETTING requires 1 or 2 arguments", ErrSyntax)
		}
		fn := evalCurrentSetting
		if sessionLookup != nil {
			fn = func(evalArgs []query.Value) (query.Value, error) {
				return evalCurrentSettingWithLookup(evalArgs, sessionLookup)
			}
		}
		return query.CallCustom(upper, fn, args...), true, nil

	default:
		if qe, ok, err := lowerPGAdvisoryLockFunc(upper, args, ctx); ok {
			return qe, true, err
		}
		return lowerPGSeqFunc(upper, args, sessionLookup)
	}
}

func pgCatalogArgAsInt64(v query.Value, typeName string) (int64, error) {
	switch v.Kind {
	case query.KindInt64:
		return v.I64, nil
	case query.KindUint64:
		if v.U64 > math.MaxInt64 {
			return 0, fmt.Errorf("value %d out of range for type %s", v.U64, typeName)
		}
		return int64(v.U64), nil
	case query.KindString:
		s := strings.TrimSpace(v.AsString())
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid input syntax for type %s: %q", typeName, v.AsString())
		}
		return n, nil
	default:
		return 0, fmt.Errorf("invalid input syntax for type %s: got %s", typeName, v.Kind)
	}
}

func pgCatalogArgAsBool(v query.Value) (bool, error) {
	switch v.Kind {
	case query.KindBool:
		return v.Bool, nil
	case query.KindString:
		b, ok := query.ParsePGBool(v.AsString())
		if !ok {
			return false, fmt.Errorf("invalid input syntax for type boolean: %q", v.AsString())
		}
		return b, nil
	default:
		return false, fmt.Errorf("invalid input syntax for type boolean: got %s", v.Kind)
	}
}

func evalPGTableIsVisible(args []query.Value) (query.Value, error) {
	if len(args) != 1 {
		return query.Value{}, fmt.Errorf("%w: PG_TABLE_IS_VISIBLE requires 1 argument", ErrSyntax)
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	if _, err := pgCatalogArgAsInt64(args[0], "oid"); err != nil {
		return query.Value{}, err
	}
	return query.BoolValue(true), nil
}

func evalCurrentSchemas(args []query.Value) (query.Value, error) {
	if len(args) != 1 {
		return query.Value{}, fmt.Errorf("%w: CURRENT_SCHEMAS requires 1 argument", ErrSyntax)
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	includeImplicit, err := pgCatalogArgAsBool(args[0])
	if err != nil {
		return query.Value{}, err
	}
	if includeImplicit {
		return query.ArrayValue([]query.Value{
			query.StringValue("pg_catalog"),
			query.StringValue("public"),
		}), nil
	}
	return query.ArrayValue([]query.Value{
		query.StringValue("public"),
	}), nil
}

func evalFormatType(args []query.Value) (query.Value, error) {
	if len(args) != 2 {
		return query.Value{}, fmt.Errorf("%w: FORMAT_TYPE requires 2 arguments", ErrSyntax)
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	typeOID, err := pgCatalogArgAsInt64(args[0], "oid")
	if err != nil {
		return query.Value{}, err
	}
	typemod := int64(-1)
	if !args[1].IsNullOrMissing() {
		typemod, err = pgCatalogArgAsInt64(args[1], "integer")
		if err != nil {
			return query.Value{}, err
		}
	}
	return query.StringValue(formatPGType(typeOID, typemod)), nil
}

// formatPGType formats a PostgreSQL builtin type OID and typemod following
// PostgreSQL's format_type(type_oid, typemod) conventions.
func formatPGType(typeOID, typemod int64) string {
	return query.FormatPGType(typeOID, typemod)
}

func evalPGGetExpr(args []query.Value) (query.Value, error) {
	if len(args) < 2 || len(args) > 3 {
		return query.Value{}, fmt.Errorf("%w: PG_GET_EXPR requires 2 or 3 arguments", ErrSyntax)
	}
	// Safe compatibility stub for pg_attrdef.adbin / pg_index.indexprs used by
	// psql \d and ORM schema reflection (SQLAlchemy/Prisma/GORM).
	return query.NullValue(), nil
}

func evalPGEncodingToChar(args []query.Value) (query.Value, error) {
	if len(args) != 1 {
		return query.Value{}, fmt.Errorf("%w: PG_ENCODING_TO_CHAR requires 1 argument", ErrSyntax)
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	if _, err := pgCatalogArgAsInt64(args[0], "integer"); err != nil {
		return query.Value{}, err
	}
	return query.StringValue("UTF8"), nil
}

var pgDefaultSettings = map[string]string{
	"server_version":                "17.0",
	"server_version_num":            "170000",
	"server_encoding":               "UTF8",
	"client_encoding":               "UTF8",
	"standard_conforming_strings":   "on",
	"timezone":                      "UTC",
	"search_path":                   `"$user", public`,
	"transaction_isolation":         "repeatable read",
	"default_transaction_isolation": "repeatable read",
	"transaction_read_only":         "off",
	"default_transaction_read_only": "off",
	"datestyle":                     "ISO, MDY",
	"integer_datetimes":             "on",
	"is_superuser":                  "on",
	"intervalstyle":                 "postgres",
	"max_identifier_length":         "63",
	"application_name":              "",
	"default_tablespace":            "",
	"treedb.aggregate_metadata":     "auto",
	"bytea_output":                  "hex",
	"lc_ctype":                      "C.UTF-8",
	"lc_collate":                    "C.UTF-8",
}

func evalCurrentSetting(args []query.Value) (query.Value, error) {
	return evalCurrentSettingWithLookup(args, nil)
}

func evalCurrentSettingWithLookup(args []query.Value, sessionLookup func(string) (string, bool)) (query.Value, error) {
	if len(args) < 1 || len(args) > 2 {
		return query.Value{}, fmt.Errorf("%w: CURRENT_SETTING requires 1 or 2 arguments", ErrSyntax)
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	if args[0].Kind != query.KindString {
		return query.Value{}, fmt.Errorf("invalid configuration parameter name type: %s", args[0].Kind)
	}
	missingOK := false
	if len(args) == 2 {
		if args[1].IsNullOrMissing() {
			return query.NullValue(), nil
		}
		var err error
		missingOK, err = pgCatalogArgAsBool(args[1])
		if err != nil {
			return query.Value{}, err
		}
	}
	rawName := args[0].AsString()
	key := strings.ToLower(strings.TrimSpace(rawName))
	if sessionLookup != nil {
		if val, ok := sessionLookup(key); ok {
			return query.StringValue(val), nil
		}
	}
	if val, ok := pgDefaultSettings[key]; ok {
		return query.StringValue(val), nil
	}
	if missingOK {
		return query.NullValue(), nil
	}
	return query.Value{}, fmt.Errorf("unrecognized configuration parameter %q", rawName)
}

func evalToRegType(args []query.Value) (query.Value, error) {
	if len(args) != 1 {
		return query.Value{}, fmt.Errorf("%w: TO_REGTYPE requires 1 argument", ErrSyntax)
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	raw := strings.ToLower(strings.TrimSpace(args[0].AsString()))
	raw = strings.TrimPrefix(raw, "pg_catalog.")
	raw = strings.TrimPrefix(raw, "public.")
	raw = strings.Trim(raw, `"`)
	switch raw {
	case "bool", "boolean":
		return query.Int64Value(16), nil
	case "bytea":
		return query.Int64Value(17), nil
	case "name":
		return query.Int64Value(19), nil
	case "int8", "bigint":
		return query.Int64Value(20), nil
	case "int2", "smallint":
		return query.Int64Value(21), nil
	case "int4", "int", "integer":
		return query.Int64Value(23), nil
	case "text":
		return query.Int64Value(25), nil
	case "oid":
		return query.Int64Value(26), nil
	case "json":
		return query.Int64Value(114), nil
	case "float4", "real":
		return query.Int64Value(700), nil
	case "float8", "double precision":
		return query.Int64Value(701), nil
	case "bpchar", "char", "character":
		return query.Int64Value(1042), nil
	case "varchar", "character varying":
		return query.Int64Value(1043), nil
	case "date":
		return query.Int64Value(1082), nil
	case "timestamp", "timestamp without time zone":
		return query.Int64Value(1114), nil
	case "timestamptz", "timestamp with time zone":
		return query.Int64Value(1184), nil
	case "numeric", "decimal":
		return query.Int64Value(1700), nil
	case "regtype":
		return query.Int64Value(2206), nil
	case "uuid":
		return query.Int64Value(2950), nil
	case "jsonb":
		return query.Int64Value(3802), nil
	default:
		// PostgreSQL to_regtype() returns NULL (not an error) for unknown/uninstalled types (e.g. hstore).
		return query.NullValue(), nil
	}
}

func evalToRegNamespace(ctx context.Context, args []query.Value) (query.Value, error) {
	if len(args) != 1 {
		return query.Value{}, schemaErr("42883", "to_regnamespace(text) requires 1 argument")
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	if args[0].Kind != query.KindString {
		return query.Value{}, fmt.Errorf("%w: invalid input syntax for type regnamespace: got %s", ErrSyntax, args[0].Kind)
	}
	name, ok := parseRegRoleName(args[0].AsString())
	if !ok {
		return query.NullValue(), nil
	}
	switch name {
	case "pg_catalog":
		return query.Int64Value(pgNamespaceCatalogOID), nil
	case "public":
		return query.Int64Value(pgNamespacePublicOID), nil
	case "information_schema":
		return query.Int64Value(pgNamespaceInfoOID), nil
	}
	conn := catalogConn(ctx)
	if conn == nil || conn.connector == nil || conn.connector.mgr == nil {
		return query.NullValue(), nil
	}
	mgr := conn.connector.mgr
	cols, views, err := listCatalogUserCollections(ctx, mgr)
	if err != nil {
		return query.Value{}, err
	}
	allSchemas, _, err := mergeCatalogUserSchemas(mgr, cols, views)
	if err != nil {
		return query.Value{}, err
	}
	oids := buildCatalogOIDAllocator(cols, views)
	for _, s := range allSchemas {
		if s == name {
			return query.Int64Value(oids.get("namespace", s)), nil
		}
	}
	return query.NullValue(), nil
}

func evalToRegClass(ctx context.Context, sessionLookup func(string) (string, bool), args []query.Value) (query.Value, error) {
	if len(args) != 1 {
		return query.Value{}, schemaErr("42883", "to_regclass(text) requires 1 argument")
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	if args[0].Kind != query.KindString {
		return query.Value{}, fmt.Errorf("%w: invalid input syntax for type regclass: got %s", ErrSyntax, args[0].Kind)
	}
	parts, err := parsePGIdentString(args[0].AsString(), true)
	if err != nil || len(parts) == 0 || len(parts) > 2 {
		return query.NullValue(), nil
	}
	var wantSchema, wantRel string
	if len(parts) == 2 {
		wantSchema, wantRel = parts[0], parts[1]
	} else {
		wantRel = parts[0]
	}
	conn := catalogConn(ctx)
	if conn == nil || conn.connector == nil || conn.connector.mgr == nil {
		return query.NullValue(), nil
	}
	cols, views, err := listCatalogUserCollections(ctx, conn.connector.mgr)
	if err != nil {
		return query.Value{}, err
	}
	oids := buildCatalogOIDAllocator(cols, views)
	lookupInSchema := func(schema string) (int64, bool) {
		for _, meta := range cols {
			s, rel := splitCatalogRelationName(meta.Name)
			if s != schema {
				continue
			}
			if rel == wantRel {
				return oids.get("table", meta.Name), true
			}
			if meta.Options.RowSchema != nil {
				for _, c := range meta.Options.RowSchema.Columns {
					if c.PrimaryKey && rel+"_pkey" == wantRel {
						return oids.get("pkey", meta.Name), true
					}
				}
			}
			for _, idx := range meta.Indexes {
				if idx.Name == wantRel {
					return oids.get("index", meta.Name+"."+idx.Name), true
				}
			}
			for _, idx := range meta.TextIndexes {
				if idx.Name == wantRel {
					return oids.get("index", meta.Name+"."+idx.Name), true
				}
			}
			for _, idx := range meta.VectorIndexes {
				if idx.Name == wantRel {
					return oids.get("index", meta.Name+"."+idx.Name), true
				}
			}
		}
		for _, v := range views {
			s, rel := splitCatalogRelationName(v.name)
			if s == schema && rel == wantRel {
				return oids.get("view", v.name), true
			}
		}
		return 0, false
	}
	if wantSchema != "" {
		if oid, ok := lookupInSchema(wantSchema); ok {
			return query.Int64Value(oid), nil
		}
		return query.NullValue(), nil
	}
	searchSchemas := conn.currentSearchPath()
	for _, s := range searchSchemas {
		if oid, ok := lookupInSchema(expandSearchPathEntry(s)); ok {
			return query.Int64Value(oid), nil
		}
	}
	return query.NullValue(), nil
}

func evalSetConfig(ctx context.Context, args []query.Value) (query.Value, error) {
	if len(args) != 3 {
		return query.Value{}, schemaErr("42883", "set_config(text, text, boolean) requires 3 arguments")
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	if args[0].Kind != query.KindString {
		return query.Value{}, fmt.Errorf("invalid configuration parameter name type: %s", args[0].Kind)
	}
	name := strings.ToLower(strings.TrimSpace(args[0].AsString()))
	if name == "" {
		return query.Value{}, schemaErr("42704", "unrecognized configuration parameter \"\"")
	}
	isNull := args[1].IsNullOrMissing()
	var val string
	if !isNull {
		val = args[1].AsString()
	}
	isLocal := false
	if !args[2].IsNullOrMissing() {
		var err error
		isLocal, err = pgCatalogArgAsBool(args[2])
		if err != nil {
			return query.Value{}, err
		}
	}
	if name == "search_path" {
		if conn := catalogConn(ctx); conn != nil {
			stmt, err := parseSetSearchPathValue(val, isNull, isLocal)
			if err != nil {
				return query.Value{}, err
			}
			conn.setSearchPathWithUndo(stmt, ImplicitBatchFromContext(ctx))
			effective := conn.formatSearchPath()
			setterVal := effective
			if !stmt.ResetToDefault {
				setterVal = formatQuotedSearchPath(conn.currentSearchPath())
			}
			if setter := SessionParamSetterFromContext(ctx); setter != nil {
				if _, err := setter(name, setterVal, isLocal, stmt.ResetToDefault); err != nil {
					return query.Value{}, err
				}
			}
			return query.StringValue(effective), nil
		}
	}
	if !isNull {
		switch canonicalSessionParamKey(name) {
		case "max_memory_bytes":
			if _, err := parseMemoryBytesValue(val); err != nil {
				return query.Value{}, err
			}
		case "treedb.aggregate_metadata":
			if _, err := parseAggMetaMode(val); err != nil {
				return query.Value{}, err
			}
		}
	}
	if setter := SessionParamSetterFromContext(ctx); setter != nil {
		resetVal := val
		if isNull {
			resetVal = pgDefaultSettings[name]
		}
		got, err := setter(name, resetVal, isLocal, isNull)
		if err != nil {
			return query.Value{}, err
		}
		if isNull {
			if got != "" {
				return query.StringValue(got), nil
			}
			if defVal, ok := pgDefaultSettings[name]; ok {
				return query.StringValue(defVal), nil
			}
			return query.NullValue(), nil
		}
		return query.StringValue(got), nil
	}
	if conn := catalogConn(ctx); conn != nil {
		if isNull {
			if err := conn.resetConnSessionParam(name, isLocal); err != nil {
				return query.Value{}, err
			}
			if defVal, ok := pgDefaultSettings[name]; ok {
				return query.StringValue(defVal), nil
			}
			return query.NullValue(), nil
		}
		got, err := conn.setConnSessionParam(name, val, isLocal)
		if err != nil {
			return query.Value{}, err
		}
		return query.StringValue(got), nil
	}
	if isNull {
		if defVal, ok := pgDefaultSettings[name]; ok {
			return query.StringValue(defVal), nil
		}
		return query.NullValue(), nil
	}
	return query.StringValue(val), nil
}

func formatQuotedSearchPath(schemas []string) string {
	if len(schemas) == 0 {
		return ""
	}
	parts := make([]string, len(schemas))
	for i, s := range schemas {
		needsQuote := s == "" || s == "$user" || strings.EqualFold(s, "default")
		if !needsQuote {
			for j := 0; j < len(s); j++ {
				ch := s[j]
				if j == 0 {
					if !((ch >= 'a' && ch <= 'z') || ch == '_') {
						needsQuote = true
						break
					}
				} else if !((ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '$') {
					needsQuote = true
					break
				}
			}
		}
		if needsQuote {
			parts[i] = `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
		} else {
			parts[i] = s
		}
	}
	return strings.Join(parts, ", ")
}

func parseSetSearchPathValue(raw string, isNull, isLocal bool) (*SetSearchPathStmt, error) {
	if isNull || strings.EqualFold(strings.TrimSpace(raw), "default") {
		return &SetSearchPathStmt{Local: isLocal, ResetToDefault: true}, nil
	}
	if strings.TrimSpace(raw) == "" {
		return &SetSearchPathStmt{Local: isLocal}, nil
	}
	prefix := "SET search_path TO "
	if isLocal {
		prefix = "SET LOCAL search_path TO "
	}
	stmt, err := Parse(prefix + raw)
	if err != nil {
		return nil, err
	}
	spStmt, ok := stmt.(*SetSearchPathStmt)
	if !ok {
		return nil, schemaErr("22023", "invalid value for parameter %q: %q", "search_path", raw)
	}
	return spStmt, nil
}

type jsonbValueShape struct {
	isJSON       bool
	isNull       bool
	allJSONElems bool
	elems        []jsonbValueShape
}

func classifyJSONBValueShape(e Expr, lookupCol sqlColTypeLookup, isJSONArrCol func(*IdentExpr) bool) jsonbValueShape {
	if arr, ok := e.(*ArrayExpr); ok {
		elems := make([]jsonbValueShape, len(arr.Elements))
		for i, elem := range arr.Elements {
			elems[i] = classifyJSONBValueShape(elem, lookupCol, isJSONArrCol)
		}
		return jsonbValueShape{elems: elems}
	}
	if isNullLiteralExpr(e) {
		return jsonbValueShape{isNull: true}
	}
	if cs, ok := e.(*CaseExpr); ok {
		var branchShapes []jsonbValueShape
		for _, w := range cs.Whens {
			if isNullLiteralExpr(w.Result) {
				continue
			}
			branchShapes = append(branchShapes, classifyJSONBValueShape(w.Result, lookupCol, isJSONArrCol))
		}
		if cs.Else != nil && !isNullLiteralExpr(cs.Else) {
			branchShapes = append(branchShapes, classifyJSONBValueShape(cs.Else, lookupCol, isJSONArrCol))
		}
		return mergeJSONBValueShapes(branchShapes)
	}
	if sub, ok := e.(*SubscriptExpr); ok {
		ts := classifyJSONBValueShape(sub.Target, lookupCol, isJSONArrCol)
		if ts.allJSONElems {
			return jsonbValueShape{isJSON: true, allJSONElems: true}
		}
		if len(ts.elems) > 0 {
			if lit, ok := sub.Index.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
				idx := int(lit.Val.I64)
				if idx >= 1 && idx <= len(ts.elems) {
					return ts.elems[idx-1]
				}
			}
			if shapeIsAllJSONElems(ts) {
				return jsonbValueShape{isJSON: true, allJSONElems: true}
			}
		}
	}
	if fn, ok := e.(*FuncExpr); ok && strings.EqualFold(fn.Name, "NULLIF") && len(fn.Args) >= 1 {
		return classifyJSONBValueShape(fn.Args[0], lookupCol, isJSONArrCol)
	}
	if fn, ok := e.(*FuncExpr); ok && strings.EqualFold(fn.Name, "ARRAY_AGG") && len(fn.Args) == 1 {
		elemShape := classifyJSONBValueShape(fn.Args[0], lookupCol, isJSONArrCol)
		if elemShape.isJSON || elemShape.allJSONElems || shapeIsAllJSONElems(elemShape) {
			return jsonbValueShape{allJSONElems: true}
		}
		return jsonbValueShape{}
	}
	if fn, ok := e.(*FuncExpr); ok && strings.EqualFold(fn.Name, "COALESCE") {
		var branchShapes []jsonbValueShape
		for _, a := range fn.Args {
			if isNullLiteralExpr(a) {
				continue
			}
			branchShapes = append(branchShapes, classifyJSONBValueShape(a, lookupCol, isJSONArrCol))
		}
		return mergeJSONBValueShapes(branchShapes)
	}
	if c, ok := e.(*CastExpr); ok {
		if elem, isArr := parseArrayColumnTypeName(c.TargetType); isArr && (strings.EqualFold(elem, "JSON") || strings.EqualFold(elem, "JSONB")) {
			return jsonbValueShape{isJSON: true, allJSONElems: true}
		}
	}
	if id, ok := e.(*IdentExpr); ok && lookupCol != nil {
		if typ, isArr, found := lookupCol(id); found && typ == collections.RowColJSON {
			if isArr {
				if isJSONArrCol != nil && isJSONArrCol(id) {
					return jsonbValueShape{allJSONElems: true}
				}
				return jsonbValueShape{}
			}
			return jsonbValueShape{isJSON: true}
		}
	}
	if lookupCol != nil {
		return jsonbValueShape{isJSON: classifySQLJSONBExpr(e, lookupCol) == sqlJSONBYes || isSQLJSONTypedExpr(e)}
	}
	return jsonbValueShape{isJSON: isSQLJSONTypedExpr(e)}
}

func shapeIsAllJSONElems(s jsonbValueShape) bool {
	if s.allJSONElems {
		return true
	}
	if len(s.elems) == 0 {
		return false
	}
	hasJSON := false
	for _, e := range s.elems {
		if e.isNull {
			continue
		}
		if !e.isJSON && !shapeIsAllJSONElems(e) {
			return false
		}
		hasJSON = true
	}
	return hasJSON
}

func shapeIsAllNullElems(s jsonbValueShape) bool {
	if len(s.elems) == 0 {
		return false
	}
	for _, e := range s.elems {
		if !e.isNull && !shapeIsAllNullElems(e) {
			return false
		}
	}
	return true
}

func mergeJSONBValueShapes(shapes []jsonbValueShape) jsonbValueShape {
	hasJSON := false
	hasElems := false
	allElemsJSON := true
	var firstElems jsonbValueShape
	for _, s := range shapes {
		if s.allJSONElems {
			return jsonbValueShape{isJSON: true, allJSONElems: true}
		}
		if s.isJSON {
			hasJSON = true
		}
		if len(s.elems) > 0 {
			if shapeIsAllNullElems(s) {
				continue
			}
			if !hasElems {
				hasElems = true
				firstElems = s
			}
			if !shapeIsAllJSONElems(s) {
				allElemsJSON = false
			}
		}
	}
	if hasElems {
		if allElemsJSON {
			return jsonbValueShape{isJSON: true, allJSONElems: true}
		}
		return firstElems
	}
	return jsonbValueShape{isJSON: hasJSON}
}

func evalJSONBBuildObjectShaped(args []query.Value, shapes []jsonbValueShape, maxBytes int64) (query.Value, error) {
	if maxBytes <= 0 {
		maxBytes = query.DefaultMaxMemoryBytes
	}
	if len(args)%2 != 0 {
		return query.Value{}, schemaErr("22023", "argument list must have even number of elements")
	}
	type jsonbPair struct {
		key   string
		val   query.Value
		shape jsonbValueShape
	}
	pairs := make([]jsonbPair, 0, len(args)/2)
	indexByKey := make(map[string]int, len(args)/2)
	for i := 0; i < len(args); i += 2 {
		k, v := args[i], args[i+1]
		if k.IsNullOrMissing() {
			return query.Value{}, schemaErr("22004", "argument 1: null value not allowed")
		}
		if k.Kind == query.KindArray || k.Kind == query.KindObject {
			return query.Value{}, schemaErr("22023", "key value must be scalar, not array, composite, or json object")
		}
		keyStr := jsonbObjectKeyString(k)
		var shape jsonbValueShape
		if shapes != nil && i/2 < len(shapes) {
			shape = shapes[i/2]
		}
		if idx, exists := indexByKey[keyStr]; exists {
			pairs[idx] = jsonbPair{key: keyStr, val: v, shape: shape}
			continue
		}
		indexByKey[keyStr] = len(pairs)
		pairs = append(pairs, jsonbPair{key: keyStr, val: v, shape: shape})
	}
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, p := range pairs {
		if i > 0 {
			buf.WriteByte(',')
		}
		if err := writeJSONBStringBounded(&buf, p.key, maxBytes); err != nil {
			return query.Value{}, err
		}
		buf.WriteByte(':')
		if err := writeJSONBValueWithShape(&buf, p.val, p.shape, maxBytes); err != nil {
			return query.Value{}, err
		}
		if int64(buf.Len()) > maxBytes {
			return query.Value{}, query.ErrMemoryLimitExceeded
		}
	}
	buf.WriteByte('}')
	if int64(buf.Len()) > maxBytes {
		return query.Value{}, query.ErrMemoryLimitExceeded
	}
	return query.StringValue(buf.String()), nil
}

func writeJSONBValueWithShape(buf *bytes.Buffer, v query.Value, shape jsonbValueShape, maxBytes int64) error {
	if shape.isJSON && !v.IsNullOrMissing() && (v.Kind == query.KindString || v.Kind == query.KindBytes) {
		raw := v.Bytes
		if maxBytes > 0 && (int64(len(raw)) > maxBytes || int64(buf.Len())+int64(len(raw)) > maxBytes) {
			return query.ErrMemoryLimitExceeded
		}
		if json.Valid(raw) {
			if err := json.Compact(buf, raw); err != nil {
				return err
			}
			if maxBytes > 0 && int64(buf.Len()) > maxBytes {
				return query.ErrMemoryLimitExceeded
			}
			return nil
		}
	}
	if (shape.allJSONElems || len(shape.elems) > 0) && v.Kind == query.KindArray {
		buf.WriteByte('[')
		for i, elem := range v.Elems {
			if i > 0 {
				buf.WriteByte(',')
			}
			var es jsonbValueShape
			if shape.allJSONElems {
				es = jsonbValueShape{isJSON: true, allJSONElems: true}
			} else if i < len(shape.elems) {
				es = shape.elems[i]
			}
			if err := writeJSONBValueWithShape(buf, elem, es, maxBytes); err != nil {
				return err
			}
			if int64(buf.Len()) > maxBytes {
				return query.ErrMemoryLimitExceeded
			}
		}
		buf.WriteByte(']')
		return nil
	}
	if err := writeJSONBValue(buf, v, maxBytes); err != nil {
		return err
	}
	if maxBytes > 0 && int64(buf.Len()) > maxBytes {
		return query.ErrMemoryLimitExceeded
	}
	return nil
}

func writeJSONBStringBounded(buf *bytes.Buffer, s string, maxBytes int64) error {
	if maxBytes > 0 && int64(buf.Len())+int64(len(s))+2 > maxBytes {
		return query.ErrMemoryLimitExceeded
	}
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	if maxBytes > 0 && int64(buf.Len())+int64(len(b)) > maxBytes {
		return query.ErrMemoryLimitExceeded
	}
	buf.Write(b)
	return nil
}

func jsonbObjectKeyString(v query.Value) string {
	switch v.Kind {
	case query.KindString:
		return v.AsString()
	case query.KindInt64:
		return strconv.FormatInt(v.I64, 10)
	case query.KindUint64:
		return strconv.FormatUint(v.U64, 10)
	case query.KindFloat64:
		return strconv.FormatFloat(v.F64, 'g', -1, 64)
	case query.KindBool:
		if v.Bool {
			return "true"
		}
		return "false"
	case query.KindBytes:
		return `\x` + hex.EncodeToString(v.Bytes)
	case query.KindDateTime:
		return time.UnixMilli(v.I64).UTC().Format(time.RFC3339Nano)
	case query.KindObjectID:
		return hex.EncodeToString(v.Bytes)
	default:
		return v.AsString()
	}
}

func writeJSONBValue(buf *bytes.Buffer, v query.Value, maxBytes int64) error {
	switch {
	case v.IsNullOrMissing():
		buf.WriteString("null")
		return nil
	case v.Kind == query.KindBool:
		if v.Bool {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
		return nil
	case v.Kind == query.KindInt64:
		buf.WriteString(strconv.FormatInt(v.I64, 10))
		return nil
	case v.Kind == query.KindUint64:
		buf.WriteString(strconv.FormatUint(v.U64, 10))
		return nil
	case v.Kind == query.KindFloat64:
		if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) {
			return schemaErr("22023", "NaN and Infinity are not supported in jsonb")
		}
		buf.WriteString(strconv.FormatFloat(v.F64, 'g', -1, 64))
		return nil
	case v.Kind == query.KindArray:
		buf.WriteByte('[')
		for i, elem := range v.Elems {
			if i > 0 {
				buf.WriteByte(',')
			}
			if maxBytes > 0 && int64(buf.Len()) >= maxBytes {
				return query.ErrMemoryLimitExceeded
			}
			if err := writeJSONBValue(buf, elem, maxBytes); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
		return nil
	case v.Kind == query.KindObject:
		buf.WriteByte('{')
		for i := 0; i+1 < len(v.Elems); i += 2 {
			if i > 0 {
				buf.WriteByte(',')
			}
			if maxBytes > 0 && int64(buf.Len()) >= maxBytes {
				return query.ErrMemoryLimitExceeded
			}
			if err := writeJSONBStringBounded(buf, jsonbObjectKeyString(v.Elems[i]), maxBytes); err != nil {
				return err
			}
			buf.WriteByte(':')
			if err := writeJSONBValue(buf, v.Elems[i+1], maxBytes); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
		return nil
	case v.Kind == query.KindDateTime:
		return writeJSONBStringBounded(buf, time.UnixMilli(v.I64).UTC().Format(time.RFC3339Nano), maxBytes)
	case v.Kind == query.KindObjectID:
		if maxBytes > 0 && int64(buf.Len())+int64(len(v.Bytes))*2+2 > maxBytes {
			return query.ErrMemoryLimitExceeded
		}
		return writeJSONBStringBounded(buf, hex.EncodeToString(v.Bytes), maxBytes)
	case v.Kind == query.KindBytes:
		if maxBytes > 0 && int64(buf.Len())+int64(len(v.Bytes))*2+4 > maxBytes {
			return query.ErrMemoryLimitExceeded
		}
		return writeJSONBStringBounded(buf, `\x`+hex.EncodeToString(v.Bytes), maxBytes)
	default:
		return writeJSONBStringBounded(buf, v.AsString(), maxBytes)
	}
}

func isQuantifiedArrayFunc(e Expr) (string, Expr, bool) {
	fn, ok := e.(*FuncExpr)
	if !ok || fn.Star || fn.Distinct || len(fn.Args) != 1 {
		return "", nil, false
	}
	upper := strings.ToUpper(strings.TrimSpace(fn.Name))
	if upper != "ANY" && upper != "SOME" && upper != "ALL" {
		return "", nil, false
	}
	return upper, fn.Args[0], true
}

func stripCastTypeModifier(target string) string {
	base := strings.ToUpper(strings.TrimSpace(target))
	if idx := strings.IndexByte(base, '('); idx >= 0 {
		base = strings.TrimSpace(base[:idx])
	}
	return base
}

func isQuantifiedIntCastTarget(target string) bool {
	switch stripCastTypeModifier(strings.TrimSuffix(target, "[]")) {
	case "INT", "INTEGER", "INT2", "INT4", "INT8", "INT64", "SMALLINT", "BIGINT":
		return true
	default:
		return false
	}
}

func isQuantifiedFloatCastTarget(target string) bool {
	switch stripCastTypeModifier(strings.TrimSuffix(target, "[]")) {
	case "FLOAT", "FLOAT4", "FLOAT8", "FLOAT64", "DOUBLE", "DOUBLE PRECISION", "REAL", "NUMERIC", "DECIMAL":
		return true
	default:
		return false
	}
}

func quantifiedArrayParamCastTarget(lhs Expr, lookup sqlColTypeLookup) string {
	switch x := lhs.(type) {
	case *IdentExpr:
		if lookup != nil {
			if colType, isArr, ok := lookup(x); ok && !isArr {
				switch colType {
				case collections.RowColInt64, collections.RowColUint64:
					return "INT8[]"
				case collections.RowColFloat64:
					return "FLOAT8[]"
				case collections.RowColBool:
					return "BOOL[]"
				case collections.RowColString:
					return "TEXT[]"
				case collections.RowColBytes:
					return "BYTEA[]"
				case collections.RowColJSON:
					return "JSON[]"
				}
			}
		}
	case *LiteralExpr:
		switch x.Val.Kind {
		case query.KindInt64, query.KindUint64:
			return "INT8[]"
		case query.KindFloat64:
			return "FLOAT8[]"
		case query.KindBool:
			return "BOOL[]"
		case query.KindString:
			return "TEXT[]"
		case query.KindBytes:
			return "BYTEA[]"
		}
	case *CastExpr:
		base := stripCastTypeModifier(x.TargetType)
		if !strings.HasSuffix(base, "[]") && base != "" {
			switch base {
			case "INT2", "SMALLINT":
				return "INT2[]"
			case "INT4":
				return "INT4[]"
			}
			if isQuantifiedIntCastTarget(base) {
				return "INT8[]"
			}
			return base + "[]"
		}
	case *BinaryExpr:
		switch x.Op {
		case query.OpDiv, query.OpPow:
			return "FLOAT8[]"
		case query.OpConcat:
			return "TEXT[]"
		case query.OpBitAnd, query.OpBitOr, query.OpBitXor, query.OpBitShiftLeft, query.OpBitShiftRight:
			return "INT8[]"
		case query.OpAdd, query.OpSub, query.OpMul, query.OpMod:
			l := quantifiedArrayParamCastTarget(x.Left, lookup)
			r := quantifiedArrayParamCastTarget(x.Right, lookup)
			if isQuantifiedFloatCastTarget(l) || isQuantifiedFloatCastTarget(r) {
				return "FLOAT8[]"
			}
			if isQuantifiedIntCastTarget(l) || isQuantifiedIntCastTarget(r) {
				return "INT8[]"
			}
		case query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte,
			query.OpIsDistinctFrom, query.OpIsNotDistinctFrom, query.OpAnd, query.OpOr,
			query.OpRegexMatch, query.OpRegexIMatch, query.OpRegexNotMatch, query.OpRegexNotIMatch,
			query.OpTextSearchMatch:
			return "BOOL[]"
		}
	case *InExpr, *BetweenExpr, *LikeExpr:
		return "BOOL[]"
	case *UnaryExpr:
		switch x.Op {
		case query.OpNeg:
			return quantifiedArrayParamCastTarget(x.Child, lookup)
		case query.OpBitNot:
			return "INT8[]"
		case query.OpNot, query.OpIsNull, query.OpIsNotNull:
			return "BOOL[]"
		}
	case *FuncExpr:
		switch strings.ToUpper(strings.TrimSpace(x.Name)) {
		case "ABS":
			if len(x.Args) == 1 {
				return quantifiedArrayParamCastTarget(x.Args[0], lookup)
			}
		case "AVG", "ROUND", "RANDOM":
			return "FLOAT8[]"
		case "SUM":
			if len(x.Args) == 1 && isQuantifiedFloatCastTarget(quantifiedArrayParamCastTarget(x.Args[0], lookup)) {
				return "FLOAT8[]"
			}
			return "INT8[]"
		case "MIN", "MAX":
			if len(x.Args) >= 1 {
				return quantifiedArrayParamCastTarget(x.Args[0], lookup)
			}
		case "NULLIF":
			if len(x.Args) >= 1 {
				return quantifiedArrayParamCastTarget(x.Args[0], lookup)
			}
		case "COALESCE":
			var out string
			for _, arg := range x.Args {
				t := quantifiedArrayParamCastTarget(arg, lookup)
				if t == "" {
					continue
				}
				if out == "" {
					out = t
					continue
				}
				if isQuantifiedFloatCastTarget(out) || isQuantifiedFloatCastTarget(t) {
					out = "FLOAT8[]"
				}
			}
			return out
		case "MOD":
			for _, arg := range x.Args {
				if isQuantifiedFloatCastTarget(quantifiedArrayParamCastTarget(arg, lookup)) {
					return "FLOAT8[]"
				}
			}
			return "INT8[]"
		case "COUNT", "LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "OCTET_LENGTH", "BIT_LENGTH", "STRPOS", "GCD", "LCM", "DIV", "ASCII", "WIDTH_BUCKET":
			return "INT8[]"
		case "LOWER", "UPPER", "CONCAT", "CONCAT_WS", "TRIM", "LTRIM", "RTRIM", "BTRIM",
			"SUBSTRING", "SUBSTR", "REPLACE", "LEFT", "RIGHT",
			"QUOTE_LITERAL", "QUOTE_IDENT", "QUOTE_NULLABLE":
			return "TEXT[]"
		}
	case *CaseExpr:
		var out string
		merge := func(expr Expr) {
			t := quantifiedArrayParamCastTarget(expr, lookup)
			if t == "" {
				return
			}
			if out == "" {
				out = t
				return
			}
			if isQuantifiedFloatCastTarget(out) || isQuantifiedFloatCastTarget(t) {
				out = "FLOAT8[]"
			}
		}
		for _, w := range x.Whens {
			merge(w.Result)
		}
		merge(x.Else)
		return out
	}
	return ""
}

func reconcileQuantifiedCastTarget(existing, candidate string) string {
	if existing == "" {
		return candidate
	}
	if candidate == "" || existing == candidate {
		return existing
	}
	if (isQuantifiedIntCastTarget(existing) && isQuantifiedFloatCastTarget(candidate)) ||
		(isQuantifiedFloatCastTarget(existing) && isQuantifiedIntCastTarget(candidate)) ||
		(isQuantifiedFloatCastTarget(existing) && isQuantifiedFloatCastTarget(candidate)) {
		return "FLOAT8[]"
	}
	if isQuantifiedIntCastTarget(existing) && isQuantifiedIntCastTarget(candidate) {
		if existing == "INT8[]" || candidate == "INT8[]" {
			return "INT8[]"
		}
		if existing == "INT4[]" || candidate == "INT4[]" {
			return "INT4[]"
		}
		return "INT2[]"
	}
	return existing
}

func collectSelectQuantifiedParamTargets(stmt *SelectStmt, lookup sqlColTypeLookup) map[int]string {
	if stmt == nil {
		return nil
	}
	var out map[int]string
	var walkExpr func(e Expr)
	walkExpr = func(e Expr) {
		if e == nil {
			return
		}
		switch x := e.(type) {
		case *BinaryExpr:
			if _, arrArg, ok := isQuantifiedArrayFunc(x.Right); ok {
				if pe, ok := arrArg.(*ParamExpr); ok {
					if target := quantifiedArrayParamCastTarget(x.Left, lookup); target != "" {
						if out == nil {
							out = make(map[int]string)
						}
						out[pe.Index] = reconcileQuantifiedCastTarget(out[pe.Index], target)
					}
				}
			}
			walkExpr(x.Left)
			walkExpr(x.Right)
		case *UnaryExpr:
			walkExpr(x.Child)
		case *BetweenExpr:
			walkExpr(x.Child)
			walkExpr(x.Low)
			walkExpr(x.High)
		case *InExpr:
			walkExpr(x.Child)
			for _, item := range x.List {
				walkExpr(item)
			}
		case *FuncExpr:
			for _, arg := range x.Args {
				walkExpr(arg)
			}
		case *ArrayExpr:
			for _, elem := range x.Elements {
				walkExpr(elem)
			}
		case *SubscriptExpr:
			walkExpr(x.Target)
			walkExpr(x.Index)
		case *CastExpr:
			walkExpr(x.Expr)
		case *CaseExpr:
			walkExpr(x.Operand)
			for _, w := range x.Whens {
				walkExpr(w.Cond)
				walkExpr(w.Result)
			}
			walkExpr(x.Else)
		}
	}
	for _, item := range stmt.Select {
		if !item.Star {
			walkExpr(item.Expr)
		}
	}
	walkExpr(stmt.Where)
	for _, ge := range stmt.GroupBy {
		walkExpr(ge)
	}
	walkExpr(stmt.Having)
	for _, ob := range stmt.OrderBy {
		walkExpr(ob.Expr)
	}
	return out
}

func lowerQuantifiedArrayParamExpr(ctx context.Context, lhs, arrArg Expr, arrExpr *query.Expr, lookup sqlColTypeLookup, sessionLookup func(string) (string, bool)) (*query.Expr, error) {
	if _, ok := arrArg.(*ParamExpr); !ok {
		return arrExpr, nil
	}
	if arrExpr != nil && arrExpr.Kind == query.ExprLiteral && arrExpr.Lit.Kind == query.KindArray {
		return arrExpr, nil
	}
	target := quantifiedArrayParamCastTarget(lhs, lookup)
	if target == "" {
		return arrExpr, nil
	}
	if arrExpr != nil && arrExpr.Kind == query.ExprParamRef {
		normTarget := target
		if n, err := normalizeCastTargetType(target); err == nil && n != "" {
			normTarget = n
		}
		return query.CallCustom("QUANT_ARR_PARAM", func(args []query.Value) (query.Value, error) {
			if len(args) != 1 {
				return query.NullValue(), nil
			}
			raw := args[0]
			if raw.Kind == query.KindArray || raw.IsNullOrMissing() {
				return raw, nil
			}
			return query.EvalCastValue(raw, normTarget, nil)
		}, arrExpr), nil
	}
	return lowerSQLCastExprWithLookupContext(ctx, arrArg, arrExpr, target, sessionLookup)
}

func lowerQuantifiedArrayCompare(op query.BinaryOp, quant string, lhs, arrExpr *query.Expr) (*query.Expr, error) {
	switch op {
	case query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte:
	default:
		return nil, fmt.Errorf("%w: unsupported operator with %s(array)", ErrUnsupportedSQL, quant)
	}
	isAll := quant == "ALL"
	fn := func(args []query.Value) (query.Value, error) {
		if len(args) != 2 {
			return query.NullValue(), nil
		}
		lv, rv := args[0], args[1]
		if rv.IsNullOrMissing() {
			return query.NullValue(), nil
		}
		if rv.Kind != query.KindArray {
			return query.Value{}, fmt.Errorf("%w: %s() right-hand side must be an array", ErrUnsupportedSQL, quant)
		}
		if len(rv.Elems) == 0 {
			return query.BoolValue(isAll), nil
		}
		if lv.IsNullOrMissing() {
			return query.NullValue(), nil
		}
		hasNull := false
		sawLeaf := false
		var visit func(elems []query.Value) (done bool, result bool)
		visit = func(elems []query.Value) (bool, bool) {
			for _, elem := range elems {
				if elem.Kind == query.KindArray {
					if done, res := visit(elem.Elems); done {
						return true, res
					}
					continue
				}
				sawLeaf = true
				if elem.IsNullOrMissing() {
					hasNull = true
					continue
				}
				cmp, ok := query.CompareValues(lv, elem, query.NullSemanticsSQL)
				if !ok {
					hasNull = true
					continue
				}
				var match bool
				switch op {
				case query.OpEq:
					match = cmp == 0
				case query.OpNeq:
					match = cmp != 0
				case query.OpLt:
					match = cmp < 0
				case query.OpLte:
					match = cmp <= 0
				case query.OpGt:
					match = cmp > 0
				case query.OpGte:
					match = cmp >= 0
				}
				if isAll {
					if !match {
						return true, false
					}
				} else {
					if match {
						return true, true
					}
				}
			}
			return false, false
		}
		if done, res := visit(rv.Elems); done {
			return query.BoolValue(res), nil
		}
		if !sawLeaf {
			return query.BoolValue(isAll), nil
		}
		if hasNull {
			return query.NullValue(), nil
		}
		return query.BoolValue(isAll), nil
	}
	return query.CallCustom("QUANT_"+quant, fn, lhs, arrExpr), nil
}
