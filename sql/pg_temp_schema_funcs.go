package sql

import (
	"errors"
	"math"
	"strconv"
	"strings"

	"treedb.dev/query"
)

// evalPGMyTempSchema implements PostgreSQL's pg_my_temp_schema().
// TreeDB does not implement session temporary schemas, so it always returns 0.
func evalPGMyTempSchema(args []query.Value) (query.Value, error) {
	if len(args) != 0 {
		return query.Value{}, schemaErr("42883", "pg_my_temp_schema() requires 0 arguments")
	}
	return query.Int64Value(0), nil
}

// evalPGIsOtherTempSchema implements PostgreSQL's pg_is_other_temp_schema(oid).
// It is STRICT (returns NULL on NULL input), validates OID integer conversion
// and uint32 bounds, and returns false because TreeDB does not implement
// session temporary schemas.
func evalPGIsOtherTempSchema(args []query.Value) (query.Value, error) {
	if len(args) != 1 {
		return query.Value{}, schemaErr("42883", "pg_is_other_temp_schema(oid) requires 1 argument")
	}
	if args[0].IsNullOrMissing() {
		return query.NullValue(), nil
	}
	switch args[0].Kind {
	case query.KindInt64:
		if args[0].I64 < 0 || args[0].I64 > math.MaxUint32 {
			return query.Value{}, schemaErr("22003", "oid out of range: %d", args[0].I64)
		}
	case query.KindUint64:
		if args[0].U64 > math.MaxUint32 {
			return query.Value{}, schemaErr("22003", "oid out of range: %d", args[0].U64)
		}
	case query.KindString:
		s := strings.TrimSpace(args[0].AsString())
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			if errors.Is(err, strconv.ErrRange) {
				return query.Value{}, schemaErr("22003", "oid out of range: %q", args[0].AsString())
			}
			return query.Value{}, schemaErr("22P02", "invalid input syntax for type oid: %q", args[0].AsString())
		}
		if n < 0 || n > math.MaxUint32 {
			return query.Value{}, schemaErr("22003", "oid out of range: %d", n)
		}
	default:
		return query.Value{}, schemaErr("22P02", "invalid input syntax for type oid: got %s", args[0].Kind)
	}
	return query.BoolValue(false), nil
}
