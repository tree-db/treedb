package sql

import (
	"math"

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
	oid, err := pgCatalogArgAsInt64(args[0], "oid")
	if err != nil {
		return query.Value{}, err
	}
	if oid < 0 || oid > math.MaxUint32 {
		return query.Value{}, schemaErr("22003", "oid out of range: %d", oid)
	}
	return query.BoolValue(false), nil
}
