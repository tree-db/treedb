package sql

import (
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func isPopulateRecordFunc(name string) bool {
	switch name {
	case "JSON_POPULATE_RECORD", "JSONB_POPULATE_RECORD",
		"JSON_POPULATE_RECORDSET", "JSONB_POPULATE_RECORDSET":
		return true
	}
	return false
}

type populateRecordSchema struct {
	fields []TableFuncColDef
	output []catalogColumnInfo
}

func populateRecordTarget(tf *TableFunc, cast *CastExpr) populateCastTarget {
	if tf.populateTarget != nil {
		return *tf.populateTarget
	}
	return populateCastTarget{name: strings.ToLower(cast.TargetType)}
}

func (t populateCastTarget) relationIn(schema string) string {
	if schema == "" || schema == "public" {
		return t.name
	}
	return schema + "." + t.name
}

// qualifyPopulateRecord finds the base type in search path order. A scalar
// user type shadows a table row type in a later schema, so resolution checks
// both catalogs before moving to the next entry.
func qualifyPopulateRecord(mgr *collections.CollectionManager, tf *TableFunc, searchPath []string) (*TableFunc, error) {
	if tf == nil || !isPopulateRecordFunc(tf.Name) || len(tf.Args) != 2 {
		return tf, nil
	}
	cast, ok := tf.Args[0].(*CastExpr)
	if !ok {
		return tf, nil
	}
	target := populateRecordTarget(tf, cast)
	if target.schema != "" {
		return tf, nil
	}
	_, scalarErr := normalizeCastTargetType(cast.TargetType)
	if !target.quoted && scalarErr == nil {
		return tf, nil
	}
	for _, entry := range searchPath {
		schema := expandSearchPathEntry(entry)
		if schema == "" || schema == "pg_catalog" {
			continue
		}
		relation := target.relationIn(schema)
		_, err := mgr.OpenCollection(relation)
		if errors.Is(err, collections.ErrCollectionNotFound) {
			_, isUserType, lookupErr := lookupUserType(mgr, relation)
			if lookupErr != nil {
				return nil, lookupErr
			}
			if !isUserType {
				continue
			}
		} else if err != nil {
			return nil, err
		}
		qualified := *tf
		target.schema = schema
		qualified.populateTarget = &target
		return &qualified, nil
	}
	if scalarErr == nil && target.name == strings.ToLower(target.name) {
		return nil, pgTableFuncErr("42804", "first argument of %s must be a named composite type", strings.ToLower(tf.Name))
	}
	return nil, pgTableFuncErr("42704", "type %q does not exist", target.name)
}

func resolvePopulateRecordSchema(mgr *collections.CollectionManager, tf *TableFunc, colAliases []string) (*populateRecordSchema, error) {
	name := strings.ToLower(tf.Name)
	if len(tf.Args) != 2 {
		return nil, fmt.Errorf("%w: %s requires two arguments", ErrSyntax, name)
	}
	base, ok := tf.Args[0].(*CastExpr)
	if !ok {
		return nil, pgTableFuncErr("42804", "first argument of %s must be a named composite type", name)
	}
	target := populateRecordTarget(tf, base)
	_, scalarErr := normalizeCastTargetType(base.TargetType)
	if scalarErr == nil && ((!target.quoted && target.schema == "") || target.schema == "pg_catalog") {
		return nil, pgTableFuncErr("42804", "first argument of %s must be a named composite type", name)
	}
	relation := target.relationIn(target.schema)
	if mgr == nil {
		return nil, pgTableFuncErr("42704", "type %q does not exist", relation)
	}
	col, err := mgr.OpenCollection(relation)
	if errors.Is(err, collections.ErrCollectionNotFound) {
		if _, exists, err := lookupUserType(mgr, relation); err != nil {
			return nil, err
		} else if exists {
			return nil, pgTableFuncErr("42804", "first argument of %s must be a table row type", name)
		}
		if target.schema == "" && scalarErr == nil && target.name == strings.ToLower(target.name) {
			return nil, pgTableFuncErr("42804", "first argument of %s must be a named composite type", name)
		}
		return nil, pgTableFuncErr("42704", "type %q does not exist", relation)
	}
	if err != nil {
		return nil, err
	}
	if target.modifiers {
		return nil, pgTableFuncErr("42601", "type modifier is not allowed for type %q", relation)
	}
	if target.array {
		return nil, pgTableFuncErr("42804", "first argument of %s must be a named composite type", name)
	}
	schema := col.Meta().Options.RowSchema
	if schema == nil {
		return nil, fmt.Errorf("%w: type %q has no declared row schema", ErrUnsupportedSQL, relation)
	}

	width := len(schema.Columns)
	if tf.WithOrdinality {
		width++
	}
	if len(colAliases) > width {
		return nil, fmt.Errorf("%w: table %q has %d columns available but %d columns specified", ErrSyntax, name, width, len(colAliases))
	}
	out := &populateRecordSchema{
		fields: make([]TableFuncColDef, len(schema.Columns)),
		output: make([]catalogColumnInfo, width),
	}
	for i, field := range schema.Columns {
		typ := field.DeclaredType
		if field.ArrayElementType != "" {
			typ = field.ArrayElementType + "[]"
		}
		if typ == "" {
			typ, err = rowColumnTypeToSQLType(field.Type)
			if err != nil {
				return nil, err
			}
		}
		norm, err := normalizeCastTargetType(typ)
		if err != nil {
			return nil, fmt.Errorf("%w: %s does not support field %q of type %s", ErrUnsupportedSQL, name, field.Name, typ)
		}
		out.fields[i] = TableFuncColDef{Name: field.Name, Type: typ, NormType: norm, Quoted: true}
		meta := catalogMetaForPGTypeName(typ)
		switch {
		case field.ArrayElementType != "" || field.DeclaredType == "":
			meta.oid, meta.typlen, meta.dataType, meta.udtName = rowColDefToCatalogMeta(field)
		case typ == "JSON":
			meta = catalogColumnInfo{oid: 114, typlen: -1, dataType: "json", udtName: "json"}
		case typ == "VARCHAR":
			meta = catalogColumnInfo{oid: 1043, typlen: -1, dataType: "character varying", udtName: "varchar"}
		}
		meta.name = field.Name
		out.output[i] = meta
	}
	if tf.WithOrdinality {
		out.output[width-1] = catalogColumnInfo{name: "ordinality", oid: 20, typlen: 8, dataType: "bigint", udtName: "int8"}
	}
	for i, alias := range colAliases {
		out.output[i].name = alias
	}
	return out, nil
}

func (s *populateRecordSchema) table(alias string) *memTable {
	cols := make([]string, len(s.output))
	for i, col := range s.output {
		cols[i] = col.name
	}
	tbl := newMemTable(cols)
	for i, field := range s.fields {
		if strings.HasSuffix(field.NormType, "[]") {
			markAsPGArrayCol(&tbl.asPGArrayCols, i)
		}
		if field.Type == "JSONB" {
			markAsPGArrayCol(&tbl.asJSONBCols, i)
		}
	}
	return tbl.cloneWithAlias(alias, "")
}

// DescribePGPopulateRecord returns the declared fields for pgwire Describe.
// Execution reports SQL errors when the base type cannot be resolved.
func DescribePGPopulateRecord(mgr *collections.CollectionManager, conn *stdsql.Conn, tf *TableFunc, colAliases []string) []VirtualCatalogColumn {
	if tf == nil || !isPopulateRecordFunc(tf.Name) {
		return nil
	}
	if conn != nil && mgr != nil {
		err := conn.Raw(func(dc any) error {
			sc, ok := dc.(*sqlConn)
			if !ok || !sc.hasCustomSearchPath() {
				return nil
			}
			var err error
			tf, err = qualifyPopulateRecord(mgr, tf, sc.currentSearchPath())
			return err
		})
		if err != nil {
			return nil
		}
	}
	schema, err := resolvePopulateRecordSchema(mgr, tf, colAliases)
	if err != nil {
		return nil
	}
	cols := make([]VirtualCatalogColumn, len(schema.output))
	for i, col := range schema.output {
		cols[i] = VirtualCatalogColumn{Name: col.name, OID: uint32(col.oid)}
	}
	return cols
}

func validatePopulateRecordArgs(tf *TableFunc) error {
	for _, arg := range tf.Args {
		if exprHasIdent(arg) {
			return fmt.Errorf("%w: %s arguments cannot reference unresolved columns", ErrUnsupportedSQL, strings.ToLower(tf.Name))
		}
	}
	return nil
}

func (ec *extendedExecCtx) evalPopulateRecordFunc(tf *TableFunc, alias string, colAliases []string, outer *outerScope, empty *memTable) (*memTable, error) {
	schema, err := resolvePopulateRecordSchema(ec.mgr, tf, colAliases)
	if err != nil {
		return nil, err
	}
	name := strings.ToLower(tf.Name)
	cast := tf.Args[0].(*CastExpr)
	baseExpr := cast.Expr
	var base []query.Value
	switch expr := baseExpr.(type) {
	case *FuncExpr:
		if !strings.EqualFold(expr.Name, "ROW") || len(expr.Args) != len(schema.fields) {
			return nil, pgTableFuncErr("42846", "cannot cast base value to table row type %s", cast.TargetType)
		}
		base = make([]query.Value, len(schema.fields))
		for i, arg := range expr.Args {
			v, err := ec.evalPGTableFuncArg(arg, outer, empty, name)
			if err != nil {
				return nil, err
			}
			v, err = evalSQLCastValue(v, schema.fields[i].NormType)
			if err != nil {
				return nil, wrapJSONCastError(err)
			}
			base[i] = v
		}
	default:
		v, err := ec.evalPGTableFuncArg(expr, outer, empty, name)
		if err != nil {
			return nil, err
		}
		if !v.IsNullOrMissing() {
			return nil, pgTableFuncErr("42846", "cannot cast base value to table row type %s", cast.TargetType)
		}
	}
	input, err := ec.evalPGTableFuncArg(tf.Args[1], outer, empty, name)
	if err != nil {
		return nil, err
	}
	if alias == "" {
		alias = name
	}
	tbl := schema.table(alias)
	tbl.databaseName = empty.databaseName
	tbl.sessionLookup = empty.sessionLookup
	if strings.HasSuffix(tf.Name, "RECORDSET") {
		tbl.rows, err = evalJSONToRecordSet(name, input, schema.fields, base, tf.WithOrdinality, ec.budget)
	} else {
		tbl.rows, err = evalJSONToRecord(name, input, schema.fields, base, tf.WithOrdinality, ec.budget)
	}
	if err != nil {
		return nil, err
	}
	return tbl, nil
}
