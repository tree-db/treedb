package sql

import (
	stdsql "database/sql"
	"encoding/json"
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

// UsesPGPopulateRecord reports whether the statement has a populate record
// source. Pgwire uses this at Parse to protect the resulting field names.
func UsesPGPopulateRecord(stmt Stmt) bool {
	sel, ok := stmt.(*SelectStmt)
	return ok && selectUsesPGPopulateRecord(sel)
}

func selectUsesPGPopulateRecord(sel *SelectStmt) bool {
	if sel == nil || !sel.HasExtended {
		return false
	}
	sourceUsesPopulate := func(tf *TableFunc, sub *SelectStmt) bool {
		return (tf != nil && isPopulateRecordFunc(tf.Name)) || selectUsesPGPopulateRecord(sub)
	}
	if sourceUsesPopulate(sel.From.TableFunc, sel.From.Subquery) ||
		(sel.Join != nil && sourceUsesPopulate(sel.Join.TableFunc, sel.Join.Subquery)) {
		return true
	}
	for _, join := range sel.ExtraJoins {
		if sourceUsesPopulate(join.TableFunc, join.Subquery) {
			return true
		}
	}
	for _, cte := range sel.With {
		if selectUsesPGPopulateRecord(cte.Query) {
			return true
		}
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

// The parser folds unquoted identifiers as PostgreSQL does. Existing TreeDB
// DDL can retain the exact spelling, so try it after the folded name. Quoted
// identifiers have only one spelling.
func (t populateCastTarget) lookup(mgr *collections.CollectionManager, schema string) (*collections.Collection, bool, error) {
	relation := t.relationIn(schema)
	col, err := mgr.OpenCollection(relation)
	if !errors.Is(err, collections.ErrCollectionNotFound) {
		return col, false, err
	}
	_, exists, err := lookupUserType(mgr, relation)
	if exists || err != nil || t.spelling == "" || t.spelling == t.name {
		return nil, exists, err
	}

	t.name = t.spelling
	relation = t.relationIn(schema)
	col, err = mgr.OpenCollection(relation)
	if !errors.Is(err, collections.ErrCollectionNotFound) {
		return col, false, err
	}
	_, exists, err = lookupUserType(mgr, relation)
	return nil, exists, err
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
		col, isUserType, err := target.lookup(mgr, schema)
		if err != nil {
			return nil, err
		}
		if col == nil && !isUserType {
			continue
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
	col, isUserType, err := target.lookup(mgr, target.schema)
	if err != nil {
		return nil, err
	}
	if isUserType {
		return nil, pgTableFuncErr("42804", "first argument of %s must be a table row type", name)
	}
	if col == nil {
		if target.schema == "" && scalarErr == nil && target.name == strings.ToLower(target.name) {
			return nil, pgTableFuncErr("42804", "first argument of %s must be a named composite type", name)
		}
		return nil, pgTableFuncErr("42704", "type %q does not exist", relation)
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
	fieldNames := make(map[string]struct{}, len(schema.Columns))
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
		fieldName := field.Name
		if field.FoldName {
			fieldName = strings.ToLower(fieldName)
		}
		if _, exists := fieldNames[fieldName]; exists {
			return nil, pgTableFuncErr("42701", "table row type %q has duplicate field %q", relation, fieldName)
		}
		fieldNames[fieldName] = struct{}{}
		out.fields[i] = TableFuncColDef{Name: fieldName, Type: typ, NormType: norm, Quoted: true}
		meta := catalogMetaForPGTypeName(typ)
		switch {
		case field.ArrayElementType != "" || field.DeclaredType == "":
			meta.oid, meta.typlen, meta.dataType, meta.udtName = rowColDefToCatalogMeta(field)
		case typ == "JSON":
			meta = catalogColumnInfo{oid: 114, typlen: -1, dataType: "json", udtName: "json"}
		case typ == "VARCHAR" || strings.HasPrefix(typ, "VARCHAR("):
			meta = catalogColumnInfo{oid: 1043, typlen: -1, dataType: "character varying", udtName: "varchar"}
		}
		meta.name = fieldName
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

func (s *populateRecordSchema) columnNames() []string {
	cols := make([]string, len(s.output))
	for i, col := range s.output {
		cols[i] = col.name
	}
	return cols
}

func collectTableFuncOutputNames(ref TableRef, mgr *collections.CollectionManager) ([]string, bool) {
	if !isPopulateRecordFunc(ref.TableFunc.Name) {
		return tableFuncColumnNames(ref.TableFunc, ref.Alias, ref.ColumnAliases), true
	}
	schema, err := resolvePopulateRecordSchema(mgr, ref.TableFunc, ref.ColumnAliases)
	if err != nil {
		return nil, false
	}
	return schema.columnNames(), true
}

// LATERAL rewrites copy table function nodes while retaining the parsed cast
// target. Use that identity to reuse one layout for each expansion site for
// the lifetime of the execution, including table functions in nested queries.
func (ec *extendedExecCtx) populateRecordSchema(tf *TableFunc, colAliases []string) (*populateRecordSchema, error) {
	target := tf.populateTarget
	if target != nil {
		if schema := ec.populateSchemas[target]; schema != nil {
			return schema, nil
		}
	}
	schema, err := resolvePopulateRecordSchema(ec.mgr, tf, colAliases)
	if err == nil && target != nil {
		if ec.populateSchemas == nil {
			ec.populateSchemas = make(map[*populateCastTarget]*populateRecordSchema)
		}
		ec.populateSchemas[target] = schema
	}
	return schema, err
}

func (s *populateRecordSchema) table(alias string) *memTable {
	tbl := newMemTable(s.columnNames())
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

func populateRecordRowBase(cast *CastExpr, schema *populateRecordSchema) (*FuncExpr, error) {
	row, ok := cast.Expr.(*FuncExpr)
	if ok && (!strings.EqualFold(row.Name, "ROW") || len(row.Args) != len(schema.fields)) {
		return nil, pgTableFuncErr("42846", "cannot cast base value to table row type %s", cast.TargetType)
	}
	return row, nil
}

func (ec *extendedExecCtx) evalPopulateRecordFunc(tf *TableFunc, alias string, colAliases []string, outer *outerScope, empty *memTable) (*memTable, error) {
	schema, err := ec.populateRecordSchema(tf, colAliases)
	if err != nil {
		return nil, err
	}
	name := strings.ToLower(tf.Name)
	cast := tf.Args[0].(*CastExpr)
	row, err := populateRecordRowBase(cast, schema)
	if err != nil {
		return nil, err
	}
	var base []query.Value
	if row != nil {
		base = make([]query.Value, len(schema.fields))
		for i, arg := range row.Args {
			v, err := ec.evalPGTableFuncArg(arg, outer, empty, name)
			if err != nil {
				return nil, err
			}
			field := schema.fields[i]
			v, err = evalSQLCastValue(v, field.NormType)
			if err != nil {
				return nil, wrapJSONCastError(err)
			}
			switch fieldType := strings.TrimSuffix(field.Type, "[]"); {
			case fieldType == "JSON" || fieldType == "JSONB":
				if err := validatePopulateJSONBase(v, fieldType); err != nil {
					return nil, err
				}
			case !v.IsNullOrMissing():
				switch field.Type {
				case "DATE", "TIMESTAMP", "TIMESTAMPTZ":
					if err := validateDeclaredScalarType(string(v.Bytes), field.Type); err != nil {
						return nil, err
					}
				}
			}
			base[i] = v
		}
	} else {
		v, err := ec.evalPGTableFuncArg(cast.Expr, outer, empty, name)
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

// v has the normalized cast's representation. JSON text stays in that
// representation so absent fields in the input inherit the supplied JSON.
func validatePopulateJSONBase(v query.Value, jsonType string) error {
	if v.Kind == query.KindArray {
		for _, elem := range v.Elems {
			if err := validatePopulateJSONBase(elem, jsonType); err != nil {
				return err
			}
		}
	} else if !v.IsNullOrMissing() && !json.Valid(v.Bytes) {
		return pgTableFuncErr(sqlStateInvalidTextRepr, "invalid input syntax for type %s", strings.ToLower(jsonType))
	}
	return nil
}
