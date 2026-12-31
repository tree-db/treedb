package sql

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"treedb.dev/collections"
)

// ShowCreateTableStmt represents SHOW CREATE TABLE <name>.
type ShowCreateTableStmt struct {
	Table string
}

func (*ShowCreateTableStmt) stmtNode() {}

func (p *parser) parseShowCreateTable() (*ShowCreateTableStmt, error) {
	p.advance() // consume CREATE
	if !p.isIdentWord("TABLE") {
		return nil, fmt.Errorf("%w: expected TABLE after SHOW CREATE, got %q at offset %d", ErrSyntax, p.cur.Raw, p.cur.Pos)
	}
	p.advance() // consume TABLE
	name, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	return &ShowCreateTableStmt{Table: name}, nil
}

// parseCreateTableOrderBy parses optional CREATE TABLE ... ORDER BY (col1, col2, ...)
// or single-column ORDER BY col1.
func (p *parser) parseCreateTableOrderBy(stmt *CreateTableStmt) error {
	if len(stmt.OrderBy) > 0 {
		return fmt.Errorf("%w: duplicate ORDER BY clause in CREATE TABLE", ErrSyntax)
	}
	p.advance() // consume ORDER
	if _, err := p.expect(TokBy); err != nil {
		return err
	}
	var cols []string
	if p.cur.Kind == TokLParen {
		p.advance()
		if p.cur.Kind == TokRParen {
			return fmt.Errorf("%w: ORDER BY column list cannot be empty in CREATE TABLE", ErrSyntax)
		}
		for {
			col, err := p.expectIdent()
			if err != nil {
				return err
			}
			cols = append(cols, col)
			if p.cur.Kind == TokComma {
				p.advance()
				continue
			}
			break
		}
		if _, err := p.expect(TokRParen); err != nil {
			return err
		}
	} else {
		col, err := p.expectIdent()
		if err != nil {
			return err
		}
		cols = append(cols, col)
	}
	stmt.OrderBy = cols
	return nil
}

// parseSQLCreateTableEngine parses the CREATE TABLE ENGINE = ... clause,
// accepting the SQL alias "column_shredded" for collections.EngineColumn in
// addition to all standard collection engine names.
func parseSQLCreateTableEngine(raw string) (collections.CollectionEngine, error) {
	if strings.EqualFold(strings.TrimSpace(raw), "column_shredded") {
		return collections.EngineColumn, nil
	}
	return collections.ParseCollectionEngine(raw)
}

func validateCreateTableOrderBy(
	stmt *CreateTableStmt,
	engine collections.CollectionEngine,
	colIdxByName map[string]int,
	mappedCols []mappedSQLColumnType,
) error {
	if stmt == nil || len(stmt.OrderBy) == 0 {
		return nil
	}
	if engine == collections.EngineDocument {
		return fmt.Errorf("treedb/sql: ORDER BY is not supported on ENGINE = document")
	}
	if len(stmt.Columns) == 0 {
		return fmt.Errorf("treedb/sql: ORDER BY requires declared table columns")
	}
	seen := make(map[string]struct{}, len(stmt.OrderBy))
	for _, colName := range stmt.OrderBy {
		if strings.TrimSpace(colName) == "" {
			return fmt.Errorf("treedb/sql: ORDER BY column name cannot be empty")
		}
		idx, ok := colIdxByName[colName]
		if !ok {
			return fmt.Errorf("treedb/sql: ORDER BY references unknown column %q in table %q", colName, stmt.Name)
		}
		if _, dup := seen[colName]; dup {
			return fmt.Errorf("treedb/sql: duplicate ORDER BY column %q in table %q", colName, stmt.Name)
		}
		seen[colName] = struct{}{}
		mc := mappedCols[idx]
		if mc.isJSON || mc.isVector || mc.arrayElemType != "" {
			return fmt.Errorf("treedb/sql: ORDER BY column %q of type %s is not orderable", colName, stmt.Columns[idx].TypeName)
		}
		switch mc.rowType {
		case collections.RowColInt64, collections.RowColUint64, collections.RowColFloat64, collections.RowColString, collections.RowColBool:
		default:
			return fmt.Errorf("treedb/sql: ORDER BY column %q of type %s is not orderable", colName, stmt.Columns[idx].TypeName)
		}
	}
	return nil
}

// applyCreateTableOrderBySortKey wires CREATE TABLE ... ORDER BY (col1, col2, ...)
// directly into cfg.SortKey so typed-column part publication and compaction
// physically sort parts by the declared ORDER BY key (with deterministic
// NULLS LAST ordering for nullable columns, up to 8 columns). Rejects
// conflicting ORDER BY and WITH (sort_key = ...).
func applyCreateTableOrderBySortKey(orderBy []string, cfg *collections.EnginePresetConfig) error {
	if len(orderBy) == 0 || cfg == nil {
		return nil
	}
	if len(cfg.SortKey) > 0 {
		return fmt.Errorf("treedb/sql: cannot combine CREATE TABLE ORDER BY with WITH (sort_key = ...)")
	}
	if len(cfg.Columns) == 0 || len(orderBy) > 8 {
		return nil
	}
	colIdx := make(map[string]int, len(cfg.Columns))
	for i, c := range cfg.Columns {
		colIdx[c.Name] = i
	}
	sortKeys := make([]collections.ColumnSortKey, 0, len(orderBy))
	for _, name := range orderBy {
		idx, ok := colIdx[name]
		if !ok {
			return nil
		}
		col := cfg.Columns[idx]
		switch col.ValueType {
		case collections.ColumnStoreValueBool,
			collections.ColumnStoreValueInt8,
			collections.ColumnStoreValueInt16,
			collections.ColumnStoreValueInt32,
			collections.ColumnStoreValueInt64,
			collections.ColumnStoreValueUint8,
			collections.ColumnStoreValueUint16,
			collections.ColumnStoreValueUint32,
			collections.ColumnStoreValueUint64,
			collections.ColumnStoreValueFloat32,
			collections.ColumnStoreValueDouble,
			collections.ColumnStoreValueString:
		default:
			return nil
		}
		sortKeys = append(sortKeys, collections.ColumnSortKey{Column: name})
	}
	cfg.SortKey = sortKeys
	return nil
}

func applyCreateTableOrderByOptions(opts *collections.CollectionOptions, orderBy []string) {
	if opts == nil || len(orderBy) == 0 {
		return
	}
	cloned := slices.Clone(orderBy)
	opts.TypedColumnOrderBy = &cloned
	if opts.RowSchema != nil {
		opts.RowSchema.TypedColumnOrderBy = slices.Clone(orderBy)
	}
}

func formatSQLColumnTypeForShowCreate(rowType collections.RowColumnType, arrayElem string) string {
	if arrayElem != "" {
		return strings.ToUpper(arrayElem) + "[]"
	}
	switch rowType {
	case collections.RowColInt64:
		return "BIGINT"
	case collections.RowColUint64:
		return "UBIGINT"
	case collections.RowColFloat64:
		return "DOUBLE"
	case collections.RowColBool:
		return "BOOLEAN"
	case collections.RowColString:
		return "TEXT"
	case collections.RowColBytes:
		return "BYTEA"
	case collections.RowColJSON:
		return "JSONB"
	case collections.RowColFloat32Vector:
		return "VECTOR"
	default:
		return strings.ToUpper(string(rowType))
	}
}

func formatTypedStorageValueTypeForShowCreate(vt string, vectorDims int) string {
	switch vt {
	case "int64", "int32", "int16", "int8":
		return "BIGINT"
	case "uint64", "uint32", "uint16", "uint8":
		return "UBIGINT"
	case "double", "float32":
		return "DOUBLE"
	case "bool":
		return "BOOLEAN"
	case "string":
		return "TEXT"
	case "bytes":
		return "BYTEA"
	case "float32_vector":
		if vectorDims > 0 {
			return fmt.Sprintf("VECTOR(%d)", vectorDims)
		}
		return "VECTOR"
	default:
		return strings.ToUpper(vt)
	}
}

func quoteShowCreateIdent(name string) string {
	if name == "" {
		return `""`
	}
	needsQuote := false
	for i := 0; i < len(name); i++ {
		c := name[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isAlpha {
			needsQuote = true
			break
		}
		if !isAlpha && !isDigit {
			needsQuote = true
			break
		}
	}
	if !needsQuote && lookupKeyword(strings.ToUpper(name)) != TokIdent {
		needsQuote = true
	}
	if !needsQuote {
		return name
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// quotePGUniqueIdent double-quotes name when it is not a plain lowercase
// ASCII identifier (preserving case-sensitive quoted names in SHOW CREATE TABLE).
func quotePGUniqueIdent(name string) string {
	if name == "" {
		return `""`
	}
	needsQuote := false
	for i := 0; i < len(name); i++ {
		c := name[i]
		isLower := c >= 'a' && c <= 'z' || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isLower {
			needsQuote = true
			break
		}
		if !isLower && !isDigit {
			needsQuote = true
			break
		}
	}
	if !needsQuote && lookupKeyword(strings.ToUpper(name)) != TokIdent {
		needsQuote = true
	}
	if !needsQuote {
		return name
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func quoteShowCreateTableName(name string) string {
	if !strings.Contains(name, ".") {
		return quoteShowCreateIdent(name)
	}
	parts := strings.Split(name, ".")
	for i, part := range parts {
		parts[i] = quoteShowCreateIdent(part)
	}
	return strings.Join(parts, ".")
}

// FormatShowCreateTable reconstructs a canonical CREATE TABLE DDL statement
// from persisted CollectionMeta, including ENGINE = ..., ORDER BY (...), and
// non-default WITH (compression_profile = '...').
func FormatShowCreateTable(meta collections.CollectionMeta) string {
	return formatShowCreateTableWithProfile(meta, metaCompressionBalanceProfile(meta))
}

func formatShowCreateTableWithProfile(meta collections.CollectionMeta, profile collections.CompressionBalanceProfile) string {
	return formatShowCreateTableWithProfileAndDefault(meta, profile, collections.CompressionBalanceAuto)
}

func formatPreservedShowCreateDeclaredType(raw string) (string, bool) {
	d := strings.ToUpper(strings.Join(strings.Fields(raw), " "))
	if d == "" {
		return "", false
	}
	switch d {
	case "INT2":
		return "SMALLINT", true
	case "INT4":
		return "INTEGER", true
	case "INTEGER", "INT", "SMALLINT", "BIGINT", "OID",
		"REAL", "FLOAT4", "DOUBLE PRECISION",
		"NUMERIC", "DECIMAL",
		"BOOLEAN", "TEXT", "VARCHAR", "CHAR", "NAME",
		"BIT", "VARBIT", "BIT VARYING",
		"JSON", "JSONB", "DATE", "UUID",
		"TIMESTAMP", "TIMESTAMPTZ",
		"TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITHOUT TIME ZONE",
		"TIMETZ", "INTERVAL",
		"INET", "CIDR", "MACADDR", "MACADDR8", "MONEY",
		"REGCLASS", "REGTYPE", "REGPROC", "JSONPATH",
		"TSVECTOR", "TSQUERY", "REGCONFIG",
		"BYTEA", "BINARY", "VARBINARY", "BLOB":
		return d, true
	}
	for _, tzSuffix := range []string{" WITH TIME ZONE", " WITHOUT TIME ZONE"} {
		if strings.HasSuffix(d, tzSuffix) {
			base := strings.TrimSpace(strings.TrimSuffix(d, tzSuffix))
			if strings.HasPrefix(base, "TIMESTAMP(") && strings.HasSuffix(base, ")") {
				inner := strings.TrimSpace(base[len("TIMESTAMP(") : len(base)-1])
				if inner != "" {
					allDigits := true
					for i := 0; i < len(inner); i++ {
						if inner[i] < '0' || inner[i] > '9' {
							allDigits = false
							break
						}
					}
					if allDigits {
						return "TIMESTAMP(" + inner + ")" + tzSuffix, true
					}
				}
			}
		}
	}
	if strings.HasSuffix(d, ")") {
		for _, prefix := range []string{"NUMERIC(", "DECIMAL("} {
			if strings.HasPrefix(d, prefix) {
				inner := strings.TrimSpace(d[len(prefix) : len(d)-1])
				parts := strings.Split(inner, ",")
				if len(parts) == 1 || len(parts) == 2 {
					valid := true
					var normParts []string
					for _, part := range parts {
						p := strings.TrimSpace(part)
						if p == "" {
							valid = false
							break
						}
						for i := 0; i < len(p); i++ {
							if p[i] < '0' || p[i] > '9' {
								valid = false
								break
							}
						}
						if !valid {
							break
						}
						normParts = append(normParts, p)
					}
					if valid {
						return prefix + strings.Join(normParts, ",") + ")", true
					}
				}
			}
		}
		for _, prefix := range []string{"VARCHAR(", "CHAR(", "BIT(", "VARBIT(", "BIT VARYING(", "TIMESTAMP(", "TIMESTAMPTZ(", "TIMETZ(", "VECTOR("} {
			if strings.HasPrefix(d, prefix) {
				inner := strings.TrimSpace(d[len(prefix) : len(d)-1])
				if inner != "" {
					allDigits := true
					for i := 0; i < len(inner); i++ {
						if inner[i] < '0' || inner[i] > '9' {
							allDigits = false
							break
						}
					}
					if allDigits {
						return prefix + inner + ")", true
					}
				}
			}
		}
	}
	return "", false
}

func formatShowCreateRowColumnDef(col collections.RowColumnDef, vectorDimsByCol map[string]int) string {
	return formatShowCreateRowColumnDefWithOptions(col, vectorDimsByCol, false)
}

func formatShowCreateRowColumnDefWithOptions(col collections.RowColumnDef, vectorDimsByCol map[string]int, preserveDeclaredType bool) string {
	return formatShowCreateRowColumnDefWithOptionsAndUserType(col, vectorDimsByCol, preserveDeclaredType, "")
}

func formatShowCreateUserTypeName(raw string) string {
	schema, name, hasSchema := strings.Cut(raw, ".")
	if !hasSchema {
		return quoteShowCreateIdent("public") + "." + quoteShowCreateIdent(raw)
	}
	return quoteShowCreateIdent(schema) + "." + quoteShowCreateIdent(name)
}

func isPreservedBitOrVarbitDeclaredType(preserved string) bool {
	return preserved == "BIT" || preserved == "VARBIT" || preserved == "BIT VARYING" ||
		strings.HasPrefix(preserved, "BIT(") || strings.HasPrefix(preserved, "VARBIT(") ||
		strings.HasPrefix(preserved, "BIT VARYING(")
}

func formatShowCreateRowColumnType(col collections.RowColumnDef, vectorDimsByCol map[string]int, preserveDeclaredType bool) string {
	typeStr := formatSQLColumnTypeForShowCreate(col.Type, col.ArrayElementType)
	if col.AutoIncrement && col.Type == collections.RowColInt64 {
		typeStr = "BIGSERIAL"
		if preserveDeclaredType && col.ArrayElementType == "" && col.DeclaredType != "" {
			switch strings.ToUpper(strings.TrimSpace(col.DeclaredType)) {
			case "SMALLINT", "INT2", "SMALLSERIAL", "SERIAL2":
				typeStr = "SMALLSERIAL"
			case "INTEGER", "INT", "INT4", "SERIAL", "SERIAL4":
				typeStr = "SERIAL"
			}
		}
	} else if col.Type == collections.RowColFloat32Vector {
		if dim := vectorDimsByCol[col.Name]; dim > 0 {
			typeStr = fmt.Sprintf("VECTOR(%d)", dim)
		} else if col.DeclaredType != "" {
			if preserved, ok := formatPreservedShowCreateDeclaredType(col.DeclaredType); ok && strings.HasPrefix(preserved, "VECTOR(") {
				typeStr = preserved
			}
		}
	} else if col.ArrayElementType == "" && col.DeclaredType != "" {
		if preserved, ok := formatPreservedShowCreateDeclaredType(col.DeclaredType); ok {
			if preserveDeclaredType {
				typeStr = preserved
			} else if col.Type == collections.RowColInt64 && preserved == "OID" {
				typeStr = preserved
			} else if col.Type == collections.RowColString && (preserved == "DATE" || preserved == "UUID" ||
				isPreservedBitOrVarbitDeclaredType(preserved) ||
				preserved == "TIMESTAMP" || strings.HasPrefix(preserved, "TIMESTAMP(") ||
				preserved == "TIMESTAMPTZ" || strings.HasPrefix(preserved, "TIMESTAMPTZ(")) {
				typeStr = preserved
			} else if preserved == "NUMERIC" || preserved == "DECIMAL" ||
				strings.HasPrefix(preserved, "NUMERIC(") || strings.HasPrefix(preserved, "DECIMAL(") {
				typeStr = preserved
			}
		}
	}
	return typeStr
}

func formatShowCreateRowColumnDefWithOptionsAndUserType(col collections.RowColumnDef, vectorDimsByCol map[string]int, preserveDeclaredType bool, userTypeName string) string {
	typeStr := formatShowCreateRowColumnType(col, vectorDimsByCol, preserveDeclaredType)
	if userTypeName != "" {
		typeStr = formatShowCreateUserTypeName(userTypeName)
	}
	def := quoteShowCreateIdent(col.Name) + " " + typeStr
	if !col.Nullable && !col.AutoIncrement {
		def += " NOT NULL"
	}
	if col.DefaultExpr != "" {
		def += " DEFAULT " + col.DefaultExpr
	}
	if col.PrimaryKey {
		def += " PRIMARY KEY"
	}
	return def
}

func formatShowCreateUniqueConstraints(indexes []collections.IndexDefinition) []string {
	var out []string
	for _, idx := range indexes {
		if !idx.Constraint {
			continue
		}
		var ub strings.Builder
		if idx.Name != "" {
			ub.WriteString("CONSTRAINT ")
			ub.WriteString(quotePGUniqueIdent(idx.Name))
			ub.WriteByte(' ')
		}
		ub.WriteString("UNIQUE (")
		if len(idx.Components) > 0 {
			qCols := make([]string, len(idx.Components))
			for i, c := range idx.Components {
				qCols[i] = quotePGUniqueIdent(c.Field)
			}
			ub.WriteString(strings.Join(qCols, ", "))
		} else {
			ub.WriteString(quotePGUniqueIdent(idx.Field))
		}
		ub.WriteByte(')')
		out = append(out, ub.String())
	}
	return out
}

func formatShowCreateTableWithProfileAndDefault(meta collections.CollectionMeta, profile, defaultProfile collections.CompressionBalanceProfile) string {
	return formatShowCreateTableWithProfileAndDefaultAndTypes(meta, profile, defaultProfile, nil)
}

func formatShowCreateTableWithProfileAndDefaultAndTypes(meta collections.CollectionMeta, profile, defaultProfile collections.CompressionBalanceProfile, colUserTypes map[string]string) string {
	var b strings.Builder
	b.WriteString("CREATE TABLE ")
	b.WriteString(quoteShowCreateTableName(meta.Name))

	declaredByCol := typedColumnDeclaredTypesByName(meta)
	layout, layoutErr := collections.ResolveTypedStorageLayout(meta)
	var vectorDimsByCol map[string]int
	if layoutErr == nil && len(layout.Fields) > 0 {
		for _, field := range layout.Fields {
			if field.VectorDims > 0 {
				if vectorDimsByCol == nil {
					vectorDimsByCol = make(map[string]int)
				}
				vectorDimsByCol[field.Name] = field.VectorDims
			}
		}
	}

	var colDefs []string
	if meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0 {
		for _, col := range meta.Options.RowSchema.Columns {
			colDefs = append(colDefs, formatShowCreateRowColumnDefWithOptionsAndUserType(col, vectorDimsByCol, false, colUserTypes[col.Name]))
		}
		for _, cc := range meta.Options.RowSchema.CheckConstraints {
			var cb strings.Builder
			if cc.Name != "" {
				cb.WriteString("CONSTRAINT ")
				cb.WriteString(quotePGUniqueIdent(cc.Name))
				cb.WriteByte(' ')
			}
			cb.WriteString("CHECK (")
			cb.WriteString(cc.Expr)
			cb.WriteByte(')')
			colDefs = append(colDefs, cb.String())
		}
		for _, fk := range meta.Options.RowSchema.ForeignKeys {
			var fb strings.Builder
			if fk.Name != "" {
				fb.WriteString("CONSTRAINT ")
				fb.WriteString(quotePGUniqueIdent(fk.Name))
				fb.WriteByte(' ')
			}
			qCols := make([]string, len(fk.Columns))
			for i, c := range fk.Columns {
				qCols[i] = quoteShowCreateIdent(c)
			}
			qRefCols := make([]string, len(fk.RefColumns))
			for i, c := range fk.RefColumns {
				qRefCols[i] = quoteShowCreateIdent(c)
			}
			fb.WriteString("FOREIGN KEY (")
			fb.WriteString(strings.Join(qCols, ", "))
			fb.WriteString(") REFERENCES ")
			fb.WriteString(quoteShowCreateTableName(fk.RefTable))
			fb.WriteString(" (")
			fb.WriteString(strings.Join(qRefCols, ", "))
			fb.WriteByte(')')
			if fk.OnDelete != "" {
				fb.WriteString(" ON DELETE ")
				fb.WriteString(fk.OnDelete)
			}
			if fk.OnUpdate != "" {
				fb.WriteString(" ON UPDATE ")
				fb.WriteString(fk.OnUpdate)
			}
			if fk.Deferrable {
				fb.WriteString(" DEFERRABLE")
				if fk.InitiallyDeferred {
					fb.WriteString(" INITIALLY DEFERRED")
				}
			}
			colDefs = append(colDefs, fb.String())
		}
		colDefs = append(colDefs, formatShowCreateUniqueConstraints(meta.Indexes)...)
	} else if meta.Options.RowSchema == nil && collections.InferCollectionEngine(meta) == collections.EngineDocument &&
		len(documentDeclaredAndConstrainedColumns(meta)) > 0 {
		orderedCols := documentDeclaredAndConstrainedColumns(meta)
		var dcByName map[string]collections.DocumentColumnConstraint
		if meta.Options.DocumentConstraints != nil && len(meta.Options.DocumentConstraints.Columns) > 0 {
			dcByName = make(map[string]collections.DocumentColumnConstraint, len(meta.Options.DocumentConstraints.Columns))
			for _, cc := range meta.Options.DocumentConstraints.Columns {
				dcByName[cc.Name] = cc
			}
		}
		for _, colName := range orderedCols {
			if cc, ok := dcByName[colName]; ok {
				colDefs = append(colDefs, formatShowCreateRowColumnDefWithOptionsAndUserType(cc.ToRowColumnDef(), vectorDimsByCol, true, colUserTypes[colName]))
			} else if ut := colUserTypes[colName]; ut != "" {
				colDefs = append(colDefs, quoteShowCreateIdent(colName)+" "+formatShowCreateUserTypeName(ut))
			} else if declType := lookupDeclaredColumnType(meta.Options.DeclaredColumnTypes, colName); declType != "" {
				colDefs = append(colDefs, quoteShowCreateIdent(colName)+" "+declType)
			}
		}
		colDefs = append(colDefs, formatShowCreateUniqueConstraints(meta.Indexes)...)
	} else if meta.Options.DocumentConstraints != nil && len(meta.Options.DocumentConstraints.Columns) > 0 {
		for _, cc := range meta.Options.DocumentConstraints.Columns {
			colDefs = append(colDefs, formatShowCreateRowColumnDefWithOptionsAndUserType(cc.ToRowColumnDef(), vectorDimsByCol, true, colUserTypes[cc.Name]))
		}
		colDefs = append(colDefs, formatShowCreateUniqueConstraints(meta.Indexes)...)
	} else if layoutErr == nil && len(layout.Fields) > 0 {
		for _, field := range layout.Fields {
			typeStr := formatTypedStorageValueTypeForShowCreate(string(field.ValueType), field.VectorDims)
			if ut := colUserTypes[field.Name]; ut != "" {
				typeStr = formatShowCreateUserTypeName(ut)
			} else if rawDecl := declaredByCol[field.Name]; rawDecl != "" {
				if preserved, ok := formatPreservedShowCreateDeclaredType(rawDecl); ok {
					if preserved == "OID" || preserved == "DATE" || preserved == "UUID" ||
						isPreservedBitOrVarbitDeclaredType(preserved) ||
						preserved == "TIMESTAMP" || strings.HasPrefix(preserved, "TIMESTAMP(") ||
						preserved == "TIMESTAMPTZ" || strings.HasPrefix(preserved, "TIMESTAMPTZ(") ||
						preserved == "NUMERIC" || preserved == "DECIMAL" ||
						strings.HasPrefix(preserved, "NUMERIC(") || strings.HasPrefix(preserved, "DECIMAL(") {
						typeStr = preserved
					}
				}
			}
			def := quoteShowCreateIdent(field.Name) + " " + typeStr
			if !field.Nullable {
				def += " NOT NULL"
			}
			if field.Path != "" && field.Path != field.Name {
				def += " PATH '" + strings.ReplaceAll(field.Path, "'", "''") + "'"
			}
			colDefs = append(colDefs, def)
		}
	}
	if len(colDefs) > 0 {
		b.WriteString(" (")
		b.WriteString(strings.Join(colDefs, ", "))
		b.WriteString(")")
	} else if isExplicitZeroColumnTable(meta) {
		b.WriteString(" ()")
	}

	eng := collections.InferCollectionEngine(meta)
	if eng != "" {
		b.WriteString(" ENGINE = ")
		b.WriteString(string(eng))
	}

	orderBy := collections.CollectionOrderByColumns(meta)
	if len(orderBy) > 0 {
		quoted := make([]string, len(orderBy))
		for i, c := range orderBy {
			quoted[i] = quoteShowCreateIdent(c)
		}
		b.WriteString(" ORDER BY (")
		b.WriteString(strings.Join(quoted, ", "))
		b.WriteString(")")
	}

	var withOpts []string
	if eng == collections.EngineDocument {
		switch meta.Options.DocumentFormat {
		case collections.DocumentFormatJSON:
			withOpts = append(withOpts, "document_format = 'json'")
		case collections.DocumentFormatBSON:
			withOpts = append(withOpts, "document_format = 'bson'")
		}
		if meta.Options.DocumentConstraints != nil && len(meta.Options.DocumentConstraints.Columns) > 0 {
			orderedCols := documentDeclaredAndConstrainedColumns(meta)
			dcCols := meta.Options.DocumentConstraints.Columns
			if len(dcCols) < len(orderedCols) {
				quoted := make([]string, len(dcCols))
				for i, cc := range dcCols {
					quoted[i] = quoteShowCreateIdent(cc.Name)
				}
				withOpts = append(withOpts, "document_constraints = ("+strings.Join(quoted, ", ")+")")
			} else {
				needsExplicitDocConstraints := true
				for _, cc := range dcCols {
					if cc.PrimaryKey || cc.NotNull || cc.AutoIncrement || cc.DefaultExpr != "" {
						needsExplicitDocConstraints = false
						break
					}
				}
				if needsExplicitDocConstraints {
					withOpts = append(withOpts, "document_constraints = 'strict'")
				}
			}
		}
	} else if eng == collections.EngineHybrid && meta.Options.RowSchema == nil {
		switch meta.Options.DocumentFormat {
		case collections.DocumentFormatJSON:
			withOpts = append(withOpts, "document_format = 'json'")
		case collections.DocumentFormatBSON:
			withOpts = append(withOpts, "document_format = 'bson'")
		}
	} else if eng == collections.EngineColumn {
		if meta.Options.DocumentFormat == collections.DocumentFormatBSON {
			withOpts = append(withOpts, "document_format = 'bson'")
		}
		if cs := meta.Options.ColumnStore; cs != nil {
			if cs.RetainedPayload == collections.ColumnRetainedPayloadNone {
				withOpts = append(withOpts, "retained_payload = 'none'")
			}
			if cs.OmitPrimaryKeyIndex {
				withOpts = append(withOpts, "omit_primary_key_index = true")
			}
		}
	}
	if profile.Valid() && (profile != collections.CompressionBalanceAuto || defaultProfile != collections.CompressionBalanceAuto) {
		withOpts = append(withOpts, "compression_profile = '"+profile.String()+"'")
	}
	if len(withOpts) > 0 {
		b.WriteString(" WITH (")
		b.WriteString(strings.Join(withOpts, ", "))
		b.WriteByte(')')
	}

	return b.String()
}

type showCreateTableRows struct {
	table     string
	createDDL string
	done      bool
}

func (r *showCreateTableRows) Columns() []string { return []string{"Table", "Create Table"} }
func (r *showCreateTableRows) ColumnTypeDatabaseTypeName(index int) string {
	if index < 0 || index >= 2 {
		return ""
	}
	return "TEXT"
}
func (r *showCreateTableRows) Close() error { return nil }
func (r *showCreateTableRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = r.table
	dest[1] = r.createDDL
	return nil
}

func execShowCreateTableInTx(ctx context.Context, mgr *collections.CollectionManager, tx *collections.Transaction, table string) (driver.Rows, error) {
	return execShowCreateTableInTxWithDefault(ctx, mgr, tx, table, collections.CompressionBalanceAuto)
}

func validateShowCreateTableSupported(meta collections.CollectionMeta, colUserTypes map[string]string) error {
	if meta.Options.RowSchema == nil && collections.InferCollectionEngine(meta) == collections.EngineDocument {
		orderedCols := documentDeclaredAndConstrainedColumns(meta)
		var dcByName map[string]struct{}
		if meta.Options.DocumentConstraints != nil && len(meta.Options.DocumentConstraints.Columns) > 0 {
			dcByName = make(map[string]struct{}, len(meta.Options.DocumentConstraints.Columns))
			for _, cc := range meta.Options.DocumentConstraints.Columns {
				dcByName[cc.Name] = struct{}{}
			}
		}
		hasColumnType := func(colName string) bool {
			if _, ok := dcByName[colName]; ok {
				return true
			}
			if lookupDeclaredColumnType(meta.Options.DeclaredColumnTypes, colName) != "" {
				return true
			}
			return colUserTypes != nil && colUserTypes[colName] != ""
		}
		// Reject older ENGINE = document catalogs whose declared column types
		// were not persisted rather than emitting DDL that drops or rewrites
		// the declared column list.
		for _, colName := range orderedCols {
			if hasColumnType(colName) {
				continue
			}
			return &SQLStateError{
				Code:    "0A000",
				Message: fmt.Sprintf("SHOW CREATE TABLE does not support ENGINE = document table %q: column %q has no persisted SQL type metadata", meta.Name, colName),
			}
		}
		for _, idx := range meta.Indexes {
			if !idx.Constraint || !idx.Unique {
				continue
			}
			var keyCols []string
			if len(idx.Components) > 0 {
				keyCols = make([]string, len(idx.Components))
				for i, comp := range idx.Components {
					keyCols[i] = comp.Field
				}
			} else if idx.Field != "" {
				keyCols = []string{idx.Field}
			}
			for _, kc := range keyCols {
				if !hasColumnType(kc) {
					return &SQLStateError{
						Code:    "0A000",
						Message: fmt.Sprintf("SHOW CREATE TABLE does not yet support ENGINE = document table %q with UNIQUE constraints (column SQL types are not persisted)", meta.Name),
					}
				}
			}
		}
	}
	return nil
}

func resolveShowCreateColumnUserTypes(mgr *collections.CollectionManager, txTypeBindings map[string]map[string]string, table string) (map[string]string, error) {
	if txTypeBindings != nil {
		if cols, ok := txTypeBindings[table]; ok {
			return cols, nil
		}
	}
	if mgr == nil {
		return nil, nil
	}
	typesCol, err := mgr.OpenCollection(reservedTypesCollection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if typesCol == nil {
		return nil, nil
	}
	raw, err := typesCol.Get([]byte("col:" + table))
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, nil
	}
	var rec persistedTableTypeBindings
	if err := json.Unmarshal(raw, &rec); err != nil {
		return nil, fmt.Errorf("treedb/sql: decode type bindings for table %q: %w", table, err)
	}
	return rec.Columns, nil
}

func execShowCreateTableInTxWithDefault(ctx context.Context, mgr *collections.CollectionManager, tx *collections.Transaction, table string, defaultProfile collections.CompressionBalanceProfile) (driver.Rows, error) {
	return execShowCreateTableInTxWithDefaultAndTypes(ctx, mgr, tx, table, defaultProfile, nil)
}

func execShowCreateTableInTxWithDefaultAndTypes(ctx context.Context, mgr *collections.CollectionManager, tx *collections.Transaction, table string, defaultProfile collections.CompressionBalanceProfile, txTypeBindings map[string]map[string]string) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if tx != nil && tx.HasStagedDDL() {
		for _, st := range tx.StagedDDLCollections() {
			if st.Name != table {
				continue
			}
			if st.StagedDropped {
				return nil, fmt.Errorf("treedb/sql: table %q does not exist", table)
			}
			colUserTypes, err := resolveShowCreateColumnUserTypes(mgr, txTypeBindings, st.Meta.Name)
			if err != nil {
				return nil, err
			}
			if err := validateShowCreateTableSupported(st.Meta, colUserTypes); err != nil {
				return nil, err
			}
			return &showCreateTableRows{
				table:     st.Meta.Name,
				createDDL: formatShowCreateTableWithProfileAndDefaultAndTypes(st.Meta, lookupEffectiveTableCompressionProfile(mgr, st.Meta), defaultProfile, colUserTypes),
			}, nil
		}
	}
	return execShowCreateTableWithDefault(ctx, mgr, table, defaultProfile)
}

func execShowCreateTable(ctx context.Context, mgr *collections.CollectionManager, table string) (driver.Rows, error) {
	return execShowCreateTableWithDefault(ctx, mgr, table, collections.CompressionBalanceAuto)
}

func execShowCreateTableWithDefault(ctx context.Context, mgr *collections.CollectionManager, table string, defaultProfile collections.CompressionBalanceProfile) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if mgr == nil {
		return nil, fmt.Errorf("treedb/sql: nil CollectionManager")
	}
	col, err := mgr.OpenCollection(table)
	if err != nil {
		return nil, fmt.Errorf("treedb/sql: table %q does not exist: %w", table, err)
	}
	meta := col.Meta()
	colUserTypes, err := resolveShowCreateColumnUserTypes(mgr, nil, meta.Name)
	if err != nil {
		return nil, err
	}
	if err := validateShowCreateTableSupported(meta, colUserTypes); err != nil {
		return nil, err
	}
	return &showCreateTableRows{
		table:     meta.Name,
		createDDL: formatShowCreateTableWithProfileAndDefaultAndTypes(meta, lookupEffectiveTableCompressionProfile(mgr, meta), defaultProfile, colUserTypes),
	}, nil
}
