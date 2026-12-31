package sql

import (
	"context"
	"crypto/rand"
	"database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"treedb.dev/collections"
	"treedb.dev/query"
)

// Share the connection's existing session lookup context. View resolution
// must use this statement's search path and transaction, including savepoints.
type catalogKey struct{}
type catalogContext struct {
	context.Context
	conn   *sqlConn
	lookup func(string) (string, bool)
}

func (c *catalogContext) Value(key any) any {
	switch key.(type) {
	case sessionParamLookupCtxKey:
		return c.lookup
	case catalogKey:
		return c.conn
	}
	return c.Context.Value(key)
}

func catalogConn(ctx context.Context) *sqlConn {
	if ctx == nil {
		return nil
	}
	c, _ := ctx.Value(catalogKey{}).(*sqlConn)
	return c
}

func viewTx(ctx context.Context, mgr *collections.CollectionManager) *collections.Transaction {
	if c := catalogConn(ctx); c != nil && c.connector.mgr == mgr {
		return c.activeTx
	}
	return nil
}

func readViewRecord(ctx context.Context, mgr *collections.CollectionManager, name string) ([]byte, error) {
	if tx := viewTx(ctx, mgr); tx != nil {
		// Check catalog existence before allocating []byte(name): tx.Get's
		// documentID parameter escapes to the heap, so short-circuiting here
		// keeps the common no-views path strictly zero-allocation.
		exists, err := tx.CollectionExistsInTx(reservedViewsCollection)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, nil
		}
		b, err := tx.Get(reservedViewsCollection, []byte(name))
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, nil
		}
		return b, err
	}
	col, err := mgr.OpenCollection(reservedViewsCollection)
	if errors.Is(err, collections.ErrCollectionNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return col.Get([]byte(name))
}

// View definitions are regular JSON records. Use the same transaction for
// the metadata collection and its documents, including on first CREATE.
func (c *sqlConn) writeViewInTx(ctx context.Context, create *CreateViewStmt, drop *DropViewStmt) (driver.Result, error) {
	tx := c.activeTx
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	exists, err := tx.CollectionExistsInTx(reservedViewsCollection)
	if err != nil {
		return nil, err
	}
	if drop != nil {
		var deleted bool
		if exists {
			deleted, err = tx.Delete(reservedViewsCollection, []byte(drop.Name))
		}
		if err != nil {
			return nil, err
		}
		if deleted {
			c.txDDLOps = append(c.txDDLOps, txDDLOp{kind: txDDLOpDropView, table: drop.Name})
		}
		if !deleted && !drop.IfExists {
			return nil, schemaErr("42P01", "view %q does not exist", drop.Name)
		}
		return driver.RowsAffected(0), nil
	}
	name := create.Name
	if err := collections.ValidateCollectionName(name); err != nil {
		return nil, err
	}
	if isReservedInternalCollection(name) {
		return nil, schemaErr("42939", "reserved view name %q", name)
	}
	table, err := tx.CollectionExistsInTx(name)
	if err != nil {
		return nil, err
	}
	if table {
		return nil, schemaErr("42P07", "relation %q already exists", name)
	}
	if metas, lErr := c.txIndexCatalogMetas(); lErr != nil {
		return nil, lErr
	} else {
		viewSchema := relationSchemaQualifier(name)
		viewBare := bareTableQualifier(name)
		for _, m := range metas {
			if isReservedInternalCollection(m.Name) || relationSchemaQualifier(m.Name) != viewSchema {
				continue
			}
			if pkName, ok := metaPrimaryKeyRelationName(m); ok && pkName == viewBare {
				return nil, schemaErr("42P07", "relation %q already exists", viewBare)
			}
			for _, idx := range m.Indexes {
				if idx.Constraint && idx.Name == viewBare {
					return nil, schemaErr("42P07", "relation %q already exists", viewBare)
				}
			}
		}
	}
	if !exists {
		if err := tx.StageCreateCollection(collections.CollectionMeta{Name: reservedViewsCollection, Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON}}); err != nil {
			// A concurrent CREATE VIEW may have initialized the shared catalog
			// since the existence check. Only adopt a compatible container.
			if meta, checkErr := tx.Meta(reservedViewsCollection); checkErr != nil || meta.Options.DocumentFormat != collections.DocumentFormatJSON {
				return nil, err
			}
		}
	}
	id := []byte(name)
	old, err := tx.Get(reservedViewsCollection, id)
	if err != nil {
		return nil, err
	}
	if len(old) > 0 && !create.OrReplace {
		return nil, schemaErr("42P07", "relation %q already exists", name)
	}
	doc, err := encodeViewRecord(ctx, c.connector.mgr, create, old)
	if err != nil {
		return nil, err
	}
	if len(old) > 0 {
		_, err = tx.Replace(reservedViewsCollection, id, doc)
	} else {
		_, err = tx.Insert(reservedViewsCollection, id, doc)
	}
	if err == nil {
		c.txDDLOps = append(c.txDDLOps, txDDLOp{kind: txDDLOpCreateView, table: name})
	}
	return driver.RowsAffected(0), err
}

// Runtime NULL values lose their cast target. Resolve known argument types
// from the original call, including typed NULL, before applying strictness.
func checkViewSignature(args []Expr) error {
	var types [2]string
	for i, arg := range args {
		switch x := arg.(type) {
		case *CastExpr:
			t, err := normalizeCastTargetType(x.TargetType)
			if err != nil {
				return err
			}
			if isTextOrVarcharNormTarget(t) || strings.HasPrefix(t, "CHAR(") {
				t = "TEXT"
			}
			types[i] = t
		case *LiteralExpr:
			switch x.Val.Kind {
			case query.KindInt64, query.KindUint64:
				types[i] = "INT4"
			case query.KindBool:
				types[i] = "BOOL"
			}
		}
	}
	switch types[0] {
	case "", "OID", "REGCLASS", "INT2", "INT4", "INT64", "TEXT":
	default:
		return schemaErr("42883", "pg_get_viewdef has no overload for %s", types[0])
	}
	switch types[1] {
	case "", "BOOL":
		return nil
	case "INT2", "INT4":
		if types[0] != "TEXT" {
			return nil // OID wrap width is handled at evaluation.
		}
	}
	return schemaErr("42883", "pg_get_viewdef(%s,%s) does not exist", types[0], types[1])
}

func viewNameParts(rel string) ([]string, error) {
	lexer := NewLexer(rel)
	var parts []string
	for {
		t := lexer.Next()
		switch {
		case t.Kind == TokQuotedIdent && t.Quote == '"' && t.Raw != "":
			parts = append(parts, unescapeSQLQuote(t.Raw, t.Quote))
		case t.Raw != "" && t.Kind != TokError && isIdentStart(t.Raw[0]) && t.Quote == 0:
			parts = append(parts, strings.ToLower(t.Raw))
		default:
			return nil, schemaErr("42602", "invalid relation name")
		}
		switch lexer.Next().Kind {
		case TokEOF:
			return parts, nil
		case TokDot:
			if len(parts) == 2 {
				return nil, schemaErr("0A000", "cross-database relation names are unsupported")
			}
		default:
			return nil, schemaErr("42602", "invalid relation name")
		}
	}
}

// Include staged tables when resolving names and deciding whether the
// deparsed source needs a schema qualifier.
func visibleViewRelation(ctx context.Context, mgr *collections.CollectionManager, path []string, rel string) (string, bool, error) {
	tx := viewTx(ctx, mgr)
	if normalizeVirtualCatalogName(rel) != "" {
		return rel, true, nil
	}
	for _, raw := range path {
		schema := expandSearchPathEntry(raw)
		if schema == "" || schema == "pg_catalog" {
			continue
		}
		name := rel
		if schema != "public" {
			name = schema + "." + rel
		}
		if tx != nil {
			ok, err := tx.CollectionExistsInTx(name)
			if ok || err != nil {
				return name, ok, err
			}
		} else if _, err := mgr.OpenCollection(name); err == nil {
			return name, true, nil
		} else if !errors.Is(err, collections.ErrCollectionNotFound) {
			return "", false, err
		}
		if data, err := readViewRecord(ctx, mgr, name); len(data) > 0 || err != nil {
			return name, len(data) > 0, err
		}
	}
	return rel, false, nil
}

func pgViewDef(ctx context.Context, args []query.Value, regclass bool) (query.Value, error) {
	for _, v := range args {
		if v.IsNullOrMissing() {
			return query.NullValue(), nil
		}
	}
	c := catalogConn(ctx)
	if c == nil {
		return query.Value{}, schemaErr("0A000", "pg_get_viewdef needs a live catalog")
	}
	mgr := c.connector.mgr
	path := c.currentSearchPath()
	pretty := false
	if len(args) == 2 {
		if args[1].Kind == query.KindString {
			switch strings.ToLower(strings.TrimSpace(args[1].AsString())) {
			case "t", "tr", "tru", "true", "y", "ye", "yes", "on", "1":
				pretty = true
			case "f", "fa", "fal", "fals", "false", "n", "no", "of", "off", "0":
				pretty = false
			default:
				return query.Value{}, schemaErr("22P02", "invalid input syntax for type boolean")
			}
		} else if args[1].Kind != query.KindBool {
			if args[0].Kind == query.KindString {
				return query.Value{}, schemaErr("42883", "pg_get_viewdef(text,integer) does not exist")
			}
			return query.Value{}, schemaErr("0A000", "pg_get_viewdef wrap width is unsupported")
		} else {
			pretty = args[1].Bool
		}
	}
	var name string
	arg := args[0]
	if regclass && arg.Kind == query.KindString {
		if oid, err := strconv.ParseUint(arg.AsString(), 10, 32); err == nil {
			arg = query.Int64Value(int64(oid))
		}
	}
	if arg.Kind == query.KindString {
		rel := strings.TrimSpace(args[0].AsString())
		parts, err := viewNameParts(rel)
		if err != nil {
			return query.Value{}, err
		}
		var found bool
		if len(parts) == 2 {
			name = strings.Join(parts, ".")
			if parts[0] == "public" {
				name = parts[1]
			}
			found = true
		} else {
			name, found, err = visibleViewRelation(ctx, mgr, path, parts[0])
			if err != nil {
				return query.Value{}, err
			}
		}
		if !found {
			return query.Value{}, schemaErr("42P01", "relation %q does not exist", rel)
		}
	} else {
		oid, err := pgCatalogArgAsInt64(arg, "oid")
		if err != nil {
			return query.Value{}, err
		}
		cols, views, err := listCatalogUserCollections(ctx, mgr)
		if err != nil {
			return query.Value{}, err
		}
		alloc := buildCatalogOIDAllocator(cols, views)
		for _, view := range views {
			v := view.name
			if alloc.get("view", v) == oid {
				name = v
				break
			}
		}
		if name == "" {
			return query.NullValue(), nil
		}
	}
	sel, ok, err := lookupBoundView(ctx, mgr, name, true)
	if err != nil {
		return query.Value{}, err
	}
	if !ok {
		if normalizeVirtualCatalogName(name) != "" {
			return query.NullValue(), nil
		}
		if tx := viewTx(ctx, mgr); tx != nil {
			exists, err := tx.CollectionExistsInTx(name)
			if err != nil {
				return query.Value{}, err
			}
			if exists {
				return query.NullValue(), nil
			}
		} else if _, err := mgr.OpenCollection(name); err == nil {
			return query.NullValue(), nil
		} else if !errors.Is(err, collections.ErrCollectionNotFound) {
			return query.Value{}, err
		}
		return query.Value{}, schemaErr("42P01", "relation %q does not exist", name)
	}
	text, err := renderView(ctx, mgr, path, sel, pretty)
	return query.StringValue(text), err
}

func viewIdent(s string) string {
	ok := len(s) > 0
	for i, c := range s {
		if !(c >= 'a' && c <= 'z' || c == '_' || i > 0 && c >= '0' && c <= '9') {
			ok = false
			break
		}
	}
	// PostgreSQL REL_17_12 src/include/parser/kwlist.h. quote_identifier
	// quotes every keyword category except UNRESERVED_KEYWORD.
	switch s {
	case "all", "analyse", "analyze", "and", "any", "array", "as",
		"asc", "asymmetric", "authorization", "between", "bigint", "binary", "bit",
		"boolean", "both", "case", "cast", "char", "character", "check",
		"coalesce", "collate", "collation", "column", "concurrently", "constraint", "create",
		"cross", "current_catalog", "current_date", "current_role", "current_schema", "current_time", "current_timestamp",
		"current_user", "dec", "decimal", "default", "deferrable", "desc", "distinct",
		"do", "else", "end", "except", "exists", "extract", "false",
		"fetch", "float", "for", "foreign", "freeze", "from", "full",
		"grant", "greatest", "group", "grouping", "having", "ilike", "in",
		"initially", "inner", "inout", "int", "integer", "intersect", "interval",
		"into", "is", "isnull", "join", "json", "json_array", "json_arrayagg",
		"json_exists", "json_object", "json_objectagg", "json_query", "json_scalar", "json_serialize", "json_table",
		"json_value", "lateral", "leading", "least", "left", "like", "limit",
		"localtime", "localtimestamp", "merge_action", "national", "natural", "nchar", "none",
		"normalize", "not", "notnull", "null", "nullif", "numeric", "offset",
		"on", "only", "or", "order", "out", "outer", "overlaps",
		"overlay", "placing", "position", "precision", "primary", "real", "references",
		"returning", "right", "row", "select", "session_user", "setof", "similar",
		"smallint", "some", "substring", "symmetric", "system_user", "table", "tablesample",
		"then", "time", "timestamp", "to", "trailing", "treat", "trim",
		"true", "union", "unique", "user", "using", "values", "varchar",
		"variadic", "verbose", "when", "where", "window", "with", "xmlattributes",
		"xmlconcat", "xmlelement", "xmlexists", "xmlforest", "xmlnamespaces", "xmlparse", "xmlpi",
		"xmlroot", "xmlserialize", "xmltable":
		ok = false
	}
	if ok {
		return s
	}
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

func viewExpr(e Expr, source string) (string, error) {
	switch x := e.(type) {
	case *IdentExpr:
		if len(x.Parts) == 1 || (len(x.Parts) == 2 && x.Parts[0] == source) {
			return viewIdent(x.Parts[len(x.Parts)-1]), nil
		}
	case *LiteralExpr:
		v := x.Val
		switch v.Kind {
		case query.KindString:
			return "'" + strings.ReplaceAll(v.AsString(), "'", "''") + "'::text", nil
		case query.KindInt64:
			return strconv.FormatInt(v.I64, 10), nil
		case query.KindUint64:
			return strconv.FormatUint(v.U64, 10), nil
		case query.KindBool:
			return strconv.FormatBool(v.Bool), nil
		}
		if v.IsNullOrMissing() {
			return "NULL::text", nil
		}
	case *BinaryExpr:
		op := x.Op.String()
		switch op {
		case "==":
			op = "="
		case "!=":
			op = "<>"
		case ">", ">=", "<", "<=":
		default:
			return "", schemaErr("0A000", "unsupported view predicate")
		}
		if _, nested := x.Left.(*BinaryExpr); nested {
			return "", schemaErr("0A000", "nested view predicate")
		}
		if _, nested := x.Right.(*BinaryExpr); nested {
			return "", schemaErr("0A000", "nested view predicate")
		}
		// A comparison coerces unknown constants to the other operand's
		// type. Preserve that context instead of forcing a text comparison.
		operand := func(e Expr) (string, error) {
			if lit, ok := e.(*LiteralExpr); ok {
				if lit.Val.IsNullOrMissing() {
					return "NULL", nil
				}
				if lit.Val.Kind == query.KindString {
					return "'" + strings.ReplaceAll(lit.Val.AsString(), "'", "''") + "'", nil
				}
			}
			return viewExpr(e, source)
		}
		l, err := operand(x.Left)
		if err != nil {
			return "", err
		}
		r, err := operand(x.Right)
		if err != nil {
			return "", err
		}
		return l + " " + op + " " + r, nil
	}
	return "", schemaErr("0A000", "unsupported pg_get_viewdef expression %T", e)
}

func viewSourceMeta(ctx context.Context, mgr *collections.CollectionManager, name string) (collections.CollectionMeta, error) {
	if tx := viewTx(ctx, mgr); tx != nil {
		return tx.Meta(name)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		return collections.CollectionMeta{}, err
	}
	return col.Meta(), nil
}

func validateViewStars(sel *SelectStmt) error {
	if sel.Join != nil || len(sel.ExtraJoins) > 0 || sel.Unnest != nil || sel.From.Name == "" {
		return nil
	}
	for _, it := range sel.Select {
		if it.Star && it.Expr != nil {
			q, ok := starQualifier(it)
			if !ok || !sourceMatchesStarQualifier(q, sel.From.Alias, sel.From.Name) {
				return schemaErr("42P01", "missing FROM-clause entry for table %q", q)
			}
		}
	}
	return nil
}

func renderView(ctx context.Context, mgr *collections.CollectionManager, path []string, s *SelectStmt, pretty bool) (string, error) {
	schema, source := splitCatalogRelationName(s.From.Name)
	if s.From.quotedRelation != "" {
		schema, source = s.From.quotedSchema, s.From.quotedRelation
	}
	if s.Join != nil || len(s.ExtraJoins) > 0 || s.Unnest != nil ||
		s.From.Subquery != nil || s.From.TableFunc != nil ||
		(s.From.Alias != "" && s.From.Alias != source) || len(s.From.ColumnAliases) > 0 ||
		len(s.With) > 0 || s.Distinct || s.setOp != nil || s.recursive != nil ||
		len(s.Values) > 0 || s.Limit != nil || s.Offset != nil || s.Having != nil ||
		len(s.OrderBy) > 0 || len(s.GroupBy) > 0 || s.Locking != nil {
		return "", schemaErr("0A000", "pg_get_viewdef supports simple SELECT views")
	}
	var items []string
	for _, item := range s.Select {
		if item.Star {
			// Only declared columns belong in the SQL projection. pg_attribute
			// also exposes an implicit document key on some tables.
			meta, err := viewSourceMeta(ctx, mgr, s.From.Name)
			if errors.Is(err, collections.ErrCollectionNotFound) {
				return "", schemaErr("0A000", "view star requires a stored table")
			}
			if err != nil {
				return "", err
			}
			if meta.Options.RowSchema == nil && meta.Options.DeclaredColumns == nil && (meta.Options.DocumentConstraints == nil || len(meta.Options.DocumentConstraints.Columns) == 0) {
				return "", schemaErr("0A000", "view star requires a declared schema")
			}
			cols := catalogColumnsForMeta(meta)
			if len(cols) == 0 {
				return "", schemaErr("0A000", "view star has no fixed columns")
			}
			for _, col := range cols {
				items = append(items, viewIdent(col.name))
			}
			continue
		}
		v, err := viewExpr(item.Expr, source)
		if err != nil {
			return "", err
		}
		alias := item.Alias
		if id, ok := item.Expr.(*IdentExpr); ok {
			if alias == id.Parts[len(id.Parts)-1] {
				alias = ""
			}
		} else if alias == "" {
			alias = "?column?"
		}
		if alias != "" {
			v += " AS " + viewIdent(alias)
		}
		items = append(items, v)
	}
	sql := " SELECT " + strings.Join(items, ",\n    ")
	if full := s.From.Name; full != "" {
		rel := source
		visible, found, err := visibleViewRelation(ctx, mgr, path, rel)
		if err != nil {
			return "", err
		}
		name := viewIdent(rel)
		if !found || visible != full {
			name = viewIdent(schema) + "." + name
		}
		sql += "\n   FROM " + name
	}
	if s.Where != nil {
		w, err := viewExpr(s.Where, source)
		if err != nil {
			return "", err
		}
		if _, binary := s.Where.(*BinaryExpr); binary && !pretty {
			w = "(" + w + ")"
		}
		sql += "\n  WHERE " + w
	}
	return sql + ";", nil
}

// New view identities occupy a range separate from name-derived catalog
// entries. A replacement keeps its identity. Older records keep the
// legacy allocator until they are dropped.
func encodeViewRecord(ctx context.Context, mgr *collections.CollectionManager, stmt *CreateViewStmt, old []byte) ([]byte, error) {
	rec := persistedViewRecord{Name: stmt.Name, SQL: stmt.QuerySQL, SearchPath: stmt.SearchPath}
	if len(old) > 0 {
		var prior persistedViewRecord
		if err := json.Unmarshal(old, &prior); err != nil {
			return nil, err
		}
		rec.OID = prior.OID
	} else {
		var buf [4]byte
		if _, err := rand.Read(buf[:]); err != nil {
			return nil, err
		}
		rec.OID = 0x50000000 + int64(binary.BigEndian.Uint32(buf[:])%0x30000000)
	}
	// Bind a simple source and its declared star once. Other shapes retain the
	// unsupported or late-bound execution path.
	parsed, err := Parse(stmt.QuerySQL)
	if err != nil {
		return nil, err
	}
	if sel, ok := parsed.(*SelectStmt); ok && sel.From.Name != "" && sel.Join == nil && len(sel.ExtraJoins) == 0 && sel.Unnest == nil && len(sel.From.ColumnAliases) == 0 && len(sel.With) == 0 && sel.setOp == nil {
		if err := validateViewStars(sel); err != nil {
			return nil, err
		}
		name := sel.From.Name
		if sel.From.quotedSchema == "" && len(stmt.SearchPath) > 0 {
			if resolved, ok, err := visibleViewRelation(ctx, mgr, stmt.SearchPath, name); err != nil {
				return nil, err
			} else if ok {
				name = resolved
			}
		}
		rec.BoundSource = name
		for _, item := range sel.Select {
			if !item.Star {
				continue
			}
			meta, err := viewSourceMeta(ctx, mgr, name)
			if err != nil && !errors.Is(err, collections.ErrCollectionNotFound) {
				return nil, err
			}
			if err == nil && (meta.Options.RowSchema != nil || meta.Options.DeclaredColumns != nil || (meta.Options.DocumentConstraints != nil && len(meta.Options.DocumentConstraints.Columns) > 0)) {
				for _, c := range catalogColumnsForMeta(meta) {
					rec.StarColumns = append(rec.StarColumns, c.name)
				}
			}
			break
		}
	}
	return json.Marshal(rec)
}
