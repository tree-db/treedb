package sql

import (
	"context"
	"database/sql/driver"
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
	if !exists {
		if err := tx.StageCreateCollection(collections.CollectionMeta{Name: reservedViewsCollection, Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON}}); err != nil {
			return nil, err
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
	doc, err := json.Marshal(persistedViewRecord{Name: name, SQL: create.QuerySQL, SearchPath: create.SearchPath})
	if err != nil {
		return nil, err
	}
	if len(old) > 0 {
		_, err = tx.Replace(reservedViewsCollection, id, doc)
	} else {
		_, err = tx.Insert(reservedViewsCollection, id, doc)
	}
	return driver.RowsAffected(0), err
}

func pgViewDef(ctx context.Context, args []query.Value) (query.Value, error) {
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
		if args[1].Kind != query.KindBool {
			if args[0].Kind == query.KindString {
				return query.Value{}, schemaErr("42883", "pg_get_viewdef(text,integer) does not exist")
			}
			return query.Value{}, schemaErr("0A000", "pg_get_viewdef wrap width is unsupported")
		}
		pretty = args[1].Bool
	}
	var name string
	if args[0].Kind == query.KindString {
		rel := strings.TrimSpace(args[0].AsString())
		parts := strings.Split(rel, ".")
		if len(parts) > 2 {
			return query.Value{}, schemaErr("0A000", "cross-database relation names are unsupported")
		}
		for i, p := range parts {
			if len(p) >= 2 && p[0] == '"' && p[len(p)-1] == '"' {
				parts[i] = strings.ReplaceAll(p[1:len(p)-1], `""`, `"`)
			} else {
				parts[i] = strings.ToLower(p)
			}
		}
		var found bool
		if len(parts) == 2 {
			name = strings.Join(parts, ".")
			if parts[0] == "public" {
				name = parts[1]
			}
			found = true
		} else {
			name, found = resolveExistingRelation(ctx, mgr, path, parts[0])
		}
		if !found {
			return query.Value{}, schemaErr("42P01", "relation %q does not exist", rel)
		}
	} else {
		oid, err := pgCatalogArgAsInt64(args[0], "oid")
		if err != nil {
			return query.Value{}, err
		}
		cols, views, err := listCatalogUserCollections(ctx, mgr)
		if err != nil {
			return query.Value{}, err
		}
		alloc := buildCatalogOIDAllocator(cols, views)
		for _, v := range views {
			if alloc.get("view", v) == oid {
				name = v
				break
			}
		}
		if name == "" {
			return query.NullValue(), nil
		}
	}
	sel, ok, err := LookupViewSelect(ctx, mgr, name)
	if err != nil {
		return query.Value{}, err
	}
	if !ok {
		if normalizeVirtualCatalogName(name) != "" {
			return query.NullValue(), nil
		}
		if _, err := mgr.OpenCollection(name); err == nil {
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
	switch s {
	case "select", "from", "where", "group", "by", "order", "table", "as", "null", "true", "false", "user", "limit", "default", "join", "with", "distinct":
		ok = false
	}
	if ok {
		return s
	}
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

func viewExpr(e Expr) (string, error) {
	switch x := e.(type) {
	case *IdentExpr:
		if len(x.Parts) > 0 {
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
		l, err := viewExpr(x.Left)
		if err != nil {
			return "", err
		}
		r, err := viewExpr(x.Right)
		if err != nil {
			return "", err
		}
		return l + " " + op + " " + r, nil
	}
	return "", schemaErr("0A000", "unsupported pg_get_viewdef expression %T", e)
}

func renderView(ctx context.Context, mgr *collections.CollectionManager, path []string, s *SelectStmt, pretty bool) (string, error) {
	_, source := splitCatalogRelationName(s.From.Name)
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
			col, err := mgr.OpenCollection(s.From.Name)
			if errors.Is(err, collections.ErrCollectionNotFound) {
				return "", schemaErr("0A000", "view star requires a stored table")
			}
			if err != nil {
				return "", err
			}
			meta := col.Meta()
			if meta.Options.RowSchema == nil && meta.Options.DeclaredColumns == nil {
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
		v, err := viewExpr(item.Expr)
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
		schema, rel := splitCatalogRelationName(full)
		visible, found := resolveExistingRelation(ctx, mgr, path, rel)
		name := viewIdent(rel)
		if !found || visible != full {
			name = viewIdent(schema) + "." + name
		}
		sql += "\n   FROM " + name
	}
	if s.Where != nil {
		w, err := viewExpr(s.Where)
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
