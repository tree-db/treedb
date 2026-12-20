package sql

import (
	"context"
	"fmt"
	"strings"

	"treedb.dev/query"
)

type resolvedPGIndexDef struct {
	schema string
	table  string
	name   string
	unique bool
	cols   []string
}

func (d resolvedPGIndexDef) formatCreateDDL() string {
	var b strings.Builder
	b.WriteString("CREATE ")
	if d.unique {
		b.WriteString("UNIQUE ")
	}
	b.WriteString("INDEX ")
	b.WriteString(viewIdent(d.name))
	b.WriteString(" ON ")
	b.WriteString(viewIdent(d.schema))
	b.WriteByte('.')
	b.WriteString(viewIdent(d.table))
	b.WriteString(" USING btree (")
	for i, col := range d.cols {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(viewIdent(col))
	}
	b.WriteByte(')')
	return b.String()
}

func evalPGGetIndexDef(ctx context.Context, args []query.Value) (query.Value, error) {
	if len(args) != 1 && len(args) != 3 {
		return query.Value{}, fmt.Errorf("%w: PG_GET_INDEXDEF requires 1 or 3 arguments", ErrSyntax)
	}
	for _, v := range args {
		if v.IsNullOrMissing() {
			return query.NullValue(), nil
		}
	}
	indexOID, err := pgCatalogArgAsInt64(args[0], "oid")
	if err != nil {
		return query.Value{}, err
	}
	colNo := int64(0)
	if len(args) == 3 {
		colNo, err = pgCatalogArgAsInt64(args[1], "integer")
		if err != nil {
			return query.Value{}, err
		}
		if _, err := pgCatalogArgAsBool(args[2]); err != nil {
			return query.Value{}, err
		}
	}
	c := catalogConn(ctx)
	if c == nil || c.connector == nil || c.connector.mgr == nil {
		return query.Value{}, schemaErr("0A000", "pg_get_indexdef needs a live catalog")
	}
	cols, views, err := listCatalogUserCollections(ctx, c.connector.mgr)
	if err != nil {
		return query.Value{}, err
	}
	oids := buildCatalogOIDAllocator(cols, views)

	var found *resolvedPGIndexDef
	for _, meta := range cols {
		schema, relName := splitCatalogRelationName(meta.Name)
		if meta.Options.RowSchema != nil {
			for _, sc := range meta.Options.RowSchema.Columns {
				if sc.PrimaryKey {
					if oids.get("pkey", meta.Name) == indexOID {
						found = &resolvedPGIndexDef{
							schema: schema,
							table:  relName,
							name:   relName + "_pkey",
							unique: true,
							cols:   []string{sc.Name},
						}
					}
					break
				}
			}
			if found != nil {
				break
			}
		}
		for _, idx := range meta.Indexes {
			if oids.get("index", meta.Name+"."+idx.Name) == indexOID {
				var idxCols []string
				if len(idx.Components) > 0 {
					idxCols = make([]string, 0, len(idx.Components))
					for _, comp := range idx.Components {
						idxCols = append(idxCols, comp.Field)
					}
				} else if idx.Field != "" {
					idxCols = []string{idx.Field}
				}
				found = &resolvedPGIndexDef{
					schema: schema,
					table:  relName,
					name:   idx.Name,
					unique: idx.Unique,
					cols:   idxCols,
				}
				break
			}
		}
		if found != nil {
			break
		}
		for _, idx := range meta.TextIndexes {
			if oids.get("index", meta.Name+"."+idx.Name) == indexOID {
				idxCols := make([]string, 0, len(idx.Fields))
				for _, f := range idx.Fields {
					idxCols = append(idxCols, f.Field)
				}
				found = &resolvedPGIndexDef{
					schema: schema,
					table:  relName,
					name:   idx.Name,
					unique: false,
					cols:   idxCols,
				}
				break
			}
		}
		if found != nil {
			break
		}
	}
	if found == nil {
		return query.NullValue(), nil
	}
	if colNo == 0 {
		return query.StringValue(found.formatCreateDDL()), nil
	}
	if colNo < 1 || colNo > int64(len(found.cols)) {
		return query.NullValue(), nil
	}
	return query.StringValue(viewIdent(found.cols[colNo-1])), nil
}
