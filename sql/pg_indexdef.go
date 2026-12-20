package sql

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"treedb.dev/collections"
	"treedb.dev/query"
)

type pgIndexKind uint8

const (
	pgIndexKindBtree pgIndexKind = iota
	pgIndexKindText
	pgIndexKindVector
)

type resolvedPGIndexCol struct {
	name string
	desc bool
}

type resolvedPGIndexDef struct {
	kind          pgIndexKind
	schema        string
	table         string
	name          string
	unique        bool
	cols          []resolvedPGIndexCol
	partialFilter *collections.IndexPartialFilter
	textAnalyzer  string
	vectorDims    int
	vectorMetric  string
}

func (d resolvedPGIndexDef) formatCreateDDL() string {
	var b strings.Builder
	b.WriteString("CREATE ")
	switch d.kind {
	case pgIndexKindText:
		b.WriteString("TEXT INDEX ")
	case pgIndexKindVector:
		b.WriteString("VECTOR INDEX ")
	default:
		if d.unique {
			b.WriteString("UNIQUE ")
		}
		b.WriteString("INDEX ")
	}
	b.WriteString(viewIdent(d.name))
	b.WriteString(" ON ")
	b.WriteString(viewIdent(d.schema))
	b.WriteByte('.')
	b.WriteString(viewIdent(d.table))
	if d.kind == pgIndexKindBtree {
		b.WriteString(" USING btree (")
	} else {
		b.WriteString(" (")
	}
	for i, col := range d.cols {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(viewIdent(col.name))
		if d.kind == pgIndexKindBtree && col.desc {
			b.WriteString(" DESC")
		}
	}
	b.WriteByte(')')
	switch d.kind {
	case pgIndexKindBtree:
		if where := formatPGIndexPartialFilter(d.partialFilter); where != "" {
			b.WriteString(" WHERE ")
			b.WriteString(where)
		}
	case pgIndexKindText:
		if d.textAnalyzer != "" {
			b.WriteString(" WITH (analyzer = ")
			b.WriteString(formatPGSQLStringLiteral(d.textAnalyzer))
			b.WriteByte(')')
		}
	case pgIndexKindVector:
		var opts []string
		if d.vectorDims > 0 {
			opts = append(opts, "dimensions = "+strconv.Itoa(d.vectorDims))
		}
		if d.vectorMetric != "" {
			opts = append(opts, "metric = "+formatPGSQLStringLiteral(d.vectorMetric))
		}
		if len(opts) > 0 {
			b.WriteString(" WITH (")
			b.WriteString(strings.Join(opts, ", "))
			b.WriteByte(')')
		}
	}
	return b.String()
}

func formatPGSQLStringLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func formatPGIndexFieldPath(field string) string {
	parts := strings.Split(field, ".")
	for i, p := range parts {
		parts[i] = viewIdent(p)
	}
	return strings.Join(parts, ".")
}

func formatPGIndexScalarLiteral(v any) string {
	switch x := v.(type) {
	case nil:
		return "NULL"
	case bool:
		if x {
			return "true"
		}
		return "false"
	case int:
		return strconv.Itoa(x)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case float32:
		return strconv.FormatFloat(float64(x), 'g', -1, 32)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	case string:
		return formatPGSQLStringLiteral(x)
	default:
		return formatPGSQLStringLiteral(fmt.Sprint(x))
	}
}

func formatPGIndexPartialFilter(pf *collections.IndexPartialFilter) string {
	if pf == nil || len(pf.Conditions) == 0 {
		return ""
	}
	parts := make([]string, 0, len(pf.Conditions))
	for _, cond := range pf.Conditions {
		col := formatPGIndexFieldPath(cond.Field)
		switch cond.Op {
		case collections.IndexPartialOpEq:
			parts = append(parts, col+" = "+formatPGIndexScalarLiteral(cond.Value))
		case collections.IndexPartialOpNe:
			parts = append(parts, col+" <> "+formatPGIndexScalarLiteral(cond.Value))
		case collections.IndexPartialOpGt:
			parts = append(parts, col+" > "+formatPGIndexScalarLiteral(cond.Value))
		case collections.IndexPartialOpGte:
			parts = append(parts, col+" >= "+formatPGIndexScalarLiteral(cond.Value))
		case collections.IndexPartialOpLt:
			parts = append(parts, col+" < "+formatPGIndexScalarLiteral(cond.Value))
		case collections.IndexPartialOpLte:
			parts = append(parts, col+" <= "+formatPGIndexScalarLiteral(cond.Value))
		case collections.IndexPartialOpIn:
			lits := make([]string, len(cond.Values))
			for i, v := range cond.Values {
				lits[i] = formatPGIndexScalarLiteral(v)
			}
			parts = append(parts, col+" IN ("+strings.Join(lits, ", ")+")")
		case collections.IndexPartialOpIsNull:
			if b, ok := cond.Value.(bool); ok && !b {
				parts = append(parts, col+" IS NOT NULL")
			} else {
				parts = append(parts, col+" IS NULL")
			}
		case collections.IndexPartialOpExists:
			if b, ok := cond.Value.(bool); ok && !b {
				parts = append(parts, col+" IS NULL")
			} else {
				parts = append(parts, col+" IS NOT NULL")
			}
		default:
			parts = append(parts, fmt.Sprintf("%s %s %s", col, cond.Op, formatPGIndexScalarLiteral(cond.Value)))
		}
	}
	return strings.Join(parts, " AND ")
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
							kind:   pgIndexKindBtree,
							schema: schema,
							table:  relName,
							name:   relName + "_pkey",
							unique: true,
							cols:   []resolvedPGIndexCol{{name: sc.Name}},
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
				var idxCols []resolvedPGIndexCol
				if len(idx.Components) > 0 {
					idxCols = make([]resolvedPGIndexCol, 0, len(idx.Components))
					for _, comp := range idx.Components {
						idxCols = append(idxCols, resolvedPGIndexCol{
							name: comp.Field,
							desc: comp.Direction == collections.IndexDirectionDescending,
						})
					}
				} else if idx.Field != "" {
					idxCols = []resolvedPGIndexCol{{name: idx.Field}}
				}
				found = &resolvedPGIndexDef{
					kind:          pgIndexKindBtree,
					schema:        schema,
					table:         relName,
					name:          idx.Name,
					unique:        idx.Unique,
					cols:          idxCols,
					partialFilter: idx.PartialFilter,
				}
				break
			}
		}
		if found != nil {
			break
		}
		for _, idx := range meta.TextIndexes {
			if oids.get("index", meta.Name+"."+idx.Name) == indexOID {
				idxCols := make([]resolvedPGIndexCol, 0, len(idx.Fields))
				for _, f := range idx.Fields {
					idxCols = append(idxCols, resolvedPGIndexCol{name: f.Field})
				}
				found = &resolvedPGIndexDef{
					kind:         pgIndexKindText,
					schema:       schema,
					table:        relName,
					name:         idx.Name,
					cols:         idxCols,
					textAnalyzer: string(idx.Analyzer),
				}
				break
			}
		}
		if found != nil {
			break
		}
		for _, idx := range meta.VectorIndexes {
			if oids.get("index", meta.Name+"."+idx.Name) == indexOID {
				var idxCols []resolvedPGIndexCol
				if idx.Field != "" {
					idxCols = []resolvedPGIndexCol{{name: idx.Field}}
				}
				found = &resolvedPGIndexDef{
					kind:         pgIndexKindVector,
					schema:       schema,
					table:        relName,
					name:         idx.Name,
					cols:         idxCols,
					vectorDims:   idx.Dimensions,
					vectorMetric: idx.Metric.String(),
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
	return query.StringValue(viewIdent(found.cols[colNo-1].name)), nil
}
