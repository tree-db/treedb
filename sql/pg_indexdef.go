package sql

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"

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
	kind                pgIndexKind
	schema              string
	table               string
	name                string
	unique              bool
	cols                []resolvedPGIndexCol
	partialFilter       *collections.IndexPartialFilter
	hasNonDefaultWeight bool
	lookupErr           error
	formatErr           error
	btreeOptions        []string
	textOptions         []string
	vectorOptions       []string
}

func (d resolvedPGIndexDef) formatCreateDDL() (string, error) {
	if d.formatErr != nil {
		return "", d.formatErr
	}
	if d.kind == pgIndexKindText && d.hasNonDefaultWeight {
		return "", schemaErr("0A000", "pg_get_indexdef does not support text index with non-default field weights")
	}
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
	b.WriteString(formatPGIndexIdent(d.name))
	b.WriteString(" ON ")
	if d.schema != "" {
		b.WriteString(formatPGIndexIdent(d.schema))
		b.WriteByte('.')
	}
	b.WriteString(formatPGIndexIdent(d.table))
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
	var opts []string
	switch d.kind {
	case pgIndexKindBtree:
		opts = d.btreeOptions
	case pgIndexKindText:
		opts = d.textOptions
	case pgIndexKindVector:
		opts = d.vectorOptions
	}
	if len(opts) > 0 {
		b.WriteString(" WITH (")
		b.WriteString(strings.Join(opts, ", "))
		b.WriteByte(')')
	}
	if d.kind == pgIndexKindBtree {
		where, err := formatPGIndexPartialFilter(d.partialFilter, d.table)
		if err != nil {
			return "", err
		}
		if where != "" {
			b.WriteString(" WHERE ")
			b.WriteString(where)
		}
	}
	return b.String(), nil
}

func formatPGIndexIdent(name string) string {
	switch name {
	case "if", "on", "unique", "btree", "text", "vector", "exists", "not", "where", "using", "with":
		return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
	}
	return viewIdent(name)
}

func formatPGSQLStringLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func formatPGIndexFieldPath(field, tableName string) string {
	parts := strings.Split(field, ".")
	if len(parts) > 1 && tableName != "" && strings.EqualFold(parts[0], tableName) {
		return viewIdent(field)
	}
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

func formatPGIndexPartialFilter(pf *collections.IndexPartialFilter, tableName string) (string, error) {
	if pf == nil || len(pf.Conditions) == 0 {
		return "", nil
	}
	hasNotNull := make(map[string]bool)
	for _, cond := range pf.Conditions {
		if cond.Op == collections.IndexPartialOpIsNull {
			if b, ok := cond.Value.(bool); ok && !b {
				hasNotNull[cond.Field] = true
			}
		}
	}
	notNullToConsume := make(map[string]bool)
	for _, cond := range pf.Conditions {
		if cond.Op != collections.IndexPartialOpNe {
			continue
		}
		if !hasNotNull[cond.Field] {
			return "", schemaErr("0A000", "pg_get_indexdef does not support nullable partial inequality predicate on %q", cond.Field)
		}
		notNullToConsume[cond.Field] = true
	}
	consumed := make([]bool, len(pf.Conditions))
	for i, cond := range pf.Conditions {
		if cond.Op == collections.IndexPartialOpIsNull && notNullToConsume[cond.Field] {
			if b, ok := cond.Value.(bool); ok && !b {
				consumed[i] = true
			}
		}
	}
	parts := make([]string, 0, len(pf.Conditions))
	for i, cond := range pf.Conditions {
		if consumed[i] {
			continue
		}
		col := formatPGIndexFieldPath(cond.Field, tableName)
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
		default:
			return "", schemaErr("0A000", "pg_get_indexdef does not support partial index operator %q", cond.Op)
		}
	}
	return strings.Join(parts, " AND "), nil
}

func defaultBtreeIndexValueType(meta collections.CollectionMeta, cols []resolvedPGIndexCol) collections.IndexValueType {
	if len(cols) == 1 && !cols[0].desc && meta.Options.RowSchema != nil {
		for _, rc := range meta.Options.RowSchema.Columns {
			if rc.Name == cols[0].name {
				switch rc.Type {
				case collections.RowColInt64:
					return collections.IndexValueInt64
				case collections.RowColFloat64:
					return collections.IndexValueDouble
				case collections.RowColBool:
					return collections.IndexValueBool
				case collections.RowColString:
					return collections.IndexValueString
				}
				break
			}
		}
	}
	return collections.IndexValueBSONOrderedV2
}

func buildBtreeIndexOptions(meta collections.CollectionMeta, idx collections.IndexDefinition, cols []resolvedPGIndexCol) ([]string, error) {
	if idx.StoragePolicy != collections.RootStorageDefault {
		return nil, schemaErr("0A000", "pg_get_indexdef does not support index storage policy %q", idx.StoragePolicy)
	}
	var opts []string
	if idx.ValueType != "" && idx.ValueType != defaultBtreeIndexValueType(meta, cols) {
		opts = append(opts, "value_type = "+formatPGSQLStringLiteral(string(idx.ValueType)))
	}
	if idx.MultiKey {
		opts = append(opts, "multi_key = true")
	}
	if idx.Sparse {
		opts = append(opts, "sparse = true")
	}
	if idx.ExpireAfterSeconds != nil {
		opts = append(opts, "expire_after_seconds = "+strconv.FormatInt(*idx.ExpireAfterSeconds, 10))
	}
	return opts, nil
}

func buildTextIndexOptions(idx collections.TextIndexDefinition) ([]string, error) {
	if idx.StoragePolicy != collections.RootStorageDefault {
		return nil, schemaErr("0A000", "pg_get_indexdef does not support text index storage policy %q", idx.StoragePolicy)
	}
	var opts []string
	if idx.Analyzer != "" {
		opts = append(opts, "analyzer = "+formatPGSQLStringLiteral(string(idx.Analyzer)))
	}
	if idx.StorePositions {
		opts = append(opts, "store_positions = true")
	}
	if idx.StoreOffsets {
		opts = append(opts, "store_offsets = true")
	}
	if ao := idx.AnalyzerOptions; ao != nil {
		if len(ao.StopWords) > 0 || ao.Stemmer != "" || len(ao.Synonyms) > 0 {
			return nil, schemaErr("0A000", "pg_get_indexdef does not support text index analyzer options beyond max_token_bytes")
		}
		if ao.MaxTokenBytes > 0 {
			opts = append(opts, "max_token_bytes = "+strconv.Itoa(ao.MaxTokenBytes))
		}
	}
	if idx.Version != "" && idx.Version != "v2" {
		opts = append(opts, "version = "+formatPGSQLStringLiteral(string(idx.Version)))
	}
	return opts, nil
}

func buildVectorIndexOptions(idx collections.VectorIndexDefinition) ([]string, error) {
	var opts []string
	if idx.Dimensions > 0 {
		opts = append(opts, "dimensions = "+strconv.Itoa(idx.Dimensions))
	}
	if metric := idx.Metric.String(); metric != "" {
		opts = append(opts, "metric = "+formatPGSQLStringLiteral(metric))
	}
	if idx.Strategy != "" {
		opts = append(opts, "strategy = "+formatPGSQLStringLiteral(string(idx.Strategy)))
	}
	if idx.M > 0 {
		opts = append(opts, "m = "+strconv.Itoa(idx.M))
	}
	if idx.EfConstruction > 0 {
		opts = append(opts, "ef_construction = "+strconv.Itoa(idx.EfConstruction))
	}
	if idx.EfSearch > 0 {
		opts = append(opts, "ef_search = "+strconv.Itoa(idx.EfSearch))
	}
	if idx.OnlineDeltaMaxVectors > 0 {
		opts = append(opts, "online_delta_max_vectors = "+strconv.Itoa(idx.OnlineDeltaMaxVectors))
	}
	if idx.Representation != "" {
		return nil, schemaErr("0A000", "pg_get_indexdef does not support vector index representation %q", idx.Representation)
	}
	if len(idx.QuantizedIndexes) > 0 {
		seen := make(map[string]struct{}, len(idx.QuantizedIndexes))
		for _, q := range idx.QuantizedIndexes {
			if q.Name != "" && q.Name != q.Codec {
				return nil, schemaErr("0A000", "pg_get_indexdef does not support custom quantized vector index name %q", q.Name)
			}
			if _, dup := seen[q.Codec]; dup {
				return nil, schemaErr("0A000", "pg_get_indexdef does not support duplicate quantized vector codec %q", q.Codec)
			}
			if q.ScalarU8Calibration != nil && *q.ScalarU8Calibration != *collections.DefaultScalarU8CalibrationConfig() {
				return nil, schemaErr("0A000", "pg_get_indexdef does not support non-default scalar_u8 calibration on quantized vector index %q", q.Name)
			}
			seen[q.Codec] = struct{}{}
		}
		if len(idx.QuantizedIndexes) == 1 {
			opts = append(opts, "quantization = "+formatPGSQLStringLiteral(idx.QuantizedIndexes[0].Codec))
		} else {
			codecs := make([]string, len(idx.QuantizedIndexes))
			for i, q := range idx.QuantizedIndexes {
				codecs[i] = formatPGSQLStringLiteral(q.Codec)
			}
			opts = append(opts, "quantization = ("+strings.Join(codecs, ", ")+")")
		}
	}
	return opts, nil
}

func putPGIndexDef(m map[int64]resolvedPGIndexDef, oid int64, def resolvedPGIndexDef) {
	if existing, exists := m[oid]; exists {
		if existing.lookupErr != nil {
			return
		}
		err := schemaErr("0A000", "pg_get_indexdef index OID %d collides between %q and %q", oid, existing.name, def.name)
		m[oid] = resolvedPGIndexDef{
			lookupErr: err,
			formatErr: err,
		}
		return
	}
	m[oid] = def
}

type pgIndexDefCache struct {
	once  sync.Once
	index map[int64]resolvedPGIndexDef
	err   error
}

func (cache *pgIndexDefCache) load(ctx context.Context) (map[int64]resolvedPGIndexDef, error) {
	cache.once.Do(func() {
		c := catalogConn(ctx)
		if c == nil || c.connector == nil || c.connector.mgr == nil {
			cache.err = schemaErr("0A000", "pg_get_indexdef needs a live catalog")
			return
		}
		cols, views, err := listCatalogUserCollections(ctx, c.connector.mgr)
		if err != nil {
			cache.err = err
			return
		}
		oids := buildCatalogOIDAllocator(cols, views)
		m := make(map[int64]resolvedPGIndexDef)
		for _, meta := range cols {
			schema, relName := splitCatalogRelationName(meta.Name)
			if strings.HasPrefix(strings.ToLower(meta.Name), "public.") {
				schema = ""
				relName = meta.Name
			}
			if meta.Options.RowSchema != nil {
				for _, sc := range meta.Options.RowSchema.Columns {
					if sc.PrimaryKey {
						putPGIndexDef(m, oids.get("pkey", meta.Name), resolvedPGIndexDef{
							kind:   pgIndexKindBtree,
							schema: schema,
							table:  relName,
							name:   relName + "_pkey",
							unique: true,
							cols:   []resolvedPGIndexCol{{name: sc.Name}},
						})
						break
					}
				}
			}
			for _, idx := range meta.Indexes {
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
				btreeOpts, btreeErr := buildBtreeIndexOptions(meta, idx, idxCols)
				putPGIndexDef(m, oids.get("index", catalogTableObjectKey(meta.Name, idx.Name)), resolvedPGIndexDef{
					kind:          pgIndexKindBtree,
					schema:        schema,
					table:         relName,
					name:          idx.Name,
					unique:        idx.Unique,
					cols:          idxCols,
					partialFilter: idx.PartialFilter,
					formatErr:     btreeErr,
					btreeOptions:  btreeOpts,
				})
			}
			for _, idx := range meta.TextIndexes {
				idxCols := make([]resolvedPGIndexCol, 0, len(idx.Fields))
				hasNonDefaultWeight := false
				for _, f := range idx.Fields {
					idxCols = append(idxCols, resolvedPGIndexCol{name: f.Field})
					if f.Weight != 0 && f.Weight != 1 {
						hasNonDefaultWeight = true
					}
				}
				textOpts, textErr := buildTextIndexOptions(idx)
				putPGIndexDef(m, oids.get("index", catalogTableObjectKey(meta.Name, idx.Name)), resolvedPGIndexDef{
					kind:                pgIndexKindText,
					schema:              schema,
					table:               relName,
					name:                idx.Name,
					cols:                idxCols,
					hasNonDefaultWeight: hasNonDefaultWeight,
					formatErr:           textErr,
					textOptions:         textOpts,
				})
			}
			for _, idx := range meta.VectorIndexes {
				var idxCols []resolvedPGIndexCol
				if idx.Field != "" {
					idxCols = []resolvedPGIndexCol{{name: idx.Field}}
				}
				vecOpts, vecErr := buildVectorIndexOptions(idx)
				putPGIndexDef(m, oids.get("index", catalogTableObjectKey(meta.Name, idx.Name)), resolvedPGIndexDef{
					kind:          pgIndexKindVector,
					schema:        schema,
					table:         relName,
					name:          idx.Name,
					cols:          idxCols,
					formatErr:     vecErr,
					vectorOptions: vecOpts,
				})
			}
		}
		cache.index = m
	})
	return cache.index, cache.err
}

func newPGGetIndexDefFunc(ctx context.Context) func([]query.Value) (query.Value, error) {
	var cache pgIndexDefCache
	return func(args []query.Value) (query.Value, error) {
		return evalPGGetIndexDefCached(ctx, &cache, args)
	}
}

func evalPGGetIndexDef(ctx context.Context, args []query.Value) (query.Value, error) {
	var cache pgIndexDefCache
	return evalPGGetIndexDefCached(ctx, &cache, args)
}

func evalPGGetIndexDefCached(ctx context.Context, cache *pgIndexDefCache, args []query.Value) (query.Value, error) {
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
	defs, err := cache.load(ctx)
	if err != nil {
		return query.Value{}, err
	}
	found, ok := defs[indexOID]
	if !ok {
		return query.NullValue(), nil
	}
	if found.lookupErr != nil {
		return query.Value{}, found.lookupErr
	}
	if colNo == 0 {
		ddl, err := found.formatCreateDDL()
		if err != nil {
			return query.Value{}, err
		}
		return query.StringValue(ddl), nil
	}
	if colNo < 1 || colNo > int64(len(found.cols)) {
		return query.NullValue(), nil
	}
	return query.StringValue(viewIdent(found.cols[colNo-1].name)), nil
}
