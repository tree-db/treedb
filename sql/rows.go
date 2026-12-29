package sql

import (
	"database/sql/driver"
	"encoding/json"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"treedb.dev/collections"
	"treedb.dev/query"
)

type explainRows struct {
	plan query.ExplainPlan
	done bool
}

func newExplainRows(col *collections.Collection, plan query.ExplainPlan) *explainRows {
	if col != nil && len(plan.SelectedIndexes) > 0 {
		if meta := col.CachedMeta(); meta != nil && len(meta.VectorIndexes) > 0 {
			for _, selected := range plan.SelectedIndexes {
				for _, vi := range meta.VectorIndexes {
					if vi.Name != selected {
						continue
					}
					note := "vector_index=" + vi.Name + " metric=" + vi.Metric.String()
					if len(vi.QuantizedIndexes) > 0 {
						codecs := make([]string, 0, len(vi.QuantizedIndexes))
						for _, q := range vi.QuantizedIndexes {
							codec := q.Codec
							if codec == "" {
								codec = collections.QuantizedVectorCodecScalarU8
							}
							codecs = append(codecs, codec)
						}
						note += " quantized=" + strings.Join(codecs, ",")
					}
					plan.Notes = append(plan.Notes, note)
					break
				}
			}
		}
	}
	return &explainRows{plan: plan}
}

var (
	_ driver.RowsColumnTypeDatabaseTypeName = (*explainRows)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*showTablesRows)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*queryRows)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*streamedRows)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*showCreateTableRows)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*explainDMLRows)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*sessionShowRows)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*showSearchPathRows)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*memTableRows)(nil)
)

func canonicalRowColumnSQLType(col collections.RowColumnDef) string {
	if dt := rowDeclaredSQLType(col); dt != "" {
		return strings.ToUpper(strings.TrimSpace(dt))
	}
	if st, err := rowColumnTypeToSQLType(col.Type); err == nil {
		return st
	}
	return ""
}

const (
	smallRowSchemaLinearScanLimit = 16
	selectOutputTypesCacheSize    = 1024 // must be power of 2
)

type selectOutputTypesCacheEntry struct {
	sel       *SelectStmt
	metaPtr   *collections.CollectionMeta
	fromName  string
	fromAlias string
	outCols   []string
	colTypes  []string
}

var selectOutputTypesCacheTable [selectOutputTypesCacheSize]atomic.Pointer[selectOutputTypesCacheEntry]

func selectOutputTypesCacheSlot(sel *SelectStmt, metaPtr *collections.CollectionMeta) int {
	h := uint64(uintptr(unsafe.Pointer(sel))) ^ (uint64(uintptr(unsafe.Pointer(metaPtr))) * 0x9e3779b97f4a7c15)
	h ^= h >> 16
	return int(h & (selectOutputTypesCacheSize - 1))
}

func sqlLowerEqual(a, b string) bool {
	if len(a) == len(b) {
		for i := 0; i < len(a); i++ {
			ca, cb := a[i], b[i]
			if (ca | cb) >= 0x80 {
				return strings.ToLower(a) == strings.ToLower(b)
			}
			if ca == cb {
				continue
			}
			if ca >= 'A' && ca <= 'Z' {
				ca += 'a' - 'A'
			}
			if cb >= 'A' && cb <= 'Z' {
				cb += 'a' - 'A'
			}
			if ca != cb {
				return false
			}
		}
		return true
	}
	for i := 0; i < len(a); i++ {
		if a[i] >= 0x80 {
			return strings.ToLower(a) == strings.ToLower(b)
		}
	}
	for i := 0; i < len(b); i++ {
		if b[i] >= 0x80 {
			return strings.ToLower(a) == strings.ToLower(b)
		}
	}
	return false
}

func lookupSmallRowSchemaSQLType(cols []collections.RowColumnDef, name string) string {
	for i := len(cols) - 1; i >= 0; i-- {
		if sqlLowerEqual(cols[i].Name, name) {
			return canonicalRowColumnSQLType(cols[i])
		}
	}
	return ""
}

func inferCollectionOutputSQLTypes(col *collections.Collection, cols []string) []string {
	if col == nil || len(cols) == 0 {
		return nil
	}
	meta := col.CachedMeta()
	if meta == nil {
		return nil
	}
	hasRow := meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0
	hasCol := meta.Options.ColumnStore != nil && meta.Options.ColumnStore.Enabled && len(meta.Options.ColumnStore.Columns) > 0
	hasDocConstraints := meta.Options.DocumentConstraints != nil && len(meta.Options.DocumentConstraints.Columns) > 0
	if !hasRow && !hasCol && !hasDocConstraints {
		return nil
	}
	if hasRow && !hasCol && !hasDocConstraints && len(meta.Options.RowSchema.Columns) <= smallRowSchemaLinearScanLimit {
		rowCols := meta.Options.RowSchema.Columns
		out := make([]string, len(cols))
		anySet := false
		for i, name := range cols {
			if st := lookupSmallRowSchemaSQLType(rowCols, name); st != "" {
				out[i] = st
				anySet = true
			}
		}
		if !anySet {
			return nil
		}
		return out
	}
	lookup := make(map[string]string, len(cols))
	exactLookup := make(map[string]string, len(cols))
	setType := func(name, st string) {
		if st == "" {
			return
		}
		if exactLookup[name] == "" {
			exactLookup[name] = st
		}
		key := strings.ToLower(name)
		if lookup[key] == "" {
			lookup[key] = st
		}
	}
	if hasRow {
		for _, rc := range meta.Options.RowSchema.Columns {
			setType(rc.Name, canonicalRowColumnSQLType(rc))
		}
	}
	if hasDocConstraints {
		for _, cc := range meta.Options.DocumentConstraints.Columns {
			setType(cc.Name, canonicalRowColumnSQLType(cc.ToRowColumnDef()))
		}
	}
	if hasCol {
		for _, cs := range meta.Options.ColumnStore.Columns {
			name := cs.Name
			if name == "" {
				name = cs.Path
			}
			if st, err := typedFieldValueTypeToSQLType(string(cs.ValueType)); err == nil {
				setType(name, st)
			}
		}
	}
	out := make([]string, len(cols))
	anySet := false
	for i, name := range cols {
		st := exactLookup[name]
		if st == "" {
			st = lookup[strings.ToLower(name)]
		}
		if st != "" {
			out[i] = st
			anySet = true
		}
	}
	if !anySet {
		return nil
	}
	return out
}

func inferSelectOutputSQLTypes(col *collections.Collection, sel *SelectStmt, outCols []string) []string {
	if sel == nil {
		return inferCollectionOutputSQLTypes(col, outCols)
	}
	if col == nil || len(outCols) == 0 {
		return nil
	}
	metaPtr := col.CachedMeta()
	if metaPtr == nil {
		return nil
	}
	useCache := sel.ephemeralArena == nil
	var slot int
	if useCache {
		slot = selectOutputTypesCacheSlot(sel, metaPtr)
		if cached := selectOutputTypesCacheTable[slot].Load(); cached != nil &&
			cached.sel == sel &&
			cached.metaPtr == metaPtr &&
			cached.fromName == sel.From.Name &&
			cached.fromAlias == sel.From.Alias &&
			slices.Equal(cached.outCols, outCols) {
			return cached.colTypes
		}
	}

	meta := *metaPtr
	hasRow := meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0
	hasCol := meta.Options.ColumnStore != nil && meta.Options.ColumnStore.Enabled && len(meta.Options.ColumnStore.Columns) > 0
	hasDocConstraints := meta.Options.DocumentConstraints != nil && len(meta.Options.DocumentConstraints.Columns) > 0
	if !hasRow && !hasCol && !hasDocConstraints {
		if useCache {
			selectOutputTypesCacheTable[slot].Store(&selectOutputTypesCacheEntry{
				sel:       sel,
				metaPtr:   metaPtr,
				fromName:  sel.From.Name,
				fromAlias: sel.From.Alias,
				outCols:   slices.Clone(outCols),
				colTypes:  nil,
			})
		}
		return nil
	}

	var out []string
	anySet := false
	if hasRow && !hasCol && !hasDocConstraints && len(meta.Options.RowSchema.Columns) <= smallRowSchemaLinearScanLimit {
		rowCols := meta.Options.RowSchema.Columns
		primaryShort := sel.From.Name
		if dot := strings.LastIndexByte(primaryShort, '.'); dot >= 0 {
			primaryShort = primaryShort[dot+1:]
		}
		out = make([]string, len(outCols))
		outIdx := 0
		for _, item := range sel.Select {
			if outIdx >= len(outCols) {
				break
			}
			if item.Star {
				if isExplicitZeroColumnTable(meta) {
					continue
				}
				for _, rc := range rowCols {
					if outIdx >= len(outCols) {
						break
					}
					if st := canonicalRowColumnSQLType(rc); st != "" {
						out[outIdx] = st
						anySet = true
					}
					outIdx++
				}
				continue
			}
			if id, ok := item.Expr.(*IdentExpr); ok && id != nil && len(id.Parts) > 0 {
				switch len(id.Parts) {
				case 1:
					if st := lookupSmallRowSchemaSQLType(rowCols, id.Parts[0]); st != "" {
						out[outIdx] = st
						anySet = true
					}
				case 2:
					qual := id.Parts[0]
					if sqlLowerEqual(qual, sel.From.Name) || sqlLowerEqual(qual, primaryShort) || (sel.From.Alias != "" && sqlLowerEqual(qual, sel.From.Alias)) {
						if st := lookupSmallRowSchemaSQLType(rowCols, id.Parts[1]); st != "" {
							out[outIdx] = st
							anySet = true
						}
					}
				}
			}
			outIdx++
		}
	} else {
		lookup := make(map[string]string, len(outCols))
		exactLookup := make(map[string]string, len(outCols))
		setType := func(name, st string) {
			if st == "" {
				return
			}
			if exactLookup[name] == "" {
				exactLookup[name] = st
			}
			key := strings.ToLower(name)
			if lookup[key] == "" {
				lookup[key] = st
			}
		}
		getType := func(name string) string {
			if st := exactLookup[name]; st != "" {
				return st
			}
			return lookup[strings.ToLower(name)]
		}
		if hasRow {
			for _, rc := range meta.Options.RowSchema.Columns {
				setType(rc.Name, canonicalRowColumnSQLType(rc))
			}
		}
		if hasDocConstraints {
			for _, cc := range meta.Options.DocumentConstraints.Columns {
				setType(cc.Name, canonicalRowColumnSQLType(cc.ToRowColumnDef()))
			}
		}
		if hasCol {
			for _, cs := range meta.Options.ColumnStore.Columns {
				name := cs.Name
				if name == "" {
					name = cs.Path
				}
				if st, err := typedFieldValueTypeToSQLType(string(cs.ValueType)); err == nil {
					setType(name, st)
				}
			}
		}

		primaryLower := strings.ToLower(sel.From.Name)
		primaryShort := primaryLower
		if dot := strings.LastIndexByte(primaryShort, '.'); dot >= 0 {
			primaryShort = primaryShort[dot+1:]
		}
		aliasLower := strings.ToLower(sel.From.Alias)

		out = make([]string, len(outCols))
		outIdx := 0
		hasTypedStar := hasCol && (meta.Options.Engine == collections.EngineColumn || meta.Options.ColumnStore.OmitPrimaryKeyIndex)
		for _, item := range sel.Select {
			if outIdx >= len(outCols) {
				break
			}
			if item.Star {
				if isExplicitZeroColumnTable(meta) {
					continue
				}
				if hasRow {
					for _, rc := range meta.Options.RowSchema.Columns {
						if outIdx >= len(outCols) {
							break
						}
						if st := getType(rc.Name); st != "" {
							out[outIdx] = st
							anySet = true
						}
						outIdx++
					}
					continue
				}
				if hasTypedStar {
					if declared := documentDeclaredAndConstrainedColumns(meta); len(declared) > 0 {
						for _, colName := range declared {
							if outIdx >= len(outCols) {
								break
							}
							if st := getType(colName); st != "" {
								out[outIdx] = st
								anySet = true
							}
							outIdx++
						}
					} else {
						for _, cs := range meta.Options.ColumnStore.Columns {
							if outIdx >= len(outCols) {
								break
							}
							name := cs.Name
							if name == "" {
								name = cs.Path
							}
							if st := getType(name); st != "" {
								out[outIdx] = st
								anySet = true
							}
							outIdx++
						}
					}
					continue
				}
				if meta.Options.DocumentConstraints != nil && len(meta.Options.DocumentConstraints.Columns) > 0 {
					for _, colName := range documentDeclaredAndConstrainedColumns(meta) {
						if outIdx >= len(outCols) {
							break
						}
						if st := getType(colName); st != "" {
							out[outIdx] = st
							anySet = true
						}
						outIdx++
					}
					continue
				}
				// Document/hybrid table without RowSchema: compiler expands SELECT * to (_id, _doc).
				outIdx++ // _id: leave unset so value-kind fallback infers actual type
				if outIdx < len(outCols) {
					out[outIdx] = "TEXT" // _doc
					anySet = true
					outIdx++
				}
				continue
			}
			if id, ok := item.Expr.(*IdentExpr); ok && id != nil && len(id.Parts) > 0 {
				switch len(id.Parts) {
				case 1:
					if st := getType(id.Parts[0]); st != "" {
						out[outIdx] = st
						anySet = true
					}
				case 2:
					qual := strings.ToLower(id.Parts[0])
					if qual == primaryLower || qual == primaryShort || (aliasLower != "" && qual == aliasLower) {
						if st := getType(id.Parts[1]); st != "" {
							out[outIdx] = st
							anySet = true
						}
					}
				}
			}
			outIdx++
		}
	}
	if !anySet {
		out = nil
	}
	if useCache {
		selectOutputTypesCacheTable[slot].Store(&selectOutputTypesCacheEntry{
			sel:       sel,
			metaPtr:   metaPtr,
			fromName:  sel.From.Name,
			fromAlias: sel.From.Alias,
			outCols:   slices.Clone(outCols),
			colTypes:  out,
		})
	}
	return out
}

func sqlTypeNameFromQueryValueKind(k query.ValueKind) string {
	switch k {
	case query.KindBool:
		return "BOOLEAN"
	case query.KindInt64:
		return "BIGINT"
	case query.KindUint64:
		return "UBIGINT"
	case query.KindFloat64:
		return "DOUBLE PRECISION"
	case query.KindString:
		return "TEXT"
	case query.KindBytes:
		return "BYTEA"
	case query.KindArray, query.KindObject:
		return "JSONB"
	default:
		return ""
	}
}

func (r *explainRows) Columns() []string {
	return []string{"engine", "route", "selected_indexes", "pushed_predicates", "notes"}
}

func (r *explainRows) ColumnTypeDatabaseTypeName(index int) string {
	if index < 0 || index >= 5 {
		return ""
	}
	return "TEXT"
}

func (r *explainRows) Close() error {
	r.done = true
	return nil
}

func (r *explainRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = string(r.plan.Engine)
	dest[1] = string(r.plan.Route)
	dest[2] = strings.Join(r.plan.SelectedIndexes, ",")
	dest[3] = strings.Join(r.plan.PushedPredicates, ",")
	dest[4] = strings.Join(r.plan.Notes, "; ")
	return nil
}

type showTablesRows struct {
	tables []TableInfo
	pos    int
}

func (r *showTablesRows) Columns() []string {
	return []string{"name", "engine", "primary_layout", "document_format", "has_column_sidecars", "index_count"}
}

func (r *showTablesRows) ColumnTypeDatabaseTypeName(index int) string {
	switch index {
	case 0, 1, 2, 3:
		return "TEXT"
	case 4:
		return "BOOLEAN"
	case 5:
		return "BIGINT"
	default:
		return ""
	}
}

func (r *showTablesRows) Close() error {
	r.pos = len(r.tables)
	return nil
}

func (r *showTablesRows) Next(dest []driver.Value) error {
	if r.pos >= len(r.tables) {
		return io.EOF
	}
	t := r.tables[r.pos]
	r.pos++
	dest[0] = t.Name
	dest[1] = string(t.Engine)
	dest[2] = string(t.PrimaryLayout)
	dest[3] = string(t.DocumentFormat)
	dest[4] = t.HasColumnSidecars
	dest[5] = t.IndexCount
	return nil
}

type queryRows struct {
	cols            []string
	colTypes        []string
	rows            []query.Row
	pos             int
	joinExtracts    []joinFieldExtract
	asTextCols      []bool
	asPGArrayCols   []bool
	decodedJSONCols []bool
	postDistinct    bool
	postLimit       int
	postOffset      int
	seenDistinct    map[string]struct{}
	postSkipped     int
	postEmitted     int
	docColIdx       int
	docFormat       collections.DocumentFormat
	col             *collections.Collection
	mat             *collections.StoredDocumentJSONMaterializer
	matBuf          []byte
	releaseValues   func()
	pooled          bool
}

var queryRowsPool sync.Pool

func newQueryRows(cs *CompiledSelect, res *query.QueryResult) *queryRows {
	return newQueryRowsWithSelectPooledEx(cs, nil, res, nil, false)
}

func newQueryRowsPooled(cs *CompiledSelect, res *query.QueryResult, releaseValues func()) *queryRows {
	return newQueryRowsWithSelectPooledEx(cs, nil, res, releaseValues, false)
}

func newQueryRowsWithSelect(cs *CompiledSelect, sel *SelectStmt, res *query.QueryResult) *queryRows {
	return newQueryRowsWithSelectPooledEx(cs, sel, res, nil, false)
}

func newQueryRowsWithSelectPooled(cs *CompiledSelect, sel *SelectStmt, res *query.QueryResult, releaseValues func()) *queryRows {
	return newQueryRowsWithSelectPooledEx(cs, sel, res, releaseValues, false)
}

// newQueryRowsWithSelectPooledEx constructs a *queryRows. poolStruct MUST ONLY
// be true when the caller owns the returned *queryRows exclusively and
// guarantees Close() is invoked at most once (e.g., DirectSession / DirectRows).
// Arbitrary driver.Rows returned to external database/sql callers must keep
// poolStruct=false so double-Close() can never race with pool reuse.
func newQueryRowsWithSelectPooledEx(cs *CompiledSelect, sel *SelectStmt, res *query.QueryResult, releaseValues func(), poolStruct bool) *queryRows {
	cols := cs.Columns
	if len(cols) == 0 && res != nil {
		cols = res.Columns
	}
	var rows []query.Row
	if res != nil {
		rows = res.Rows
	}
	var seen map[string]struct{}
	if cs.PostDistinct {
		seen = make(map[string]struct{}, len(rows))
	}
	var qr *queryRows
	if poolStruct {
		if v := queryRowsPool.Get(); v != nil {
			qr = v.(*queryRows)
		}
	}
	if qr == nil {
		qr = &queryRows{}
	}
	*qr = queryRows{
		cols:            cols,
		colTypes:        inferSelectOutputSQLTypes(cs.Collection, sel, cols),
		rows:            rows,
		joinExtracts:    cs.JoinExtracts,
		asTextCols:      cs.AsTextCols,
		asPGArrayCols:   cs.AsPGArrayCols,
		decodedJSONCols: cs.DecodedJSONCols,
		postDistinct:    cs.PostDistinct,
		postLimit:       cs.PostLimit,
		postOffset:      cs.PostOffset,
		seenDistinct:    seen,
		docColIdx:       cs.DocColIdx,
		docFormat:       cs.DocFormat,
		col:             cs.Collection,
		releaseValues:   releaseValues,
		pooled:          poolStruct,
	}
	return qr
}

func (r *queryRows) Columns() []string {
	return r.cols
}

func (r *queryRows) ColumnTypeDatabaseTypeName(index int) string {
	if index < 0 || index >= len(r.cols) {
		return ""
	}
	if index < len(r.colTypes) && r.colTypes[index] != "" {
		return r.colTypes[index]
	}
	if len(r.joinExtracts) > 0 {
		for _, je := range r.joinExtracts {
			if je.OutColIdx != index {
				continue
			}
			for i := range r.rows {
				if je.SourceColIdx < 0 || je.SourceColIdx >= len(r.rows[i].Values) {
					continue
				}
				v := r.rows[i].Values[je.SourceColIdx]
				if je.Field != "" {
					v = lookupObjectPath(v, je.Field)
				}
				if st := sqlTypeNameFromQueryValueKind(v.Kind); st != "" {
					return st
				}
			}
			return ""
		}
	}
	for i := range r.rows {
		if index < len(r.rows[i].Values) {
			if st := sqlTypeNameFromQueryValueKind(r.rows[i].Values[index].Kind); st != "" {
				return st
			}
		}
	}
	return ""
}

func (r *queryRows) Close() error {
	var err error
	if r.mat != nil {
		err = r.mat.Close()
		r.mat = nil
	}
	r.rows = nil
	r.matBuf = nil
	if r.releaseValues != nil {
		release := r.releaseValues
		r.releaseValues = nil
		release()
	}
	if r.pooled {
		*r = queryRows{}
		queryRowsPool.Put(r)
	}
	return err
}

func (r *queryRows) Next(dest []driver.Value) error {
	if r.postDistinct {
		for {
			if r.postLimit > 0 && r.postEmitted >= r.postLimit {
				return io.EOF
			}
			if err := r.populateNextRow(dest); err != nil {
				return err
			}
			key := formatDistinctRowKey(dest)
			if _, dup := r.seenDistinct[key]; dup {
				continue
			}
			r.seenDistinct[key] = struct{}{}
			if r.postSkipped < r.postOffset {
				r.postSkipped++
				continue
			}
			r.postEmitted++
			return nil
		}
	}
	return r.populateNextRow(dest)
}

func formatDistinctRowKey(dest []driver.Value) string {
	var b strings.Builder
	for i, v := range dest {
		if i > 0 {
			b.WriteByte(0)
		}
		switch x := v.(type) {
		case nil:
			b.WriteString("N:")
		case bool:
			if x {
				b.WriteString("B:1")
			} else {
				b.WriteString("B:0")
			}
		case int64:
			b.WriteString("I:")
			b.WriteString(strconv.FormatInt(x, 10))
		case float64:
			b.WriteString("F:")
			b.WriteString(strconv.FormatFloat(x, 'g', -1, 64))
		case string:
			b.WriteString("S:")
			b.WriteString(strconv.Itoa(len(x)))
			b.WriteByte(':')
			b.WriteString(x)
		case []byte:
			b.WriteString("Y:")
			b.WriteString(strconv.Itoa(len(x)))
			b.WriteByte(':')
			b.Write(x)
		}
	}
	return b.String()
}

func (r *queryRows) populateNextRow(dest []driver.Value) error {
	if r.pos >= len(r.rows) {
		return io.EOF
	}
	row := r.rows[r.pos]
	r.pos++

	if len(r.joinExtracts) > 0 {
		for _, je := range r.joinExtracts {
			if je.OutColIdx >= len(dest) {
				continue
			}
			var v query.Value
			if je.SourceColIdx >= 0 && je.SourceColIdx < len(row.Values) {
				v = row.Values[je.SourceColIdx]
			}
			if je.Field != "" {
				v = lookupObjectPath(v, je.Field)
			}
			if je.OutColIdx == r.docColIdx {
				dv, err := r.formatDocValue(v)
				if err != nil {
					return err
				}
				dest[je.OutColIdx] = dv
				continue
			}
			var dv driver.Value
			var err error
			if je.OutColIdx < len(r.asTextCols) && r.asTextCols[je.OutColIdx] {
				dv, err = queryValueToTextDriverValue(v)
			} else if je.OutColIdx < len(r.asPGArrayCols) && r.asPGArrayCols[je.OutColIdx] {
				dv, err = queryValueToPGArrayDriverValue(v)
			} else {
				dv, err = queryValueToDriverValue(v)
			}
			if err != nil {
				return err
			}
			dest[je.OutColIdx] = dv
		}
		return nil
	}

	for i := range dest {
		if i >= len(row.Values) {
			dest[i] = nil
			continue
		}
		if i == r.docColIdx {
			dv, err := r.formatDocValue(row.Values[i])
			if err != nil {
				return err
			}
			dest[i] = dv
			continue
		}
		var dv driver.Value
		var err error
		if i < len(r.asTextCols) && r.asTextCols[i] {
			dv, err = queryValueToTextDriverValue(row.Values[i])
		} else if i < len(r.asPGArrayCols) && r.asPGArrayCols[i] {
			dv, err = queryValueToPGArrayDriverValue(row.Values[i])
		} else {
			dv, err = queryValueToDriverValue(row.Values[i])
		}
		if err != nil {
			return err
		}
		dest[i] = dv
	}
	return nil
}

func (r *queryRows) formatDocValue(v query.Value) (driver.Value, error) {
	if v.IsNullOrMissing() {
		return nil, nil
	}
	if v.Kind == query.KindObject || v.Kind == query.KindArray {
		return queryValueToDriverValue(v)
	}
	raw := v.Bytes
	if len(raw) == 0 {
		return "", nil
	}
	if raw[0] == '{' || raw[0] == '[' {
		return string(raw), nil
	}
	switch r.docFormat {
	case collections.DocumentFormatTemplateV1:
		if r.mat == nil && r.col != nil {
			m, err := r.col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return nil, err
			}
			r.mat = m
		}
		if r.mat != nil {
			var err error
			r.matBuf, err = r.mat.MaterializeJSONInto(r.matBuf[:0], raw)
			if err != nil {
				return nil, err
			}
			return string(r.matBuf), nil
		}
		return string(raw), nil

	case collections.DocumentFormatBSON:
		m, err := unmarshalBSONToMap(raw)
		if err != nil {
			return string(raw), nil
		}
		b, err := json.Marshal(m)
		if err != nil {
			return nil, err
		}
		return string(b), nil

	default:
		return string(raw), nil
	}
}

func lookupObjectPath(v query.Value, path string) query.Value {
	if v.Kind != query.KindObject {
		return query.NullValue()
	}
	if !strings.Contains(path, ".") {
		val, ok := v.LookupObjectField(path)
		if !ok {
			return query.NullValue()
		}
		return val
	}
	cur := v
	for _, seg := range strings.Split(path, ".") {
		if cur.Kind != query.KindObject {
			return query.NullValue()
		}
		next, ok := cur.LookupObjectField(seg)
		if !ok {
			return query.NullValue()
		}
		cur = next
	}
	return cur
}

func queryValueToDriverValue(v query.Value) (driver.Value, error) {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return nil, nil
	case query.KindBool:
		return v.Bool, nil
	case query.KindInt64:
		return v.I64, nil
	case query.KindUint64:
		if v.U64 <= math.MaxInt64 {
			return int64(v.U64), nil
		}
		return strconv.FormatUint(v.U64, 10), nil
	case query.KindFloat64:
		return v.F64, nil
	case query.KindString:
		return v.AsString(), nil
	case query.KindBytes:
		return append([]byte(nil), v.Bytes...), nil
	case query.KindArray:
		b, err := json.Marshal(queryValueToJSONAnyArray(v))
		if err != nil {
			return nil, err
		}
		return string(b), nil
	case query.KindObject:
		b, err := json.Marshal(queryValueToJSONAny(v))
		if err != nil {
			return nil, err
		}
		return string(b), nil
	default:
		return nil, nil
	}
}

func arrayHasBytesLeaf(v query.Value) bool {
	if v.Kind == query.KindBytes {
		return true
	}
	if v.Kind != query.KindArray {
		return false
	}
	for _, e := range v.Elems {
		if arrayHasBytesLeaf(e) {
			return true
		}
	}
	return false
}

func queryValueToJSONAnyArray(v query.Value) any {
	if arrayHasBytesLeaf(v) {
		return queryValueToJSONAny(encodeByteaArrayLeavesForJSON(v))
	}
	return queryValueToJSONAny(v)
}

func queryValueToJSONAny(v query.Value) any {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return nil
	case query.KindBool:
		return v.Bool
	case query.KindInt64:
		return v.I64
	case query.KindUint64:
		return v.U64
	case query.KindFloat64:
		return v.F64
	case query.KindString:
		return v.AsString()
	case query.KindBytes:
		return v.Bytes
	case query.KindArray:
		out := make([]any, len(v.Elems))
		for i, e := range v.Elems {
			out[i] = queryValueToJSONAny(e)
		}
		return out
	case query.KindObject:
		out := make(map[string]any, len(v.Elems)/2)
		for i := 0; i+1 < len(v.Elems); i += 2 {
			out[v.Elems[i].AsString()] = queryValueToJSONAny(v.Elems[i+1])
		}
		return out
	default:
		return nil
	}
}

func queryValueToTextDriverValue(v query.Value) (driver.Value, error) {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return nil, nil
	case query.KindBool:
		if v.Bool {
			return "true", nil
		}
		return "false", nil
	case query.KindInt64:
		return strconv.FormatInt(v.I64, 10), nil
	case query.KindUint64:
		return strconv.FormatUint(v.U64, 10), nil
	case query.KindFloat64:
		return strconv.FormatFloat(v.F64, 'g', -1, 64), nil
	case query.KindString:
		return v.AsString(), nil
	case query.KindBytes:
		return string(v.Bytes), nil
	case query.KindArray:
		b, err := json.Marshal(queryValueToJSONAnyArray(v))
		if err != nil {
			return nil, err
		}
		return string(b), nil
	case query.KindObject:
		b, err := json.Marshal(queryValueToJSONAny(v))
		if err != nil {
			return nil, err
		}
		return string(b), nil
	default:
		return nil, nil
	}
}
