package sql

import (
	"bytes"
	"cmp"
	"context"
	"database/sql/driver"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
	"unsafe"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func estimateCompiledUpdateOpsBytes(ops []compiledUpdateOp) int64 {
	var total int64
	for _, op := range ops {
		total += int64(unsafe.Sizeof(compiledUpdateOp{})) + int64(len(op.Path)) + estimateValueBytes(op.Val) + int64(len(op.Vec))*4
	}
	return total
}

func validateReturningItems(items []SelectItem) error {
	if len(items) == 0 {
		return fmt.Errorf("%w: RETURNING clause requires at least one expression or *", ErrSyntax)
	}
	for _, item := range items {
		if item.Star {
			continue
		}
		if containsNonWindowAggregate(item.Expr) {
			return fmt.Errorf("%w: aggregate functions are not allowed in RETURNING", ErrUnsupportedSQL)
		}
		if exprContainsWindow(item.Expr) {
			return fmt.Errorf("%w: window functions are not allowed in RETURNING", ErrUnsupportedSQL)
		}
	}
	return nil
}

func prevalidateReturningProjection(
	meta collections.CollectionMeta,
	tableName, dbName string,
	items []SelectItem,
	params []ParamValue,
) error {
	return prevalidateReturningProjectionWithAlias(meta, tableName, "", dbName, items, params)
}

func prevalidateReturningProjectionWithAlias(
	meta collections.CollectionMeta,
	tableName, alias, dbName string,
	items []SelectItem,
	params []ParamValue,
) error {
	if metaHasCustomColumnJSONPath(meta) {
		return fmt.Errorf("%w: RETURNING is not yet supported on tables with custom column PATH mappings", ErrUnsupportedSQL)
	}
	if err := validateReturningItems(items); err != nil {
		return err
	}
	emptyTbl := buildEmptyReturningMemTable(meta, tableName, dbName)
	registerReturningTableAlias(emptyTbl, alias)
	for _, item := range items {
		if item.Star {
			continue
		}
		if _, err := compileMemExpr(item.Expr, emptyTbl, params); err != nil {
			return err
		}
	}
	return nil
}

func rowValueToQueryValue(col collections.RowColumnDef, rv collections.RowValue) query.Value {
	if rv.IsNull {
		return query.NullValue()
	}
	switch col.Type {
	case collections.RowColInt64:
		return query.Int64Value(rv.Int64)
	case collections.RowColUint64:
		return query.Uint64Value(rv.Uint64)
	case collections.RowColFloat64:
		return query.Float64Value(rv.Float64)
	case collections.RowColBool:
		return query.BoolValue(rv.Bool)
	case collections.RowColString:
		return query.StringValue(rv.String)
	case collections.RowColBytes:
		return query.BytesValue(append([]byte(nil), rv.Bytes...))
	case collections.RowColJSON:
		if len(rv.Bytes) > 0 {
			dec := json.NewDecoder(bytes.NewReader(rv.Bytes))
			dec.UseNumber()
			if v, err := decodeOrderedJSONValue(dec); err == nil {
				if col.ArrayElementType != "" {
					v = decodeStoredArrayLeaves(col.ArrayElementType, v)
				}
				return v
			}
		}
		return query.BytesValue(append([]byte(nil), rv.Bytes...))
	case collections.RowColFloat32Vector:
		elems := make([]query.Value, len(rv.Float32Vector))
		for i, f := range rv.Float32Vector {
			elems[i] = query.Float64Value(float64(f))
		}
		return query.ArrayValue(elems)
	default:
		return query.NullValue()
	}
}

func registerReturningTableAliases(tbl *memTable, tableName string) {
	if tbl == nil || tableName == "" {
		return
	}
	bare := bareTableQualifier(tableName)
	if tbl.qualIndex == nil {
		tbl.qualIndex = make(map[recordColumn]int, len(tbl.columns)*2)
	}
	if strings.Contains(tableName, ".") {
		if tbl.schemaQualSources == nil {
			tbl.schemaQualSources = make(map[string]bool, 1)
		}
		tbl.schemaQualSources[tableName] = true
	}
	for i, c := range tbl.columns {
		if tbl.isSyntheticRawDocCol(i) {
			continue
		}
		tbl.colIndex[tableName+"."+c] = i
		tbl.qualIndex[recordColumn{source: tableName, field: c}] = i
		if bare != "" && bare != tableName {
			tbl.colIndex[bare+"."+c] = i
			tbl.qualIndex[recordColumn{source: bare, field: c}] = i
		}
	}
	if def, ok := tbl.syntheticBSONDocSlots[""]; ok {
		tbl.syntheticBSONDocSlots[tableName] = def
		if bare != "" && bare != tableName {
			tbl.syntheticBSONDocSlots[bare] = def
		}
	}
	if tbl.rootAliases == nil {
		tbl.rootAliases = make(map[string]bool, 2)
	}
	tbl.rootAliases[tableName] = true
	if bare != "" {
		tbl.rootAliases[bare] = true
	}
	if tbl.isDeclaredDocColumn() && (tableName == "doc" || bare == "doc") {
		tbl.docRootIsDeclaredCol = true
	}
}

func registerReturningTableAlias(tbl *memTable, alias string) {
	if tbl == nil || alias == "" {
		return
	}
	if tbl.qualIndex == nil {
		tbl.qualIndex = make(map[recordColumn]int, len(tbl.columns))
	}
	for i, c := range tbl.columns {
		tbl.colIndex[alias+"."+c] = i
		tbl.qualIndex[recordColumn{source: alias, field: c}] = i
	}
	if def, ok := tbl.syntheticDocSlots[""]; ok {
		tbl.syntheticDocSlots[alias] = def
	}
	if def, ok := tbl.syntheticBSONDocSlots[""]; ok {
		tbl.syntheticBSONDocSlots[alias] = def
	}
	if tbl.rootAliases == nil {
		tbl.rootAliases = make(map[string]bool, 2)
	}
	tbl.rootAliases[alias] = true
	if tbl.isDeclaredDocColumn() && alias == "doc" {
		tbl.docRootIsDeclaredCol = true
	}
}

// attachFromColsForReturning combines the target RETURNING memTable (left,
// preserving target's visible columns for RETURNING *) with the matched
// FROM/USING columns from joinRes (right, marked hidden so RETURNING * emits
// only target columns while explicit s.col / unqualified source columns resolve).
func attachFromColsForReturning(
	targetTbl *memTable,
	targetTable string,
	targetAlias string,
	joinRes *multiDMLJoinResult,
	rowIndices []int,
) *memTable {
	fromTbl := joinRes.fromTbl
	nTarget := len(targetTbl.columns)
	nFrom := len(fromTbl.columns)

	outCols := make([]string, 0, nTarget+nFrom)
	outCols = append(outCols, targetTbl.columns...)
	outCols = append(outCols, fromTbl.columns...)

	outHidden := make([]bool, nTarget+nFrom)
	copy(outHidden[:nTarget], targetTbl.hidden)
	for i := 0; i < nFrom; i++ {
		outHidden[nTarget+i] = true
	}

	var outAsPGArrayCols []bool
	if len(targetTbl.asPGArrayCols) > 0 || len(fromTbl.asPGArrayCols) > 0 {
		outAsPGArrayCols = make([]bool, nTarget+nFrom)
		copy(outAsPGArrayCols[:nTarget], targetTbl.asPGArrayCols)
		copy(outAsPGArrayCols[nTarget:], fromTbl.asPGArrayCols)
	}

	colIdx := make(map[string]int, nTarget*2+len(fromTbl.colIndex)+nFrom)
	qualIdx := make(map[recordColumn]int, nTarget*2+len(fromTbl.qualIndex)+nFrom)
	schemaQualSources := make(map[string]bool, len(fromTbl.schemaQualSources)+1)
	outRoots := make(map[string]bool, 4+len(fromTbl.rootAliases))

	var targetTableName string
	if targetAlias != "" {
		for i, c := range targetTbl.columns {
			if targetTbl.isSyntheticRawDocCol(i) {
				continue
			}
			colIdx[targetAlias+"."+c] = i
			qualIdx[recordColumn{source: targetAlias, field: c}] = i
		}
		outRoots[targetAlias] = true
	} else {
		bareTarget := bareTableQualifier(targetTable)
		targetTableName = bareTarget
		if strings.Contains(targetTable, ".") {
			schemaQualSources[targetTable] = true
		}
		for i, c := range targetTbl.columns {
			if targetTbl.isSyntheticRawDocCol(i) {
				continue
			}
			colIdx[targetTable+"."+c] = i
			qualIdx[recordColumn{source: targetTable, field: c}] = i
			if bareTarget != "" && bareTarget != targetTable {
				colIdx[bareTarget+"."+c] = i
				qualIdx[recordColumn{source: bareTarget, field: c}] = i
			}
		}
		outRoots[targetTable] = true
		if bareTarget != "" {
			outRoots[bareTarget] = true
		}
	}

	for k, idx := range fromTbl.colIndex {
		if strings.Contains(k, ".") {
			if _, exists := colIdx[k]; !exists {
				colIdx[k] = nTarget + idx
			}
		}
	}
	for rc, idx := range fromTbl.qualIndex {
		if _, exists := qualIdx[rc]; !exists {
			qualIdx[rc] = nTarget + idx
		}
	}
	if len(fromTbl.qualIndex) == 0 {
		for k, idx := range fromTbl.colIndex {
			if idx < 0 || idx >= len(fromTbl.columns) {
				continue
			}
			c := fromTbl.columns[idx]
			if k == c || !strings.HasSuffix(k, "."+c) {
				continue
			}
			src := k[:len(k)-len(c)-1]
			if src == "" {
				continue
			}
			rc := recordColumn{source: src, field: c}
			if _, exists := qualIdx[rc]; !exists {
				qualIdx[rc] = nTarget + idx
			}
			if strings.Contains(src, ".") {
				schemaQualSources[src] = true
			}
		}
	}
	for s, v := range fromTbl.schemaQualSources {
		if v {
			schemaQualSources[s] = true
		}
	}
	for k, v := range fromTbl.rootAliases {
		outRoots[k] = v
	}

	for i, c := range targetTbl.columns {
		if targetTbl.isSyntheticRawDocCol(i) {
			continue
		}
		if _, exists := colIdx[c]; !exists {
			colIdx[c] = i
		}
	}
	for i, c := range fromTbl.columns {
		if fromTbl.isSyntheticRawDocCol(i) {
			continue
		}
		if _, exists := colIdx[c]; !exists {
			colIdx[c] = nTarget + i
		}
	}

	outRows := make([][]query.Value, len(targetTbl.rows))
	for i, tRow := range targetTbl.rows {
		row := make([]query.Value, nTarget+nFrom)
		copy(row[:nTarget], tRow)
		jIdx := i
		if rowIndices != nil && i < len(rowIndices) {
			jIdx = rowIndices[i]
		}
		if jIdx >= 0 && jIdx < len(joinRes.joinedTbl.rows) {
			copy(row[nTarget:], joinRes.joinedTbl.rows[jIdx][joinRes.nTarget:])
		} else {
			for k := nTarget; k < nTarget+nFrom; k++ {
				row[k] = query.NullValue()
			}
		}
		outRows[i] = row
	}

	joinedSynDocSlots := joinSyntheticDocSlots(targetTbl, fromTbl, targetAlias, targetTable, "", "")
	joinedSynBSONDocSlots := joinSyntheticBSONDocSlots(targetTbl, fromTbl, targetAlias, targetTable, "", "")
	if targetAlias == "" && targetTableName != "" && targetTableName != targetTable {
		if def, ok := targetTbl.syntheticDocSlots[""]; ok {
			if joinedSynDocSlots == nil {
				joinedSynDocSlots = make(map[string]int, 2)
			}
			if _, exists := joinedSynDocSlots[targetTableName]; !exists {
				joinedSynDocSlots[targetTableName] = def
			}
		}
		if def, ok := targetTbl.syntheticBSONDocSlots[""]; ok {
			if joinedSynBSONDocSlots == nil {
				joinedSynBSONDocSlots = make(map[string]int, 2)
			}
			if _, exists := joinedSynBSONDocSlots[targetTableName]; !exists {
				joinedSynBSONDocSlots[targetTableName] = def
			}
		}
	}

	explicitForeignDoc := targetTbl.explicitDocRootAlias || fromTbl.explicitDocRootAlias ||
		(targetAlias == "doc" && !targetTbl.isDeclaredDocColumn())
	docRootDeclared := !explicitForeignDoc && (targetTbl.docRootIsDeclaredCol || fromTbl.docRootIsDeclaredCol || targetTbl.isDeclaredDocColumn() || fromTbl.isDeclaredDocColumn())

	return &memTable{
		columns:               outCols,
		hidden:                outHidden,
		syntheticDocCols:      joinColumnMetadata(targetTbl.syntheticDocCols, fromTbl.syntheticDocCols, nTarget, nFrom),
		syntheticDocSlots:     joinedSynDocSlots,
		syntheticBSONDocSlots: joinedSynBSONDocSlots,
		docBackedCols:         joinColumnMetadata(targetTbl.docBackedCols, fromTbl.docBackedCols, nTarget, nFrom),
		asPGArrayCols:         outAsPGArrayCols,
		colIndex:              colIdx,
		qualIndex:             qualIdx,
		schemaQualSources:     schemaQualSources,
		rootAliases:           outRoots,
		hasDeclaredDocCol:     targetTbl.hasDeclaredDocCol || fromTbl.hasDeclaredDocCol,
		docRootIsDeclaredCol:  docRootDeclared,
		explicitDocRootAlias:  explicitForeignDoc,
		databaseName:          targetTbl.databaseName,
		sessionLookup:         targetTbl.sessionLookup,
		catalogCtx:            targetTbl.catalogCtx,
		rows:                  outRows,
	}
}

func buildEmptyReturningMemTable(meta collections.CollectionMeta, tableName, dbName string) *memTable {
	schemaColNames := collectionDeclaredColumnNames(meta)
	if len(schemaColNames) > 0 {
		hasID := false
		hasDoc := false
		for _, cn := range schemaColNames {
			if cn == "_id" {
				hasID = true
			} else if cn == "_doc" {
				hasDoc = true
			}
		}
		cols := make([]string, 0, len(schemaColNames)+2)
		hidden := make([]bool, 0, len(schemaColNames)+2)
		if !hasID {
			cols = append(cols, "_id")
			hidden = append(hidden, true)
		}
		for _, cn := range schemaColNames {
			cols = append(cols, cn)
			hidden = append(hidden, false)
		}
		if !hasDoc {
			cols = append(cols, "_doc")
			hidden = append(hidden, true)
		}
		tbl := newMemTable(cols)
		tbl.hidden = hidden
		if !hasDoc {
			tbl.markSyntheticDocSlot(len(cols) - 1)
		}
		tbl.hasDeclaredDocCol = metaHasDeclaredColumn(meta, "doc")
		markMemTablePGArrayCols(tbl, meta.Options.RowSchema)
		tbl.databaseName = dbName
		registerReturningTableAliases(tbl, tableName)
		return tbl
	}
	cols := []string{"_id", "_doc"}
	tbl := newMemTable(cols)
	tbl.markSyntheticDocSlot(1)
	tbl.hasDeclaredDocCol = metaHasDeclaredColumn(meta, "doc")
	tbl.databaseName = dbName
	markMemTablePGArrayCols(tbl, meta.Options.RowSchema)
	registerReturningTableAliases(tbl, tableName)
	return tbl
}

func marshalRowSchemaVirtualDoc(schema *collections.RowSchema, rvRow []collections.RowValue) ([]byte, error) {
	doc := make(map[string]any, len(schema.Columns))
	for ci, sc := range schema.Columns {
		if ci >= len(rvRow) || rvRow[ci].IsNull {
			doc[sc.Name] = nil
			continue
		}
		rv := rvRow[ci]
		switch sc.Type {
		case collections.RowColInt64:
			doc[sc.Name] = rv.Int64
		case collections.RowColUint64:
			doc[sc.Name] = rv.Uint64
		case collections.RowColFloat64:
			doc[sc.Name] = rv.Float64
		case collections.RowColBool:
			doc[sc.Name] = rv.Bool
		case collections.RowColString:
			doc[sc.Name] = rv.String
		case collections.RowColBytes:
			doc[sc.Name] = rv.Bytes
		case collections.RowColJSON:
			doc[sc.Name] = json.RawMessage(rv.Bytes)
		case collections.RowColFloat32Vector:
			doc[sc.Name] = rv.Float32Vector
		default:
			doc[sc.Name] = nil
		}
	}
	return json.Marshal(doc)
}

func buildReturningMemTableFromRowSchema(
	tableName string,
	schema *collections.RowSchema,
	ids [][]byte,
	rowValues [][]collections.RowValue,
	dbName string,
	budget *memBudget,
) (*memTable, error) {
	hasID := false
	hasDoc := false
	for _, sc := range schema.Columns {
		if sc.Name == "_id" {
			hasID = true
		} else if sc.Name == "_doc" {
			hasDoc = true
		}
	}
	cols := make([]string, 0, len(schema.Columns)+2)
	hidden := make([]bool, 0, len(schema.Columns)+2)
	if !hasID {
		cols = append(cols, "_id")
		hidden = append(hidden, true)
	}
	for _, sc := range schema.Columns {
		cols = append(cols, sc.Name)
		hidden = append(hidden, false)
	}
	if !hasDoc {
		cols = append(cols, "_doc")
		hidden = append(hidden, true)
	}
	tbl := newMemTable(cols)
	tbl.hidden = hidden
	if !hasDoc {
		tbl.markSyntheticDocSlot(len(cols) - 1)
	}
	markMemTablePGArrayCols(tbl, schema)
	tbl.databaseName = dbName
	registerReturningTableAliases(tbl, tableName)

	tbl.rows = make([][]query.Value, 0, len(rowValues))
	for ri, rvRow := range rowValues {
		row := make([]query.Value, 0, len(cols))
		if !hasID {
			if ri < len(ids) {
				row = append(row, query.StringValue(string(ids[ri])))
			} else {
				row = append(row, query.NullValue())
			}
		}
		for ci, sc := range schema.Columns {
			if ci < len(rvRow) {
				row = append(row, rowValueToQueryValue(sc, rvRow[ci]))
			} else {
				row = append(row, query.NullValue())
			}
		}
		if !hasDoc {
			rawDoc, err := marshalRowSchemaVirtualDoc(schema, rvRow)
			if err != nil {
				return nil, err
			}
			row = append(row, query.BytesValue(rawDoc))
		}
		if err := budget.addValues(row); err != nil {
			return nil, err
		}
		tbl.rows = append(tbl.rows, row)
	}
	return tbl, nil
}

func loadReturningMemTableByIDs(
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	tableName string,
	ids [][]byte,
	qOpts query.QueryOptions,
	budget *memBudget,
) (*memTable, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	meta := col.Meta()
	dbName := DatabaseNameFromContext(ctx)
	if len(ids) == 0 {
		tbl := buildEmptyReturningMemTable(meta, tableName, dbName)
		tbl.sessionLookup = SessionParamLookupFromContext(ctx)
		tbl.catalogCtx = ctx
		return tbl, nil
	}

	if schemaColNames := collectionDeclaredColumnNames(meta); len(schemaColNames) > 0 {
		hasID := false
		hasDoc := false
		for _, cn := range schemaColNames {
			if cn == "_id" {
				hasID = true
			} else if cn == "_doc" {
				hasDoc = true
			}
		}
		cols := make([]string, 0, len(schemaColNames)+2)
		hidden := make([]bool, 0, len(schemaColNames)+2)
		postProj := make([]query.NamedExpr, 0, len(schemaColNames)+2)
		idSlot := -1
		if !hasID {
			idSlot = len(cols)
			cols = append(cols, "_id")
			hidden = append(hidden, true)
			postProj = append(postProj, query.NamedExpr{Name: "_id", Expr: query.Field("_id")})
		}
		for _, cn := range schemaColNames {
			if cn == "_id" {
				idSlot = len(cols)
			}
			cols = append(cols, cn)
			hidden = append(hidden, false)
			expr := query.Field(escapeRowFieldProjectorPath(cn))
			if castTarget, needsDecode := rowSchemaArrayReadDecodeTarget(meta.Options.RowSchema, cn); needsDecode {
				expr = query.Call("CAST", expr, query.Lit(query.StringValue(castTarget)))
			}
			postProj = append(postProj, query.NamedExpr{Name: cn, Expr: expr})
		}
		if !hasDoc {
			cols = append(cols, "_doc")
			hidden = append(hidden, true)
			postProj = append(postProj, query.NamedExpr{Name: "_doc", Expr: query.Field("_doc")})
		}
		wantRawBSON := budget.wantsRawBSON() && col.StorageLayoutSummary().DocumentFormat == collections.DocumentFormatBSON
		rawBSONSlot := -1
		if wantRawBSON {
			rawBSONSlot = len(cols)
			cols = append(cols, memTableRawBSONDocCol)
			hidden = append(hidden, true)
			postProj = append(postProj, query.NamedExpr{
				Name: memTableRawBSONDocCol,
				Expr: query.Field(query.PrimaryRawBSONDocField),
			})
		}

		tbl := newMemTable(cols)
		tbl.hidden = hidden
		if !hasDoc {
			docSlotIdx := len(cols) - 1
			if rawBSONSlot >= 0 {
				docSlotIdx = rawBSONSlot - 1
			}
			tbl.markSyntheticDocSlot(docSlotIdx)
		}
		if rawBSONSlot >= 0 {
			tbl.markSyntheticBSONDocSlot(rawBSONSlot)
		}
		tbl.hasDeclaredDocCol = metaHasDeclaredColumn(meta, "doc")
		markMemTablePGArrayCols(tbl, meta.Options.RowSchema)
		tbl.databaseName = dbName
		tbl.sessionLookup = SessionParamLookupFromContext(ctx)
		tbl.catalogCtx = ctx
		registerReturningTableAliases(tbl, tableName)

		opts := qOpts
		opts.NullSemantics = query.NullSemanticsSQL

		const idChunkSize = 512
		for start := 0; start < len(ids); start += idChunkSize {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			end := start + idChunkSize
			if end > len(ids) {
				end = len(ids)
			}
			chunk := ids[start:end]
			var filter *query.Expr
			if len(chunk) == 1 {
				filter = query.Eq(query.Field("_id"), query.Lit(query.StringValue(string(chunk[0]))))
			} else {
				inVals := make([]query.Value, len(chunk))
				for i, id := range chunk {
					inVals[i] = query.StringValue(string(id))
				}
				filter = query.In(query.Field("_id"), inVals...)
			}
			cp, err := query.Compile(col, mgr, query.QueryPlan{
				CollectionName: tableName,
				Filter:         filter,
				PostProject:    postProj,
			}, opts)
			if err != nil {
				return nil, err
			}
			res, err := cp.Execute(ctx)
			if err != nil {
				return nil, err
			}
			byID := make(map[string][]query.Value, len(res.Rows))
			for _, r := range res.Rows {
				row := make([]query.Value, len(cols))
				for i := range row {
					if i < len(r.Values) {
						row[i] = r.Values[i]
					} else {
						row[i] = query.NullValue()
					}
				}
				if idSlot >= 0 && idSlot < len(row) {
					byID[row[idSlot].AsString()] = row
				}
			}
			for _, id := range chunk {
				row, ok := byID[string(id)]
				if !ok {
					continue
				}
				if err := budget.addValues(row); err != nil {
					return nil, err
				}
				tbl.rows = append(tbl.rows, row)
			}
		}
		return tbl, nil
	}

	// Schemaless document collection: decode documents natively per format without
	// lossy JSON round-trips on BSON, preserving field order and charging budget.
	docFmt := col.StorageLayoutSummary().DocumentFormat
	var mat *collections.StoredDocumentJSONMaterializer
	if docFmt == collections.DocumentFormatTemplateV1 {
		var err error
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, err
		}
		defer func() { _ = mat.Close() }()
	}
	var matBuf []byte

	decodeJSONFields := func(raw []byte) map[string]query.Value {
		if len(raw) == 0 {
			return nil
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		root, dErr := decodeOrderedJSONValue(dec)
		if dErr != nil || root.Kind != query.KindObject {
			return nil
		}
		fields := make(map[string]query.Value, len(root.Elems)/2)
		for i := 0; i+1 < len(root.Elems); i += 2 {
			fields[root.Elems[i].AsString()] = root.Elems[i+1]
		}
		return fields
	}

	colSet := make(map[string]int)
	cols := []string{"_id"}
	colSet["_id"] = 0
	if meta.Options.DeclaredColumns != nil {
		for _, cn := range *meta.Options.DeclaredColumns {
			if _, ok := colSet[cn]; !ok {
				colSet[cn] = len(cols)
				cols = append(cols, cn)
			}
		}
	}

	docFields := make([]map[string]query.Value, 0, len(ids))
	docIDs := make([]string, 0, len(ids))
	docPayloads := make([]query.Value, 0, len(ids))
	var docBSONObjs []query.Value
	wantRawBSON := budget.wantsRawBSON() && docFmt == collections.DocumentFormatBSON
	if wantRawBSON {
		docBSONObjs = make([]query.Value, 0, len(ids))
	}

	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		raw, actualFmt, found, err := col.GetIntoWithFormatContext(ctx, id, nil)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		var fields map[string]query.Value
		var docVal query.Value
		switch actualFmt {
		case collections.DocumentFormatTemplateV1:
			var mErr error
			raw, mErr = materializeTemplateV1DocJSON(raw, nil, false, mat, nil, &matBuf)
			if mErr != nil {
				return nil, mErr
			}
			fields = decodeJSONFields(raw)
			if len(raw) > 0 {
				docVal = query.BytesValue(append([]byte(nil), raw...))
			} else {
				docVal = query.NullValue()
			}
		case collections.DocumentFormatBSON:
			var doc bson.D
			if len(raw) > 0 && bson.Unmarshal(raw, &doc) == nil && len(doc) > 0 {
				fields = make(map[string]query.Value, len(doc))
				for _, elem := range doc {
					if qv, qErr := bsonAnyToQueryValue(elem.Value); qErr == nil {
						fields[elem.Key] = qv
					} else {
						fields[elem.Key] = query.ValueFromAny(elem.Value)
					}
				}
			}
			if len(raw) > 0 {
				if extJSON, bErr := bson.MarshalExtJSON(bson.Raw(raw), false, false); bErr == nil {
					docVal = query.BytesValue(extJSON)
				} else {
					docVal = query.NullValue()
				}
			} else {
				docVal = query.NullValue()
			}
		default:
			fields = decodeJSONFields(raw)
			if len(raw) > 0 {
				docVal = query.BytesValue(append([]byte(nil), raw...))
			} else {
				docVal = query.NullValue()
			}
		}
		docBytes := int64(56) + int64(len(id)) + estimateValueBytes(docVal)
		if wantRawBSON {
			docBytes += int64(len(raw)) + 24
		}
		for k, v := range fields {
			docBytes += 48 + int64(len(k)) + estimateValueBytes(v)
			if _, ok := colSet[k]; !ok {
				colSet[k] = len(cols)
				cols = append(cols, k)
			}
		}
		if err := budget.addBytes(docBytes); err != nil {
			return nil, err
		}
		if wantRawBSON {
			if len(raw) > 0 {
				docBSONObjs = append(docBSONObjs, rawBSONDocBytesValue(raw))
			} else {
				docBSONObjs = append(docBSONObjs, query.NullValue())
			}
		}
		docIDs = append(docIDs, string(id))
		docFields = append(docFields, fields)
		docPayloads = append(docPayloads, docVal)
	}

	docColIdx, hasDoc := colSet["_doc"]
	if !hasDoc {
		docColIdx = len(cols)
		cols = append(cols, "_doc")
		colSet["_doc"] = docColIdx
	}
	bsonDocColIdx := -1
	if wantRawBSON {
		bsonDocColIdx = len(cols)
		cols = append(cols, memTableRawBSONDocCol)
	}

	tbl := newMemTable(cols)
	tbl.markSyntheticDocSlot(docColIdx)
	if bsonDocColIdx >= 0 {
		tbl.markSyntheticBSONDocSlot(bsonDocColIdx)
	}
	tbl.hasDeclaredDocCol = metaHasDeclaredColumn(meta, "doc")
	tbl.databaseName = dbName
	markMemTablePGArrayCols(tbl, meta.Options.RowSchema)
	tbl.sessionLookup = SessionParamLookupFromContext(ctx)
	tbl.catalogCtx = ctx
	tbl.hidden = make([]bool, len(cols))
	for i, c := range cols {
		if c != "_id" && c != "_doc" {
			tbl.hidden[i] = true
		}
	}
	registerReturningTableAliases(tbl, tableName)

	tbl.rows = make([][]query.Value, 0, len(docIDs))
	for i, idStr := range docIDs {
		row := make([]query.Value, len(cols))
		for j := range row {
			row[j] = query.NullValue()
		}
		row[0] = query.StringValue(idStr)
		for k, v := range docFields[i] {
			if k == "_id" || k == "_doc" {
				continue
			}
			if idx, ok := colSet[k]; ok {
				row[idx] = v
			}
		}
		if docColIdx >= 0 && docColIdx < len(row) && i < len(docPayloads) {
			row[docColIdx] = docPayloads[i]
		}
		if bsonDocColIdx >= 0 && bsonDocColIdx < len(row) && i < len(docBSONObjs) {
			// Charge all row values except the raw BSON copy already reserved
			// during document collection above, then transfer it into row.
			if err := budget.addValues(row); err != nil {
				return nil, err
			}
			row[bsonDocColIdx] = docBSONObjs[i]
		} else if err := budget.addValues(row); err != nil {
			return nil, err
		}
		tbl.rows = append(tbl.rows, row)
	}
	return tbl, nil
}

func projectReturningMemTable(
	src *memTable,
	items []SelectItem,
	params []ParamValue,
	budget *memBudget,
) (driver.Rows, error) {
	for _, it := range items {
		if exprHasBlockingAdvisoryLock(it.Expr) {
			return nil, schemaErr("0A000", "blocking advisory locks are not supported in RETURNING")
		}
	}
	if err := validateReturningItems(items); err != nil {
		return nil, err
	}
	var outCols []string
	var projExprs []*compiledMemExpr
	var outAsPGArrayCols []bool
	visibleCols := len(src.columns)

	for i, item := range items {
		if item.Star {
			for colIdx := 0; colIdx < visibleCols; colIdx++ {
				if src.isHidden(colIdx) {
					continue
				}
				cIdx := colIdx
				outIdx := len(outCols)
				outCols = append(outCols, src.columns[colIdx])
				projExprs = append(projExprs, &compiledMemExpr{slotOnly: true, slotIdx: cIdx})
				if src.isPGArray(cIdx) {
					markAsPGArrayCol(&outAsPGArrayCols, outIdx)
				}
			}
			continue
		}
		colName := item.Alias
		if colName == "" {
			colName = defaultExprName(item.Expr, fmt.Sprintf("col%d", i))
		}
		ce, err := compileMemExpr(item.Expr, src, params)
		if err != nil {
			return nil, err
		}
		outIdx := len(outCols)
		outCols = append(outCols, colName)
		projExprs = append(projExprs, ce)
		if (ce.slotOnly && src.isPGArray(ce.slotIdx)) || exprProducesPGArray(item.Expr, func(id *IdentExpr) bool {
			if slot, subPath, ok := src.resolvePath(id.Path()); ok && subPath == "" {
				return src.isPGArray(slot)
			}
			return false
		}) {
			markAsPGArrayCol(&outAsPGArrayCols, outIdx)
		}
	}

	projRows := make([][]query.Value, 0, len(src.rows))
	for _, row := range src.rows {
		outRow := make([]query.Value, len(projExprs))
		for cIdx, ce := range projExprs {
			v, err := ce.eval(row)
			if err != nil {
				return nil, err
			}
			outRow[cIdx] = v
		}
		if err := budget.addValues(outRow); err != nil {
			return nil, err
		}
		projRows = append(projRows, outRow)
	}
	if err := budget.checkResultRows(projRows); err != nil {
		return nil, err
	}
	return &memTableRows{cols: outCols, rows: projRows, asPGArrayCols: outAsPGArrayCols}, nil
}

func buildReturningMemTableFromRawDocs(
	meta collections.CollectionMeta,
	tableName string,
	ids [][]byte,
	docs [][]byte,
	docFmt collections.DocumentFormat,
	dbName string,
	budget *memBudget,
) (*memTable, error) {
	return buildReturningMemTableFromDocs(context.Background(), nil, meta, tableName, ids, docs, docFmt, dbName, budget)
}

func buildReturningMemTableFromStoredDocs(
	ctx context.Context,
	col *collections.Collection,
	meta collections.CollectionMeta,
	tableName string,
	ids [][]byte,
	storedDocs [][]byte,
	docFmt collections.DocumentFormat,
	budget *memBudget,
) (*memTable, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dbName := DatabaseNameFromContext(ctx)
	if len(ids) == 0 {
		tbl := buildEmptyReturningMemTable(meta, tableName, dbName)
		tbl.sessionLookup = SessionParamLookupFromContext(ctx)
		tbl.catalogCtx = ctx
		return tbl, nil
	}
	tbl, err := buildReturningMemTableFromDocs(ctx, col, meta, tableName, ids, storedDocs, docFmt, dbName, budget)
	if err != nil {
		return nil, err
	}
	tbl.sessionLookup = SessionParamLookupFromContext(ctx)
	tbl.catalogCtx = ctx
	return tbl, nil
}

func buildReturningMemTableFromDocs(
	ctx context.Context,
	col *collections.Collection,
	meta collections.CollectionMeta,
	tableName string,
	ids [][]byte,
	docs [][]byte,
	docFmt collections.DocumentFormat,
	dbName string,
	budget *memBudget,
) (*memTable, error) {
	var mat *collections.StoredDocumentJSONMaterializer
	if docFmt == collections.DocumentFormatTemplateV1 && col != nil {
		var err error
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, err
		}
		defer func() { _ = mat.Close() }()
	}
	var matBuf []byte

	decodeJSONFields := func(raw []byte) map[string]query.Value {
		if len(raw) == 0 {
			return nil
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		root, dErr := decodeOrderedJSONValue(dec)
		if dErr != nil || root.Kind != query.KindObject {
			return nil
		}
		fields := make(map[string]query.Value, len(root.Elems)/2)
		for i := 0; i+1 < len(root.Elems); i += 2 {
			fields[root.Elems[i].AsString()] = root.Elems[i+1]
		}
		return fields
	}

	schemaColNames := collectionDeclaredColumnNames(meta)
	colSet := make(map[string]int)
	hasDeclaredID := false
	for _, cn := range schemaColNames {
		if cn == "_id" {
			hasDeclaredID = true
			break
		}
	}
	cols := make([]string, 0, len(schemaColNames)+2)
	idColIdx := 0
	if !hasDeclaredID {
		colSet["_id"] = 0
		cols = append(cols, "_id")
	}
	for _, cn := range schemaColNames {
		if _, ok := colSet[cn]; !ok {
			if cn == "_id" {
				idColIdx = len(cols)
			}
			colSet[cn] = len(cols)
			cols = append(cols, cn)
		}
	}
	if meta.Options.DeclaredColumns != nil {
		for _, cn := range *meta.Options.DeclaredColumns {
			if _, ok := colSet[cn]; !ok {
				if cn == "_id" {
					idColIdx = len(cols)
				}
				colSet[cn] = len(cols)
				cols = append(cols, cn)
			}
		}
	}

	docFields := make([]map[string]query.Value, 0, len(ids))
	docIDs := make([]string, 0, len(ids))
	docPayloads := make([]query.Value, 0, len(ids))
	var docBSONObjs []query.Value
	wantRawBSON := budget.wantsRawBSON() && docFmt == collections.DocumentFormatBSON
	if wantRawBSON {
		docBSONObjs = make([]query.Value, 0, len(ids))
	}

	for i, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var raw []byte
		if i < len(docs) {
			raw = docs[i]
		}
		var fields map[string]query.Value
		var docVal query.Value
		switch docFmt {
		case collections.DocumentFormatTemplateV1:
			var mErr error
			raw, mErr = materializeTemplateV1DocJSON(raw, nil, false, mat, nil, &matBuf)
			if mErr != nil {
				return nil, mErr
			}
			fields = decodeJSONFields(raw)
			if len(raw) > 0 {
				docVal = query.BytesValue(append([]byte(nil), raw...))
			} else {
				docVal = query.NullValue()
			}
		case collections.DocumentFormatBSON:
			var doc bson.D
			if len(raw) > 0 && bson.Unmarshal(raw, &doc) == nil && len(doc) > 0 {
				fields = make(map[string]query.Value, len(doc))
				for _, elem := range doc {
					if qv, qErr := bsonAnyToQueryValue(elem.Value); qErr == nil {
						fields[elem.Key] = qv
					} else {
						fields[elem.Key] = query.ValueFromAny(elem.Value)
					}
				}
			}
			if len(raw) > 0 {
				if extJSON, bErr := bson.MarshalExtJSON(bson.Raw(raw), false, false); bErr == nil {
					docVal = query.BytesValue(extJSON)
				} else {
					docVal = query.NullValue()
				}
			} else {
				docVal = query.NullValue()
			}
		default:
			fields = decodeJSONFields(raw)
			if len(raw) > 0 {
				docVal = query.BytesValue(append([]byte(nil), raw...))
			} else {
				docVal = query.NullValue()
			}
		}
		if meta.Options.RowSchema != nil && len(fields) > 0 {
			for k, v := range fields {
				fields[k] = coerceRowSchemaQueryValue(meta.Options.RowSchema, k, v)
			}
		}
		docBytes := int64(56) + int64(len(id)) + estimateValueBytes(docVal)
		if wantRawBSON {
			docBytes += int64(len(raw)) + 24
		}
		for k, v := range fields {
			docBytes += 48 + int64(len(k)) + estimateValueBytes(v)
			if _, ok := colSet[k]; !ok {
				colSet[k] = len(cols)
				cols = append(cols, k)
			}
		}
		if err := budget.addBytes(docBytes); err != nil {
			return nil, err
		}
		if wantRawBSON {
			if len(raw) > 0 {
				docBSONObjs = append(docBSONObjs, rawBSONDocBytesValue(raw))
			} else {
				docBSONObjs = append(docBSONObjs, query.NullValue())
			}
		}
		docIDs = append(docIDs, string(id))
		docFields = append(docFields, fields)
		docPayloads = append(docPayloads, docVal)
	}

	docColIdx, hasDoc := colSet["_doc"]
	if !hasDoc {
		docColIdx = len(cols)
		cols = append(cols, "_doc")
		colSet["_doc"] = docColIdx
	}
	bsonDocColIdx := -1
	if wantRawBSON {
		bsonDocColIdx = len(cols)
		cols = append(cols, memTableRawBSONDocCol)
	}

	tbl := newMemTable(cols)
	tbl.markSyntheticDocSlot(docColIdx)
	if bsonDocColIdx >= 0 {
		tbl.markSyntheticBSONDocSlot(bsonDocColIdx)
	}
	tbl.hasDeclaredDocCol = metaHasDeclaredColumn(meta, "doc")
	tbl.databaseName = dbName
	markMemTablePGArrayCols(tbl, meta.Options.RowSchema)
	tbl.hidden = make([]bool, len(cols))
	if len(schemaColNames) > 0 {
		declared := make(map[string]bool, len(schemaColNames))
		for _, cn := range schemaColNames {
			declared[cn] = true
		}
		for i, c := range cols {
			if !declared[c] {
				tbl.hidden[i] = true
			}
		}
	} else {
		for i, c := range cols {
			if c != "_id" && c != "_doc" {
				tbl.hidden[i] = true
			}
		}
	}
	registerReturningTableAliases(tbl, tableName)

	tbl.rows = make([][]query.Value, 0, len(docIDs))
	for i, idStr := range docIDs {
		row := make([]query.Value, len(cols))
		for j := range row {
			row[j] = query.NullValue()
		}
		row[idColIdx] = query.StringValue(idStr)
		for k, v := range docFields[i] {
			if k == "_id" || k == "_doc" {
				continue
			}
			if idx, ok := colSet[k]; ok {
				row[idx] = v
			}
		}
		if docColIdx >= 0 && docColIdx < len(row) && i < len(docPayloads) {
			row[docColIdx] = docPayloads[i]
		}
		if bsonDocColIdx >= 0 && bsonDocColIdx < len(row) && i < len(docBSONObjs) {
			if err := budget.addValues(row); err != nil {
				return nil, err
			}
			row[bsonDocColIdx] = docBSONObjs[i]
		} else if err := budget.addValues(row); err != nil {
			return nil, err
		}
		tbl.rows = append(tbl.rows, row)
	}
	return tbl, nil
}

func normalizeUpdateSetValueForRowCol(op compiledUpdateOp) query.Value {
	if op.IsVec {
		if op.Vec == nil {
			return query.NullValue()
		}
		elems := make([]query.Value, len(op.Vec))
		for i, f := range op.Vec {
			elems[i] = query.Float64Value(float64(f))
		}
		return query.ArrayValue(elems)
	}
	v := op.Val
	if op.RowCol == nil || v.IsNullOrMissing() {
		return v
	}
	switch op.RowCol.Type {
	case collections.RowColInt64:
		if v.Kind == query.KindInt64 {
			return query.Int64Value(v.I64)
		}
	case collections.RowColUint64:
		switch v.Kind {
		case query.KindUint64:
			return query.Uint64Value(v.U64)
		case query.KindInt64:
			if v.I64 >= 0 {
				return query.Uint64Value(uint64(v.I64))
			}
		}
	case collections.RowColFloat64:
		switch v.Kind {
		case query.KindFloat64:
			return query.Float64Value(v.F64)
		case query.KindInt64:
			return query.Float64Value(float64(v.I64))
		case query.KindUint64:
			return query.Float64Value(float64(v.U64))
		}
	case collections.RowColBool:
		if v.Kind == query.KindBool {
			return query.BoolValue(v.Bool)
		}
	case collections.RowColString:
		if v.Kind == query.KindString {
			return query.StringValue(v.AsString())
		}
	case collections.RowColBytes:
		switch v.Kind {
		case query.KindBytes:
			return query.BytesValue(append([]byte(nil), v.Bytes...))
		case query.KindString:
			if decoded, err := base64.StdEncoding.DecodeString(v.AsString()); err == nil {
				return query.BytesValue(decoded)
			}
		}
	case collections.RowColJSON:
		switch v.Kind {
		case query.KindString, query.KindBytes:
			trimmed := bytes.TrimSpace(v.Bytes)
			if len(trimmed) > 0 {
				if bytes.Equal(trimmed, []byte("null")) {
					return query.NullValue()
				}
				dec := json.NewDecoder(bytes.NewReader(trimmed))
				dec.UseNumber()
				if decoded, err := decodeOrderedJSONValue(dec); err == nil {
					return decoded
				}
			}
		default:
			if normalized, ok := normalizeReturningJSONValue(v); ok {
				return normalized
			}
		}
	case collections.RowColFloat32Vector:
		switch v.Kind {
		case query.KindArray:
			elems := make([]query.Value, len(v.Elems))
			for i, e := range v.Elems {
				if f, ok := e.AsFloat64(); ok {
					elems[i] = query.Float64Value(float64(float32(f)))
				} else {
					elems[i] = e
				}
			}
			return query.ArrayValue(elems)
		case query.KindString, query.KindBytes:
			if vec, err := parseFloat32VectorJSON(string(v.Bytes)); err == nil {
				elems := make([]query.Value, len(vec))
				for i, f := range vec {
					elems[i] = query.Float64Value(float64(f))
				}
				return query.ArrayValue(elems)
			}
		}
	}
	return v
}

func applyUpdateOpToQueryValue(cur query.Value, op compiledUpdateOp) query.Value {
	switch op.Kind {
	case updateOpSet:
		return normalizeUpdateSetValueForRowCol(op)
	case updateOpInc:
		return applyUpdateIncToQueryValue(cur, op)
	case updateOpUnset:
		return query.NullValue()
	default:
		return cur
	}
}

func applyNestedUpdateOpToQueryValue(cur query.Value, parts []string, op compiledUpdateOp) query.Value {
	if len(parts) == 0 {
		return applyUpdateOpToQueryValue(cur, op)
	}
	if cur.Kind == query.KindBytes && len(cur.Bytes) > 0 {
		dec := json.NewDecoder(bytes.NewReader(cur.Bytes))
		dec.UseNumber()
		if decoded, err := decodeOrderedJSONValue(dec); err == nil {
			cur = decoded
		}
	}
	key := parts[0]
	var elems []query.Value
	if cur.Kind == query.KindObject {
		elems = make([]query.Value, len(cur.Elems))
		copy(elems, cur.Elems)
	} else if op.Kind != updateOpSet {
		return cur
	}
	for i := 0; i+1 < len(elems); i += 2 {
		if elems[i].AsString() == key {
			if len(parts) == 1 && op.Kind == updateOpUnset {
				elems = append(elems[:i], elems[i+2:]...)
				return query.ObjectValue(elems)
			}
			elems[i+1] = applyNestedUpdateOpToQueryValue(elems[i+1], parts[1:], op)
			return query.ObjectValue(elems)
		}
	}
	if op.Kind == updateOpSet {
		child := applyNestedUpdateOpToQueryValue(query.NullValue(), parts[1:], op)
		elems = append(elems, query.StringValue(key), child)
		return query.ObjectValue(elems)
	}
	return cur
}

func applyUpdateIncToQueryValue(cur query.Value, op compiledUpdateOp) query.Value {
	if cur.IsNullOrMissing() {
		return cur
	}
	if op.IsFloat {
		if f, ok := cur.AsFloat64(); ok {
			return query.Float64Value(f + op.DeltaF64)
		}
		return cur
	}
	if op.IsUint {
		switch cur.Kind {
		case query.KindUint64:
			if op.DeltaNeg {
				if cur.U64 >= op.DeltaU64 {
					return query.Uint64Value(cur.U64 - op.DeltaU64)
				}
				return cur
			}
			return query.Uint64Value(cur.U64 + op.DeltaU64)
		case query.KindInt64:
			if op.DeltaNeg {
				return query.Float64Value(float64(cur.I64) - float64(op.DeltaU64))
			}
			return query.Float64Value(float64(cur.I64) + float64(op.DeltaU64))
		case query.KindFloat64:
			if op.DeltaNeg {
				return query.Float64Value(cur.F64 - float64(op.DeltaU64))
			}
			return query.Float64Value(cur.F64 + float64(op.DeltaU64))
		default:
			return cur
		}
	}
	switch cur.Kind {
	case query.KindInt64:
		return query.Int64Value(cur.I64 + op.DeltaI64)
	case query.KindUint64:
		if op.DeltaI64 >= 0 {
			return query.Uint64Value(cur.U64 + uint64(op.DeltaI64))
		}
		neg := uint64(-op.DeltaI64)
		if cur.U64 >= neg {
			return query.Uint64Value(cur.U64 - neg)
		}
		return cur
	case query.KindFloat64:
		return query.Float64Value(cur.F64 + float64(op.DeltaI64))
	default:
		return cur
	}
}

func returningQueryValueToJSONAny(v query.Value) any {
	switch v.Kind {
	case query.KindObject:
		m := make(map[string]any, len(v.Elems)/2)
		for i := 0; i+1 < len(v.Elems); i += 2 {
			m[v.Elems[i].AsString()] = returningQueryValueToJSONAny(v.Elems[i+1])
		}
		return m
	case query.KindArray:
		out := make([]any, len(v.Elems))
		for i, e := range v.Elems {
			out[i] = returningQueryValueToJSONAny(e)
		}
		return out
	default:
		return queryValueToGo(v)
	}
}

func cloneReturningStringBytes(b []byte) query.Value {
	if len(b) == 0 {
		return query.StringValue("")
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return query.StringBytesValue(cp)
}

func normalizeReturningJSONStringValue(b []byte) query.Value {
	if len(b) == 0 {
		return query.StringValue("")
	}
	if utf8.Valid(b) {
		return cloneReturningStringBytes(b)
	}
	var sb strings.Builder
	sb.Grow(len(b))
	for i := 0; i < len(b); {
		if c := b[i]; c < utf8.RuneSelf {
			sb.WriteByte(c)
			i++
			continue
		}
		r, size := utf8.DecodeRune(b[i:])
		if r == utf8.RuneError && size == 1 {
			sb.WriteRune('\uFFFD')
		} else {
			sb.Write(b[i : i+size])
		}
		i += size
	}
	return query.StringValue(sb.String())
}

// normalizeReturningJSONValue mirrors json.Marshal(returningQueryValueToJSONAny(v))
// followed by decodeOrderedJSONValue(UseNumber) without the intermediate any/JSON
// round-trip. It returns ok=false when encoding/json would fail so the caller
// falls back to returning the original value unchanged.
func normalizeReturningJSONValue(v query.Value) (query.Value, bool) {
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return query.NullValue(), true
	case query.KindBool:
		return query.BoolValue(v.Bool), true
	case query.KindInt64:
		return query.Int64Value(v.I64), true
	case query.KindUint64:
		if v.U64 <= math.MaxInt64 {
			return query.Int64Value(int64(v.U64)), true
		}
		return query.Uint64Value(v.U64), true
	case query.KindFloat64:
		if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) {
			return query.Value{}, false
		}
		if v.F64 == 0 {
			return query.Int64Value(0), true
		}
		if v.F64 == math.Trunc(v.F64) {
			if v.F64 >= -0x1p53 && v.F64 <= 0x1p53 {
				return query.Int64Value(int64(v.F64)), true
			}
			// Above 2^53, encoding/json emits the shortest decimal representation
			// (strconv 'f' with prec -1), which can round away from the exact value
			// and change int64/uint64/float64 classification in decodeOrderedJSONToken.
			if v.F64 >= -0x1p63 && v.F64 < 0x1p64 {
				var buf [32]byte
				s := string(strconv.AppendFloat(buf[:0], v.F64, 'f', -1, 64))
				if i64, err := strconv.ParseInt(s, 10, 64); err == nil {
					return query.Int64Value(i64), true
				}
				if u64, err := strconv.ParseUint(s, 10, 64); err == nil {
					return query.Uint64Value(u64), true
				}
			}
		}
		return query.Float64Value(v.F64), true
	case query.KindString:
		return normalizeReturningJSONStringValue(v.Bytes), true
	case query.KindBytes:
		encoded := base64.StdEncoding.EncodeToString(v.Bytes)
		if v.I64 != 0 {
			return query.ObjectValue([]query.Value{
				query.StringValue("Subtype"), query.Int64Value(int64(byte(v.I64))),
				query.StringValue("Data"), query.StringValue(encoded),
			}), true
		}
		return query.StringValue(encoded), true
	case query.KindDateTime:
		t := time.UnixMilli(v.I64).UTC()
		if y := t.Year(); y < 0 || y >= 10000 {
			return query.Value{}, false
		}
		return query.StringValue(t.Format(time.RFC3339Nano)), true
	case query.KindObjectID:
		if len(v.Bytes) == 12 {
			return query.StringValue(hex.EncodeToString(v.Bytes)), true
		}
		if len(v.Bytes) == 0 {
			return query.NullValue(), true
		}
		return query.StringValue(base64.StdEncoding.EncodeToString(v.Bytes)), true
	case query.KindArray:
		if len(v.Elems) == 0 {
			return query.ArrayValue(nil), true
		}
		elems := make([]query.Value, len(v.Elems))
		for i, e := range v.Elems {
			ne, ok := normalizeReturningJSONValue(e)
			if !ok {
				return query.Value{}, false
			}
			elems[i] = ne
		}
		return query.ArrayValue(elems), true
	case query.KindObject:
		return normalizeReturningJSONObject(v.Elems)
	default:
		return query.NullValue(), true
	}
}

func normalizeReturningJSONObject(elems []query.Value) (query.Value, bool) {
	n := len(elems) / 2
	if n == 0 {
		return query.ObjectValue(nil), true
	}
	if n == 1 {
		val, ok := normalizeReturningJSONValue(elems[1])
		if !ok {
			return query.Value{}, false
		}
		return query.ObjectValue([]query.Value{
			normalizeReturningJSONStringValue(elems[0].Bytes),
			val,
		}), true
	}
	// Fast path: keys already strictly sorted with valid UTF-8 and no duplicates.
	sortedValid := utf8.Valid(elems[0].Bytes)
	if sortedValid {
		prevKey := elems[0].AsStringUnsafe()
		for i := 2; i+1 < len(elems); i += 2 {
			kBytes := elems[i].Bytes
			k := elems[i].AsStringUnsafe()
			if k <= prevKey || !utf8.Valid(kBytes) {
				sortedValid = false
				break
			}
			prevKey = k
		}
	}
	if sortedValid {
		pairs := make([]query.Value, 0, n*2)
		for i := 0; i+1 < len(elems); i += 2 {
			val, ok := normalizeReturningJSONValue(elems[i+1])
			if !ok {
				return query.Value{}, false
			}
			pairs = append(pairs, cloneReturningStringBytes(elems[i].Bytes), val)
		}
		return query.ObjectValue(pairs), true
	}
	// Slow path: sort by raw key bytes (matching encoding/json map ordering),
	// keep the last value for duplicate raw keys, then normalize keys and values.
	type kvEntry struct {
		rawKey string
		idx    int
	}
	entries := make([]kvEntry, n)
	for i := 0; i < n; i++ {
		entries[i] = kvEntry{
			rawKey: elems[i*2].AsStringUnsafe(),
			idx:    i * 2,
		}
	}
	slices.SortFunc(entries, func(a, b kvEntry) int {
		if c := cmp.Compare(a.rawKey, b.rawKey); c != 0 {
			return c
		}
		return cmp.Compare(a.idx, b.idx)
	})
	uniqueGroups := 0
	for i := 0; i < n; i++ {
		if i+1 < n && entries[i].rawKey == entries[i+1].rawKey {
			continue
		}
		uniqueGroups++
	}
	pairs := make([]query.Value, 0, uniqueGroups*2)
	for i := 0; i < n; i++ {
		if i+1 < n && entries[i].rawKey == entries[i+1].rawKey {
			continue
		}
		idx := entries[i].idx
		val, ok := normalizeReturningJSONValue(elems[idx+1])
		if !ok {
			return query.Value{}, false
		}
		pairs = append(pairs, normalizeReturningJSONStringValue(elems[idx].Bytes), val)
	}
	return query.ObjectValue(pairs), true
}

func returningHasAdvisoryLockFunc(items []SelectItem) bool {
	for _, it := range items {
		if exprHasAdvisoryLockFunc(it.Expr) {
			return true
		}
	}
	return false
}

func preflightUpdateReturningBudget(
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	tableName string,
	alias string,
	ids [][]byte,
	ops []compiledUpdateOp,
	items []SelectItem,
	params []ParamValue,
	qOpts query.QueryOptions,
) (driver.Rows, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	preflightBudget := newMemBudget(qOpts)
	preflightBudget.needRawBSON = selectItemsNeedRawBSON(items)
	for _, id := range ids {
		if err := preflightBudget.addBytes(int64(len(id)) + 24); err != nil {
			return nil, err
		}
	}
	pre, err := loadReturningMemTableByIDs(ctx, col, mgr, tableName, ids, qOpts, preflightBudget)
	if err != nil {
		return nil, err
	}
	registerReturningTableAlias(pre, alias)
	// Stage slots for any newly introduced document fields (top-level or nested
	// root) before applying update ops and compiling the preflight projection.
	addedCols := 0
	var addedColNames []string
	var existingAssignedColNames []string
	seenExistingAssigned := make(map[string]struct{})
	for _, op := range ops {
		rootCol := op.Path
		if dot := strings.IndexByte(rootCol, '.'); dot > 0 {
			rootCol = rootCol[:dot]
		}
		if rootCol == "" || rootCol == "_id" || rootCol == "_doc" {
			continue
		}
		if _, ok := pre.colIndex[rootCol]; ok {
			if op.Kind != updateOpUnset {
				if _, seen := seenExistingAssigned[rootCol]; !seen {
					seenExistingAssigned[rootCol] = struct{}{}
					existingAssignedColNames = append(existingAssignedColNames, rootCol)
				}
			}
			continue
		}
		slot := len(pre.columns)
		pre.columns = append(pre.columns, rootCol)
		pre.colIndex[rootCol] = slot
		if pre.hidden == nil {
			pre.hidden = make([]bool, slot)
		}
		pre.hidden = append(pre.hidden, true)
		addedCols++
		addedColNames = append(addedColNames, rootCol)
	}
	isSchemaless := col != nil && len(collectionDeclaredColumnNames(col.Meta())) == 0
	if addedCols > 0 {
		registerReturningTableAliases(pre, tableName)
		var addedMetaBytes int64
		if isSchemaless {
			for _, cn := range addedColNames {
				// Reserve field-map entry plus both query.Value headers charged
				// during schemaless collection and row assembly.
				addedMetaBytes += 48 + int64(len(cn)) + 2*int64(unsafe.Sizeof(query.Value{}))
			}
			if err := preflightBudget.addBytes(int64(len(pre.rows)) * addedMetaBytes); err != nil {
				return nil, err
			}
		}
		for i := range pre.rows {
			for j := 0; j < addedCols; j++ {
				pre.rows[i] = append(pre.rows[i], query.NullValue())
			}
		}
	}

	// Apply SET/INC/UNSET updates (both top-level and nested JSON/object paths)
	// to staged rows so post-update values, sizes, and branch choices are
	// reflected in preflight projection and budget before committing.
	var genSchema *collections.RowSchema
	if col != nil && rowSchemaHasGeneratedCols(col.Meta().Options.RowSchema) {
		genSchema = col.Meta().Options.RowSchema
	}
	docSlot, hasDoc := pre.colIndex["_doc"]
	bsonDocSlot, hasBSONDoc := pre.syntheticBSONDocSlots[""]
	rowGrowthMult := int64(1)
	if isSchemaless {
		// Schemaless loadReturningMemTableByIDs charges decoded field/doc
		// payloads once during scan and once in budget.addValues(row).
		rowGrowthMult = 2
	}
	for _, row := range pre.rows {
		if isSchemaless && len(existingAssignedColNames) > 0 {
			var missingMetaBytes int64
			for _, cn := range existingAssignedColNames {
				slot, ok := pre.colIndex[cn]
				if !ok || slot < 0 || slot >= len(row) {
					continue
				}
				if row[slot].Kind != query.KindNull && row[slot].Kind != query.KindMissing {
					continue
				}
				present := false
				if hasBSONDoc && bsonDocSlot >= 0 && bsonDocSlot < len(row) && row[bsonDocSlot].Kind == query.KindBytes && len(row[bsonDocSlot].Bytes) > 0 {
					present = bson.Raw(row[bsonDocSlot].Bytes).Lookup(cn).Type != 0
				} else if hasDoc && docSlot >= 0 && docSlot < len(row) && (row[docSlot].Kind == query.KindBytes || row[docSlot].Kind == query.KindString) && len(row[docSlot].Bytes) > 0 && row[docSlot].Bytes[0] == '{' {
					present = returningJSONObjectHasTopLevelKey(row[docSlot].Bytes, cn)
				}
				if !present {
					// Reserve the per-document field-map entry and collection-side
					// query.Value header that loadReturningMemTableByIDs will
					// charge once this row gains the already-global column.
					missingMetaBytes += 48 + int64(len(cn)) + int64(unsafe.Sizeof(query.Value{}))
				}
			}
			if missingMetaBytes > 0 {
				if err := preflightBudget.addBytes(missingMetaBytes); err != nil {
					return nil, err
				}
			}
		}
		var beforeRowBytes, beforeBSONLen int64
		for ci, v := range row {
			if hasBSONDoc && ci == bsonDocSlot {
				beforeBSONLen = int64(len(v.Bytes))
			} else {
				beforeRowBytes += estimateValueBytes(v)
			}
		}
		for _, op := range ops {
			if slot, ok := pre.colIndex[op.Path]; ok && slot >= 0 && slot < len(row) {
				row[slot] = applyUpdateOpToQueryValue(row[slot], op)
				continue
			}
			if dot := strings.IndexByte(op.Path, '.'); dot > 0 && dot+1 < len(op.Path) {
				rootCol := op.Path[:dot]
				if slot, ok := pre.colIndex[rootCol]; ok && slot >= 0 && slot < len(row) {
					row[slot] = applyNestedUpdateOpToQueryValue(row[slot], strings.Split(op.Path[dot+1:], "."), op)
				}
			}
		}
		if genSchema != nil {
			if err := recomputeGeneratedColsOnMemRow(ctx, mgr, tableName, genSchema, pre, row); err != nil {
				return nil, err
			}
		}
		var patchedBSON []byte
		if hasBSONDoc && bsonDocSlot >= 0 && bsonDocSlot < len(row) && (len(ops) > 0 || genSchema != nil) &&
			row[bsonDocSlot].Kind == query.KindBytes && len(row[bsonDocSlot].Bytes) > 0 {
			bsonOps := ops
			if genSchema != nil {
				bsonOps = append([]compiledUpdateOp(nil), ops...)
				for _, sc := range genSchema.Columns {
					if sc.GeneratedExpr == "" {
						continue
					}
					if slot, ok := pre.colIndex[sc.Name]; ok && slot >= 0 && slot < len(row) {
						bsonOps = append(bsonOps, compiledUpdateOp{
							Path: sc.Name,
							Kind: updateOpSet,
							Val:  row[slot],
						})
					}
				}
			}
			var bErr error
			patchedBSON, _, bErr = patchBSONDocument(row[bsonDocSlot].Bytes, bsonOps)
			if bErr != nil {
				return nil, bErr
			}
			row[bsonDocSlot] = query.BytesValue(patchedBSON)
		}
		if hasDoc && docSlot >= 0 && docSlot < len(row) && (len(ops) > 0 || genSchema != nil) {
			origKind := row[docSlot].Kind
			if len(patchedBSON) > 0 {
				if extJSON, mErr := bson.MarshalExtJSON(bson.Raw(patchedBSON), false, false); mErr == nil {
					if origKind == query.KindString {
						row[docSlot] = query.StringValue(string(extJSON))
					} else {
						row[docSlot] = query.BytesValue(extJSON)
					}
				}
			} else {
				var updatedDoc query.Value
				if (origKind == query.KindBytes || origKind == query.KindString) && len(row[docSlot].Bytes) > 0 && row[docSlot].Bytes[0] == '{' {
					dec := json.NewDecoder(bytes.NewReader(row[docSlot].Bytes))
					dec.UseNumber()
					if decoded, dErr := decodeOrderedJSONValue(dec); dErr == nil && decoded.Kind == query.KindObject {
						updatedDoc = decoded
					}
				}
				if updatedDoc.Kind != query.KindObject {
					elems := make([]query.Value, 0, len(pre.columns)*2)
					for ci, cn := range pre.columns {
						if ci == docSlot || (hasBSONDoc && ci == bsonDocSlot) || (cn == "_id" && pre.isHidden(ci)) {
							continue
						}
						elems = append(elems, query.StringValue(cn), row[ci])
					}
					updatedDoc = query.ObjectValue(elems)
				} else {
					for _, op := range ops {
						updatedDoc = applyNestedUpdateOpToQueryValue(updatedDoc, strings.Split(op.Path, "."), op)
					}
					if genSchema != nil {
						for _, sc := range genSchema.Columns {
							if sc.GeneratedExpr == "" {
								continue
							}
							if slot, ok := pre.colIndex[sc.Name]; ok && slot >= 0 && slot < len(row) {
								updatedDoc = applyNestedUpdateOpToQueryValue(updatedDoc, []string{sc.Name}, compiledUpdateOp{
									Path: sc.Name,
									Kind: updateOpSet,
									Val:  row[slot],
								})
							}
						}
					}
				}
				if origKind == query.KindObject {
					row[docSlot] = updatedDoc
				} else if rawDoc, mErr := json.Marshal(returningQueryValueToJSONAny(updatedDoc)); mErr == nil {
					if origKind == query.KindString {
						row[docSlot] = query.StringValue(string(rawDoc))
					} else {
						row[docSlot] = query.BytesValue(rawDoc)
					}
				}
			}
		}
		var afterRowBytes, afterBSONLen int64
		for ci, v := range row {
			if hasBSONDoc && ci == bsonDocSlot {
				afterBSONLen = int64(len(v.Bytes))
			} else {
				afterRowBytes += estimateValueBytes(v)
			}
		}
		var growth int64
		if afterRowBytes > beforeRowBytes {
			growth += rowGrowthMult * (afterRowBytes - beforeRowBytes)
		}
		if hasBSONDoc && afterBSONLen > beforeBSONLen {
			growth += afterBSONLen - beforeBSONLen
		}
		if growth > 0 {
			if err := preflightBudget.addBytes(growth); err != nil {
				return nil, err
			}
		}
	}
	rows, err := projectReturningMemTable(pre, items, params, preflightBudget)
	if err != nil {
		return nil, err
	}
	if returningHasAdvisoryLockFunc(items) {
		return rows, nil
	}
	return nil, nil
}

func execInsertReturning(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *InsertStmt,
	params []ParamValue,
	defaultFormat collections.DocumentFormat,
	qOpts query.QueryOptions,
) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateReturningItems(stmt.Returning); err != nil {
		return nil, err
	}
	budget := newMemBudget(qOpts)
	budget.needRawBSON = selectItemsNeedRawBSON(stmt.Returning)
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot INSERT into reserved collection %q", stmt.Table)
	}
	selectColCount := -1
	if stmt.Select != nil {
		colCount, selRows, jsonCols, err := materializeSelectForInsertWithJSONCols(ctx, mgr, stmt.Select, params, qOpts)
		if err != nil {
			return nil, err
		}
		selectColCount = colCount
		copied := *stmt
		copied.Select = nil
		copied.Rows = valuesToLiteralExprRowsWithJSONCols(selRows, jsonCols)
		stmt = &copied
	}
	if err := prevalidateReturningProjection(collections.CollectionMeta{}, stmt.Table, DatabaseNameFromContext(ctx), stmt.Returning, params); err != nil {
		return nil, err
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Table)
	if err != nil {
		return nil, err
	}
	defer unlock()
	ctx = withTableLockHeld(ctx)
	if partMeta, isPart, pErr := lookupPartitionedParent(mgr, stmt.Table); pErr != nil {
		return nil, pErr
	} else if isPart {
		return execPartitionedInsertReturning(ctx, mgr, partMeta, stmt, selectColCount, params, qOpts)
	}
	if _, isView, err := lookupView(ctx, mgr, stmt.Table); err != nil {
		return nil, err
	} else if isView {
		return nil, fmt.Errorf("%w: cannot INSERT into view %q", ErrUnsupportedSQL, stmt.Table)
	}
	col, err := openOrAutoCreateCollection(mgr, stmt.Table, defaultFormat)
	if err != nil {
		return nil, err
	}
	meta := col.Meta()
	format := normalizeDocFormat(col.StorageLayoutSummary().DocumentFormat)
	if err := prevalidateReturningProjection(meta, stmt.Table, DatabaseNameFromContext(ctx), stmt.Returning, params); err != nil {
		return nil, err
	}
	if stmt.OnConflict != nil {
		return execInsertOnConflictReturningAutocommit(ctx, mgr, stmt, params, selectColCount, qOpts)
	}

	effectiveStmt := stmt
	if len(stmt.Columns) == 0 {
		schemaCols := DeclaredSchemaColumns(meta)
		if len(schemaCols) == 0 {
			return nil, fmt.Errorf("treedb/sql: positional INSERT INTO %q requires declared schema columns; specify an explicit column list", stmt.Table)
		}
		if selectColCount >= 0 && selectColCount > len(schemaCols) {
			return nil, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, selectColCount, len(schemaCols))
		}
		for _, row := range stmt.Rows {
			if len(row) > len(schemaCols) {
				return nil, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, len(row), len(schemaCols))
			}
		}
		copied := *stmt
		copied.Columns = schemaCols
		copied.ColumnsQuoted = allTrueSlice(len(schemaCols))
		effectiveStmt = &copied
	} else if selectColCount >= 0 && selectColCount != len(stmt.Columns) {
		return nil, fmt.Errorf("%w: INSERT SELECT column count %d does not match target column count %d", ErrSyntax, selectColCount, len(stmt.Columns))
	}

	idColIdx, docColIdx, err := resolveInsertColumnLayout(meta, effectiveStmt)
	if err != nil {
		return nil, err
	}
	if len(effectiveStmt.Rows) == 0 {
		emptyTbl := buildEmptyReturningMemTable(meta, stmt.Table, DatabaseNameFromContext(ctx))
		emptyTbl.sessionLookup = SessionParamLookupFromContext(ctx)
		emptyTbl.catalogCtx = ctx
		return projectReturningMemTable(emptyTbl, stmt.Returning, params, budget)
	}

	if meta.Options.RowSchema != nil {
		if docColIdx >= 0 {
			return nil, fmt.Errorf("%w: raw %q document insert is not supported on strict row-schema table %q; insert declared columns instead", ErrUnsupportedSQL, effectiveStmt.Columns[docColIdx], effectiveStmt.Table)
		}
		ids, rowValues, err := prepareInsertRowSchema(ctx, mgr, col, meta.Options.RowSchema, effectiveStmt, params, idColIdx)
		if err != nil {
			return nil, err
		}
		src, err := buildReturningMemTableFromRowSchema(stmt.Table, meta.Options.RowSchema, ids, rowValues, DatabaseNameFromContext(ctx), budget)
		if err != nil {
			return nil, err
		}
		src.sessionLookup = SessionParamLookupFromContext(ctx)
		src.catalogCtx = ctx
		rows, err := projectReturningMemTable(src, stmt.Returning, params, budget)
		if err != nil {
			return nil, err
		}
		if _, err := col.InsertRowBatch(ids, rowValues); err != nil {
			return nil, err
		}
		return rows, nil
	}
	if err := docConstraintsRejectRawDoc(meta, effectiveStmt, docColIdx); err != nil {
		return nil, err
	}

	ids, docs, err := prepareInsertDocsWithMeta(ctx, mgr, col, meta, effectiveStmt, params, format, idColIdx, docColIdx)
	if err != nil {
		return nil, err
	}

	isNormalizedCosine := hasCosineNormalizedF32V1(meta)
	var (
		normIDs       [][]byte
		retained      [][]byte
		typedCols     []collections.TypedColumnBatch
		returningIDs  = ids
		returningDocs = docs
	)
	if isNormalizedCosine {
		var canonicalDocs [][]byte
		normIDs, retained, canonicalDocs, typedCols, err = prepareCosineNormalizedF32V1Batch(meta, ids, docs, idColIdx >= 0)
		if err != nil {
			return nil, err
		}
		returningIDs = normIDs
		returningDocs = canonicalDocs
	}

	// Stage and budget RETURNING projection from the prepared documents BEFORE
	// committing writes so memory-limit or runtime projection failures never
	// leave partial or committed inserts behind.
	rawFmt := format
	if rawFmt == collections.DocumentFormatTemplateV1 {
		rawFmt = collections.DocumentFormatJSON
	}
	src, err := buildReturningMemTableFromRawDocs(meta, stmt.Table, returningIDs, returningDocs, rawFmt, DatabaseNameFromContext(ctx), budget)
	if err != nil {
		return nil, err
	}
	src.sessionLookup = SessionParamLookupFromContext(ctx)
	src.catalogCtx = ctx
	rows, err := projectReturningMemTable(src, stmt.Returning, params, budget)
	if err != nil {
		return nil, err
	}

	if isNormalizedCosine {
		if _, _, err := col.InsertTypedBatchWithStats(normIDs, retained, typedCols); err != nil {
			return nil, err
		}
	} else if format == collections.DocumentFormatTemplateV1 {
		var enc collections.TemplateV1Encoder
		encoded := make([][]byte, len(docs))
		for i, rawJSON := range docs {
			b, err := enc.EncodeDocumentJSON(rawJSON)
			if err != nil {
				return nil, err
			}
			encoded[i] = b
		}
		if _, err := col.InsertBatchWithTemplateV1Encoder(ids, encoded, &enc); err != nil {
			return nil, err
		}
	} else {
		if _, err := col.InsertBatch(ids, docs); err != nil {
			return nil, err
		}
	}
	return rows, nil
}

func applyUpdateChunkReturningIDs(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	format collections.DocumentFormat,
	ids [][]byte,
	ops []compiledUpdateOp,
) ([][]byte, UpdateStats, error) {
	var stats UpdateStats
	domChecks, err := loadDocDomainIncChecks(ctx, mgr, col, ops)
	if err != nil {
		return nil, stats, err
	}
	switch format {
	case collections.DocumentFormatTemplateV1:
		if col != nil && rowSchemaHasGeneratedCols(col.Meta().Options.RowSchema) {
			return applyUpdateChunkReturningIDsWithGeneratedCols(ctx, mgr, col, format, ids, ops)
		}
		if hasUint64DocIncOp(ops) || len(domChecks) > 0 {
			results, err := applyTemplateV1JSONUpdateBatch(ctx, mgr, col, ids, ops, domChecks)
			if err != nil {
				return nil, stats, err
			}
			stats.JSONPatchUsed += int64(len(ids))
			matchedIDs := make([][]byte, 0, len(results))
			for i, r := range results {
				if r.Matched {
					matchedIDs = append(matchedIDs, ids[i])
				}
			}
			return matchedIDs, stats, nil
		}
		var items []collections.TemplateV1PatchBatchItem
		var matchedIDs [][]byte
		if hasIncOp(ops) || hasDeferredDefaultOps(ops) {
			items = make([]collections.TemplateV1PatchBatchItem, 0, len(ids))
			colName := col.Meta().Name
			for _, id := range ids {
				filteredOps, found, err := filterTemplateV1IncOpsForDoc(col, id, ops)
				if err != nil {
					return nil, stats, err
				}
				if !found {
					continue
				}
				if len(filteredOps) == 0 {
					matchedIDs = append(matchedIDs, id)
					continue
				}
				if hasDeferredDefaultOps(filteredOps) {
					filteredOps, err = materializeDeferredDefaultOps(ctx, mgr, colName, filteredOps)
					if err != nil {
						return nil, stats, err
					}
				}
				patches, err := buildTemplateV1Patches(filteredOps)
				if err != nil {
					return nil, stats, err
				}
				items = append(items, collections.TemplateV1PatchBatchItem{
					DocumentID: id,
					Patches:    patches,
				})
			}
		} else {
			patches, err := buildTemplateV1Patches(ops)
			if err != nil {
				return nil, stats, err
			}
			items = make([]collections.TemplateV1PatchBatchItem, len(ids))
			for i, id := range ids {
				items[i] = collections.TemplateV1PatchBatchItem{
					DocumentID: id,
					Patches:    patches,
				}
			}
		}
		if len(items) == 0 {
			return matchedIDs, stats, nil
		}
		results, pstats, err := col.UpdateTemplateV1PatchBatchChecked(items)
		stats.TemplateV1PatchStats = pstats
		if err != nil {
			return nil, stats, wrapDocIntRangeErr(err)
		}
		for i, r := range results {
			if r.Matched {
				matchedIDs = append(matchedIDs, items[i].DocumentID)
			}
		}
		return matchedIDs, stats, nil

	case collections.DocumentFormatBSON:
		colName := col.Meta().Name
		volatile := hasVolatileDefaultOps(ops)
		if !volatile && hasDeferredDefaultOps(ops) {
			var err error
			ops, err = materializeDeferredDefaultOps(ctx, mgr, colName, ops)
			if err != nil {
				return nil, stats, err
			}
		}
		if !volatile && canUseBSONSet(ops) {
			fields, err := buildBSONSetFields(ops)
			if err != nil {
				return nil, stats, err
			}
			bItems := make([]collections.BSONSetUpdateBatchItem, len(ids))
			for i, id := range ids {
				bItems[i] = collections.BSONSetUpdateBatchItem{
					DocumentID: id,
					Fields:     fields,
				}
			}
			results, batched, err := col.UpdateBSONSetBatchIfNoSecondaryUniqueIndexChanges(bItems)
			if err != nil {
				return nil, stats, err
			}
			if batched {
				stats.BSONSetUsed += int64(len(ids))
				matchedIDs := make([][]byte, 0, len(results))
				for i, r := range results {
					if r.Matched {
						matchedIDs = append(matchedIDs, ids[i])
					}
				}
				return matchedIDs, stats, nil
			}
		}
		items := make([]collections.UpdateBatchItem, len(ids))
		for i, id := range ids {
			items[i] = collections.UpdateBatchItem{
				DocumentID: id,
				Update: func(current []byte) ([]byte, bool, error) {
					rowOps := ops
					if volatile {
						var err error
						rowOps, err = materializeDeferredDefaultOps(ctx, mgr, colName, ops)
						if err != nil {
							return nil, false, err
						}
					}
					return patchBSONDocumentWithDomainChecks(ctx, current, rowOps, domChecks)
				},
			}
		}
		results, err := col.UpdateBatch(items)
		if err != nil {
			return nil, stats, err
		}
		matchedIDs := make([][]byte, 0, len(results))
		for i, r := range results {
			if r.Matched {
				matchedIDs = append(matchedIDs, ids[i])
			}
		}
		return matchedIDs, stats, nil

	default:
		colName := col.Meta().Name
		volatile := hasVolatileDefaultOps(ops)
		if !volatile && hasDeferredDefaultOps(ops) {
			var err error
			ops, err = materializeDeferredDefaultOps(ctx, mgr, colName, ops)
			if err != nil {
				return nil, stats, err
			}
		}
		items := make([]collections.UpdateBatchItem, len(ids))
		for i, id := range ids {
			items[i] = collections.UpdateBatchItem{
				DocumentID: id,
				Update: func(current []byte) ([]byte, bool, error) {
					rowOps := ops
					if volatile {
						var err error
						rowOps, err = materializeDeferredDefaultOps(ctx, mgr, colName, ops)
						if err != nil {
							return nil, false, err
						}
					}
					return patchJSONDocumentWithDomainChecks(ctx, current, rowOps, domChecks)
				},
			}
		}
		results, err := col.UpdateBatch(items)
		if err != nil {
			return nil, stats, err
		}
		stats.JSONPatchUsed += int64(len(ids))
		matchedIDs := make([][]byte, 0, len(results))
		for i, r := range results {
			if r.Matched {
				matchedIDs = append(matchedIDs, ids[i])
			}
		}
		return matchedIDs, stats, nil
	}
}

func execUpdateReturning(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *UpdateStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
	chunkSize int,
) (driver.Rows, UpdateStats, error) {
	var stats UpdateStats
	if err := ctx.Err(); err != nil {
		return nil, stats, err
	}
	if err := validateReturningItems(stmt.Returning); err != nil {
		return nil, stats, err
	}
	// RETURNING is projected both in the budget preflight and after the update;
	// stateful sequence functions would advance twice per row.
	for _, item := range stmt.Returning {
		if exprCallsSeqFunc(item.Expr) {
			return nil, stats, fmt.Errorf("%w: sequence functions in UPDATE ... RETURNING are not supported", ErrUnsupportedSQL)
		}
	}
	if chunkSize <= 0 {
		chunkSize = defaultDMLChunkSize
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, stats, fmt.Errorf("treedb/sql: cannot UPDATE reserved collection %q", stmt.Table)
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Table)
	if err != nil {
		return nil, stats, err
	}
	defer unlock()
	ctx = withTableLockHeld(ctx)
	if partMeta, isPart, pErr := lookupPartitionedParent(mgr, stmt.Table); pErr != nil {
		return nil, stats, pErr
	} else if isPart {
		return execPartitionedUpdateReturning(ctx, mgr, partMeta, stmt, params, qOpts, chunkSize)
	}
	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return nil, stats, err
	}
	meta := col.Meta()
	if metaHasCustomColumnJSONPath(meta) {
		return nil, stats, fmt.Errorf("%w: RETURNING is not yet supported on tables with custom column PATH mappings", ErrUnsupportedSQL)
	}
	schema := meta.Options.RowSchema
	dc := meta.Options.DocumentConstraints
	if updateAssignmentsTouchPrimaryKey(schema, dc, stmt.Assignments) {
		return nil, stats, fmt.Errorf("%w: updating PRIMARY KEY column requires a transactional connection", ErrUnsupportedSQL)
	}
	format := normalizeDocFormat(col.StorageLayoutSummary().DocumentFormat)
	budget := newMemBudget(qOpts)
	budget.needRawBSON = dmlNeedsRawBSON(stmt.Assignments, stmt.Where, stmt.Returning)

	// Multi-table UPDATE ... FROM ... RETURNING execution.
	if stmt.From != nil {
		var (
			joinRes *multiDMLJoinResult
			allOps  [][]compiledUpdateOp
			err     error
		)
		if pf := preflightedChildUpdateFromCtx(ctx, stmt.Table); pf != nil {
			ctx = withoutPreflightedChildUpdate(ctx)
			joinRes = pf.joinRes
			allOps = pf.perRowOps
		} else {
			rlsEnabled := (col != nil && col.RLSPolicy().Enabled) || (col == nil && mgr != nil && mgr.CollectionRLSPolicy(stmt.Table).Enabled)
			joinCtx := ctx
			if !rlsEnabled && !dmlStatementNeedsDocWithFrom(meta, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Assignments, stmt.Where, stmt.Returning, tableHasTriggers(mgr, stmt.Table)) {
				joinCtx = withMultiDMLTargetOmitDocOnly(ctx)
			}
			joinRes, err = evalMultiDMLJoin(joinCtx, mgr, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Where, params, qOpts, budget, nil)
			if err != nil {
				return nil, stats, err
			}
			allOps, err = evalMultiUpdateOpsWithMeta(joinRes, stmt.Assignments, params, schema, meta)
			if err != nil {
				return nil, stats, err
			}
		}
		for _, rowOps := range allOps {
			if err := validateUpdateOpsEnumColumns(ctx, mgr, stmt.Table, rowOps); err != nil {
				return nil, stats, err
			}
		}
		matchedIDs := make([][]byte, 0, len(joinRes.matchedIDs))
		postDocs := make([][]byte, 0, len(joinRes.matchedIDs))
		rowIndices := make([]int, 0, len(joinRes.matchedIDs))
		rowOpsList := make([][]compiledUpdateOp, 0, len(joinRes.matchedIDs))
		for i, id := range joinRes.matchedIDs {
			if err := ctx.Err(); err != nil {
				return nil, stats, err
			}
			cur, found, err := col.GetInto(id, nil)
			if err != nil {
				return nil, stats, err
			}
			if !found {
				continue
			}
			repl, _, changed, err := patchDocBytesWithGeneratedCols(ctx, mgr, col, schema, stmt.Table, id, format, cur, nil, false, allOps[i])
			if err != nil {
				return nil, stats, err
			}
			postDoc := cur
			if changed {
				postDoc = repl
			}
			if err := budget.addBytes(int64(len(id)) + int64(len(postDoc)) + 24 + estimateCompiledUpdateOpsBytes(allOps[i])); err != nil {
				return nil, stats, err
			}
			matchedIDs = append(matchedIDs, id)
			postDocs = append(postDocs, postDoc)
			rowIndices = append(rowIndices, i)
			rowOpsList = append(rowOpsList, allOps[i])
		}
		// Build and project RETURNING rows BEFORE applying mutations so
		// runtime or budget errors leave zero partial writes.
		budget.needRawBSON = selectItemsNeedRawBSON(stmt.Returning)
		targetRetTbl, err := buildReturningMemTableFromStoredDocs(ctx, col, meta, stmt.Table, matchedIDs, postDocs, format, budget)
		if err != nil {
			return nil, stats, err
		}
		retTbl := attachFromColsForReturning(targetRetTbl, stmt.Table, stmt.Alias, joinRes, rowIndices)
		rows, err := projectReturningMemTable(retTbl, stmt.Returning, params, budget)
		if err != nil {
			return nil, stats, err
		}
		if len(matchedIDs) > 0 {
			_, st, err := applyUpdateMultiRowAtomic(ctx, mgr, col, format, matchedIDs, rowOpsList)
			stats.add(st)
			if err != nil {
				return nil, stats, err
			}
		}
		return rows, stats, nil
	}

	// Single-table RETURNING paths only retain raw BSON when RETURNING needs it,
	// matching preflightUpdateReturningBudget so preflight and reload reserve
	// identical representations.
	budget.needRawBSON = selectItemsNeedRawBSON(stmt.Returning)

	if err := prevalidateReturningProjectionWithAlias(meta, stmt.Table, stmt.Alias, DatabaseNameFromContext(ctx), stmt.Returning, params); err != nil {
		return nil, stats, err
	}

	if pf := preflightedChildUpdateFromCtx(ctx, stmt.Table); pf != nil {
		ctx = withoutPreflightedChildUpdate(ctx)
		matchedIDs := make([][]byte, 0, len(pf.matchedIDs))
		postDocs := make([][]byte, 0, len(pf.matchedIDs))
		rowOpsList := make([][]compiledUpdateOp, 0, len(pf.matchedIDs))
		for i, id := range pf.matchedIDs {
			if err := ctx.Err(); err != nil {
				return nil, stats, err
			}
			cur, found, err := col.GetInto(id, nil)
			if err != nil {
				return nil, stats, err
			}
			if !found {
				continue
			}
			rowOps := pf.perRowOps[i]
			repl, _, changed, err := patchDocBytesWithGeneratedCols(ctx, mgr, col, schema, stmt.Table, id, format, cur, nil, false, rowOps)
			if err != nil {
				return nil, stats, err
			}
			postDoc := cur
			if changed {
				postDoc = repl
			}
			if err := budget.addBytes(int64(len(id)) + int64(len(postDoc)) + 24 + estimateCompiledUpdateOpsBytes(rowOps)); err != nil {
				return nil, stats, err
			}
			matchedIDs = append(matchedIDs, id)
			postDocs = append(postDocs, postDoc)
			rowOpsList = append(rowOpsList, rowOps)
		}
		src, err := buildReturningMemTableFromStoredDocs(ctx, col, meta, stmt.Table, matchedIDs, postDocs, format, budget)
		if err != nil {
			return nil, stats, err
		}
		registerReturningTableAlias(src, stmt.Alias)
		rows, err := projectReturningMemTable(src, stmt.Returning, params, budget)
		if err != nil {
			return nil, stats, err
		}
		if len(matchedIDs) > 0 {
			_, st, err := applyUpdateMultiRowAtomic(ctx, mgr, col, format, matchedIDs, rowOpsList)
			stats.add(st)
			if err != nil {
				return nil, stats, err
			}
		}
		return rows, stats, nil
	}

	ctx = ensureColumnDefaultStatementCtx(ctx)
	ops, err := compileUpdateOpsWithMetaInto(nil, ctx, stmt.Assignments, params, schema, meta, mgr, stmt.Table)
	if err != nil {
		return nil, stats, err
	}
	if hasVolatileDefaultOps(ops) {
		var ids [][]byte
		if pointID, ok, err := extractPointIDPredicateForMeta(stmt.Where, params, meta, stmt.Table, dmlTargetAlias(stmt.Table, stmt.Alias)); err != nil {
			return nil, stats, err
		} else if ok {
			ids = [][]byte{pointID}
		} else {
			ids, err = resolveMatchingIDs(ctx, col, mgr, stmt.Table, stmt.Alias, stmt.Where, params, qOpts)
			if err != nil {
				return nil, stats, err
			}
		}
		if len(ids) > 0 {
			if err := validateDomainIncOpsOnRows(ctx, mgr, col, stmt.Table, ids, ops); err != nil {
				return nil, stats, err
			}
		}
		matchedIDs := make([][]byte, 0, len(ids))
		postDocs := make([][]byte, 0, len(ids))
		rowOpsList := make([][]compiledUpdateOp, 0, len(ids))
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				return nil, stats, err
			}
			cur, found, err := col.GetInto(id, nil)
			if err != nil {
				return nil, stats, err
			}
			if !found {
				continue
			}
			rowOps, err := materializeDeferredDefaultOps(ctx, mgr, stmt.Table, ops)
			if err != nil {
				return nil, stats, err
			}
			repl, _, changed, err := patchDocBytesWithGeneratedCols(ctx, mgr, col, schema, stmt.Table, id, format, cur, nil, false, rowOps)
			if err != nil {
				return nil, stats, err
			}
			postDoc := cur
			if changed {
				postDoc = repl
			}
			if err := budget.addBytes(int64(len(id)) + int64(len(postDoc)) + 24 + estimateCompiledUpdateOpsBytes(rowOps)); err != nil {
				return nil, stats, err
			}
			matchedIDs = append(matchedIDs, id)
			postDocs = append(postDocs, postDoc)
			rowOpsList = append(rowOpsList, rowOps)
		}
		// Build and project RETURNING rows BEFORE applying mutations so
		// runtime or budget errors leave zero partial writes.
		src, err := buildReturningMemTableFromStoredDocs(ctx, col, meta, stmt.Table, matchedIDs, postDocs, format, budget)
		if err != nil {
			return nil, stats, err
		}
		registerReturningTableAlias(src, stmt.Alias)
		rows, err := projectReturningMemTable(src, stmt.Returning, params, budget)
		if err != nil {
			return nil, stats, err
		}
		if len(matchedIDs) > 0 {
			_, st, err := applyUpdateMultiRowAtomic(ctx, mgr, col, format, matchedIDs, rowOpsList)
			stats.add(st)
			if err != nil {
				return nil, stats, err
			}
		}
		return rows, stats, nil
	}

	if pointID, ok, err := extractPointIDPredicateForMeta(stmt.Where, params, meta, stmt.Table, dmlTargetAlias(stmt.Table, stmt.Alias)); err != nil {
		return nil, stats, err
	} else if ok {
		if err := validateDomainIncOpsOnRows(ctx, mgr, col, stmt.Table, [][]byte{pointID}, ops); err != nil {
			return nil, stats, err
		}
		preRows, err := preflightUpdateReturningBudget(ctx, col, mgr, stmt.Table, stmt.Alias, [][]byte{pointID}, ops, stmt.Returning, params, qOpts)
		if err != nil {
			return nil, stats, err
		}
		affected, st, err := applyUpdateSingle(ctx, mgr, col, format, pointID, ops)
		stats.add(st)
		if err != nil {
			return nil, stats, err
		}
		if preRows != nil {
			return preRows, stats, nil
		}
		var retIDs [][]byte
		if affected > 0 {
			retIDs = [][]byte{pointID}
		}
		src, err := loadReturningMemTableByIDs(ctx, col, mgr, stmt.Table, retIDs, qOpts, budget)
		if err != nil {
			return nil, stats, err
		}
		registerReturningTableAlias(src, stmt.Alias)
		rows, err := projectReturningMemTable(src, stmt.Returning, params, budget)
		return rows, stats, err
	}

	ids, err := resolveMatchingIDs(ctx, col, mgr, stmt.Table, stmt.Alias, stmt.Where, params, qOpts)
	if err != nil {
		return nil, stats, err
	}
	if len(ids) > 0 {
		if err := validateDomainIncOpsOnRows(ctx, mgr, col, stmt.Table, ids, ops); err != nil {
			return nil, stats, err
		}
	}
	preRows, err := preflightUpdateReturningBudget(ctx, col, mgr, stmt.Table, stmt.Alias, ids, ops, stmt.Returning, params, qOpts)
	if err != nil {
		return nil, stats, err
	}
	var allMatched [][]byte
	if dc != nil && len(ids) > chunkSize {
		matched, st, err := applyUpdateChunkReturningIDs(ctx, mgr, col, format, ids, ops)
		stats.add(st)
		stats.ChunksExecuted++
		if err != nil {
			return nil, stats, err
		}
		for _, id := range matched {
			if err := budget.addBytes(int64(len(id)) + 24); err != nil {
				return nil, stats, err
			}
			allMatched = append(allMatched, id)
		}
	} else {
		for start := 0; start < len(ids); start += chunkSize {
			if err := ctx.Err(); err != nil {
				return nil, stats, err
			}
			end := start + chunkSize
			if end > len(ids) {
				end = len(ids)
			}
			matched, st, err := applyUpdateChunkReturningIDs(ctx, mgr, col, format, ids[start:end], ops)
			stats.add(st)
			stats.ChunksExecuted++
			if err != nil {
				return nil, stats, err
			}
			for _, id := range matched {
				if err := budget.addBytes(int64(len(id)) + 24); err != nil {
					return nil, stats, err
				}
				allMatched = append(allMatched, id)
			}
		}
	}
	if preRows != nil {
		return preRows, stats, nil
	}

	src, err := loadReturningMemTableByIDs(ctx, col, mgr, stmt.Table, allMatched, qOpts, budget)
	if err != nil {
		return nil, stats, err
	}
	registerReturningTableAlias(src, stmt.Alias)
	rows, err := projectReturningMemTable(src, stmt.Returning, params, budget)
	return rows, stats, err
}

func execDeleteReturning(
	ctx context.Context,
	mgr *collections.CollectionManager,
	stmt *DeleteStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
	chunkSize int,
) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateReturningItems(stmt.Returning); err != nil {
		return nil, err
	}
	if chunkSize <= 0 {
		chunkSize = defaultDMLChunkSize
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot DELETE from reserved collection %q", stmt.Table)
	}
	unlock, err := acquireTableWriteLock(ctx, mgr, stmt.Table)
	if err != nil {
		return nil, err
	}
	defer unlock()
	ctx = withTableLockHeld(ctx)
	if partMeta, isPart, pErr := lookupPartitionedParent(mgr, stmt.Table); pErr != nil {
		return nil, pErr
	} else if isPart {
		return execPartitionedDeleteReturning(ctx, mgr, partMeta, stmt, params, qOpts, chunkSize)
	}
	col, err := mgr.OpenCollection(stmt.Table)
	if err != nil {
		return nil, err
	}
	meta := col.Meta()
	if metaHasCustomColumnJSONPath(meta) {
		return nil, fmt.Errorf("%w: RETURNING is not yet supported on tables with custom column PATH mappings", ErrUnsupportedSQL)
	}
	format := normalizeDocFormat(col.StorageLayoutSummary().DocumentFormat)
	budget := newMemBudget(qOpts)
	budget.needRawBSON = dmlNeedsRawBSON(nil, stmt.Where, stmt.Returning)

	// Multi-table DELETE ... USING ... RETURNING execution.
	if stmt.Using != nil {
		rlsEnabled := (col != nil && col.RLSPolicy().Enabled) || (col == nil && mgr != nil && mgr.CollectionRLSPolicy(stmt.Table).Enabled)
		joinCtx := ctx
		if !rlsEnabled && !dmlStatementNeedsDocWithFrom(meta, stmt.Alias, stmt.Using, stmt.UsingJoins, nil, stmt.Where, stmt.Returning, tableHasTriggers(mgr, stmt.Table)) {
			joinCtx = withMultiDMLTargetOmitDocOnly(ctx)
		}
		joinRes, err := evalMultiDMLJoin(joinCtx, mgr, stmt.Table, stmt.Alias, stmt.Using, stmt.UsingJoins, stmt.Where, params, qOpts, budget, nil)
		if err != nil {
			return nil, err
		}
		matchedIDs := make([][]byte, 0, len(joinRes.matchedIDs))
		origDocs := make([][]byte, 0, len(joinRes.matchedIDs))
		rowIndices := make([]int, 0, len(joinRes.matchedIDs))
		for i, id := range joinRes.matchedIDs {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			cur, found, err := col.GetInto(id, nil)
			if err != nil {
				return nil, err
			}
			if !found {
				continue
			}
			matchedIDs = append(matchedIDs, id)
			origDocs = append(origDocs, cur)
			rowIndices = append(rowIndices, i)
		}
		budget.needRawBSON = selectItemsNeedRawBSON(stmt.Returning)
		targetRetTbl, err := buildReturningMemTableFromStoredDocs(ctx, col, meta, stmt.Table, matchedIDs, origDocs, format, budget)
		if err != nil {
			return nil, err
		}
		retTbl := attachFromColsForReturning(targetRetTbl, stmt.Table, stmt.Alias, joinRes, rowIndices)
		rows, err := projectReturningMemTable(retTbl, stmt.Returning, params, budget)
		if err != nil {
			return nil, err
		}
		for start := 0; start < len(matchedIDs); start += chunkSize {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			end := start + chunkSize
			if end > len(matchedIDs) {
				end = len(matchedIDs)
			}
			if _, err := col.DeleteBatch(matchedIDs[start:end]); err != nil {
				return nil, err
			}
		}
		return rows, nil
	}

	// Single-table RETURNING paths only retain raw BSON when RETURNING needs it,
	// matching preflightUpdateReturningBudget so preflight and reload reserve
	// identical representations.
	budget.needRawBSON = selectItemsNeedRawBSON(stmt.Returning)

	if err := prevalidateReturningProjectionWithAlias(meta, stmt.Table, stmt.Alias, DatabaseNameFromContext(ctx), stmt.Returning, params); err != nil {
		return nil, err
	}

	if pointID, ok, err := extractPointIDPredicateForMeta(stmt.Where, params, meta, stmt.Table, dmlTargetAlias(stmt.Table, stmt.Alias)); err != nil {
		return nil, err
	} else if ok {
		pre, err := loadReturningMemTableByIDs(ctx, col, mgr, stmt.Table, [][]byte{pointID}, qOpts, budget)
		if err != nil {
			return nil, err
		}
		registerReturningTableAlias(pre, stmt.Alias)
		rows, err := projectReturningMemTable(pre, stmt.Returning, params, budget)
		if err != nil {
			return nil, err
		}
		deleted, err := col.DeleteDocument(pointID)
		if err != nil {
			return nil, err
		}
		if !deleted {
			pre.rows = nil
			return projectReturningMemTable(pre, stmt.Returning, params, budget)
		}
		return rows, nil
	}

	ids, err := resolveMatchingIDs(ctx, col, mgr, stmt.Table, stmt.Alias, stmt.Where, params, qOpts)
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		emptyTbl := buildEmptyReturningMemTable(meta, stmt.Table, DatabaseNameFromContext(ctx))
		registerReturningTableAlias(emptyTbl, stmt.Alias)
		emptyTbl.sessionLookup = SessionParamLookupFromContext(ctx)
		emptyTbl.catalogCtx = ctx
		return projectReturningMemTable(emptyTbl, stmt.Returning, params, budget)
	}

	pre, err := loadReturningMemTableByIDs(ctx, col, mgr, stmt.Table, ids, qOpts, budget)
	if err != nil {
		return nil, err
	}
	registerReturningTableAlias(pre, stmt.Alias)
	rows, err := projectReturningMemTable(pre, stmt.Returning, params, budget)
	if err != nil {
		return nil, err
	}

	for start := 0; start < len(ids); start += chunkSize {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := start + chunkSize
		if end > len(ids) {
			end = len(ids)
		}
		if _, err := col.DeleteBatch(ids[start:end]); err != nil {
			return nil, err
		}
	}

	return rows, nil
}

func returningJSONObjectHasTopLevelKey(raw []byte, target string) bool {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return false
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return false
	}
	for dec.More() {
		ktok, err := dec.Token()
		if err != nil {
			return false
		}
		key, ok := ktok.(string)
		if !ok {
			return false
		}
		if key == target {
			return true
		}
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return false
		}
	}
	return false
}
