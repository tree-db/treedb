package sql

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func wrapDocIntRangeErr(err error) error {
	var sqlErr *SQLStateError
	if err == nil || errors.As(err, &sqlErr) {
		return err
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "out of range") || strings.Contains(lower, "int64 overflow") || strings.Contains(lower, "overflow") {
		return schemaErr("22003", "%s", err.Error())
	}
	return err
}

func decodeSQLBytesString(colName, s string) ([]byte, error) {
	if strings.HasPrefix(s, "\\x") || strings.HasPrefix(s, "\\X") {
		decoded, err := hex.DecodeString(s[2:])
		if err != nil {
			return nil, fmt.Errorf("treedb/sql: column %q invalid hex bytea literal: %w", colName, err)
		}
		out := make([]byte, len(decoded))
		copy(out, decoded)
		return out, nil
	}
	decoded, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("treedb/sql: column %q requires bytes, hex (\\x...), or valid base64 string: %w", colName, err)
	}
	out := make([]byte, len(decoded))
	copy(out, decoded)
	return out, nil
}

func docConstraintsAsTempRowSchema(meta collections.CollectionMeta) *collections.RowSchema {
	if meta.Options.RowSchema != nil {
		return meta.Options.RowSchema
	}
	dc := meta.Options.DocumentConstraints
	if dc == nil || len(dc.Columns) == 0 {
		return nil
	}
	cols := make([]collections.RowColumnDef, len(dc.Columns))
	for i, c := range dc.Columns {
		cols[i] = c.ToRowColumnDef()
	}
	return &collections.RowSchema{Columns: cols}
}

func extractRawJSONFieldBytes(
	col *collections.Collection,
	format collections.DocumentFormat,
	doc []byte,
	stagedRawJSON []byte,
	hasStagedRaw bool,
	fieldName string,
) ([]byte, bool, error) {
	var rawJSON []byte
	switch format {
	case collections.DocumentFormatBSON:
		m, err := unmarshalBSONToMap(doc)
		if err != nil {
			return nil, false, err
		}
		v, ok := m[fieldName]
		if !ok {
			return nil, false, nil
		}
		var buf bytes.Buffer
		if err := marshalBSONJSONPreserveFloats(&buf, v); err != nil {
			return nil, false, err
		}
		return buf.Bytes(), true, nil
	case collections.DocumentFormatTemplateV1:
		if hasStagedRaw && len(stagedRawJSON) > 0 {
			rawJSON = stagedRawJSON
		} else if col != nil {
			mat, err := col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				return nil, false, err
			}
			defer func() { _ = mat.Close() }()
			rawJSON, err = mat.MaterializeJSONInto(nil, doc)
			if err != nil {
				return nil, false, err
			}
		} else {
			rawJSON = doc
		}
	default:
		rawJSON = doc
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(rawJSON, &obj); err != nil {
		return nil, false, err
	}
	raw, ok := obj[fieldName]
	if !ok {
		return nil, false, nil
	}
	return bytes.TrimSpace(raw), true, nil
}

func memTableColIsJSON(tbl *memTable, id *IdentExpr) bool {
	if tbl == nil || id == nil {
		return false
	}
	slot, ok := tbl.colIndex[id.Path()]
	if !ok && len(id.Parts) == 1 {
		slot, ok = tbl.colIndex[strings.ToLower(id.Parts[0])]
	}
	if !ok && len(id.Parts) >= 2 {
		if s, found := tbl.colIndex[id.Parts[0]]; found {
			slot, ok = s, true
		} else if s, found := tbl.colIndex[strings.ToLower(id.Parts[0])]; found {
			slot, ok = s, true
		} else {
			qualCol := id.Parts[0] + "." + id.Parts[1]
			if s, found := tbl.colIndex[qualCol]; found {
				slot, ok = s, true
			} else if s, found := tbl.colIndex[strings.ToLower(qualCol)]; found {
				slot, ok = s, true
			}
		}
	}
	if !ok || slot < 0 {
		return false
	}
	return tbl.isDecodedJSON(slot)
}

func checkDocIntWidthBounds(col collections.RowColumnDef, v int64) error {
	switch TypeFromRowColumn(col).Kind {
	case SQLTypeInt2:
		if v < math.MinInt16 || v > math.MaxInt16 {
			return schemaErr("22003", "smallint out of range for column %q", col.Name)
		}
	case SQLTypeInt4:
		if v < math.MinInt32 || v > math.MaxInt32 {
			return schemaErr("22003", "integer out of range for column %q", col.Name)
		}
	}
	return nil
}

func checkDocSignedIncResult(op compiledUpdateOp, next any) error {
	if op.RowCol == nil {
		return nil
	}
	switch op.RowCol.Type {
	case collections.RowColInt64:
		switch v := next.(type) {
		case int64:
			return checkDocIntWidthBounds(*op.RowCol, v)
		case uint64:
			if v > math.MaxInt64 {
				return schemaErr("22003", "bigint out of range for column %q", op.RowCol.Name)
			}
			return checkDocIntWidthBounds(*op.RowCol, int64(v))
		case json.Number:
			if i, err := v.Int64(); err == nil {
				return checkDocIntWidthBounds(*op.RowCol, i)
			}
			return schemaErr("22003", "bigint out of range for column %q", op.RowCol.Name)
		}
	case collections.RowColUint64:
		switch v := next.(type) {
		case int64:
			if v < 0 {
				return schemaErr("22003", "ubigint out of range for column %q", op.RowCol.Name)
			}
		case uint64:
			return nil
		case json.Number:
			if _, err := strconv.ParseUint(v.String(), 10, 64); err != nil {
				return schemaErr("22003", "ubigint out of range for column %q", op.RowCol.Name)
			}
		case float64:
			if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v >= 18446744073709551616.0 {
				return schemaErr("22003", "ubigint out of range for column %q", op.RowCol.Name)
			}
		}
	}
	return nil
}

func checkDocUpdateOpIntBounds(op compiledUpdateOp) error {
	if op.Kind != updateOpSet || op.RowCol == nil || op.DefaultCol != nil {
		return nil
	}
	switch op.RowCol.Type {
	case collections.RowColInt64:
		switch op.Val.Kind {
		case query.KindInt64:
			return checkDocIntWidthBounds(*op.RowCol, op.Val.I64)
		case query.KindUint64:
			if op.Val.U64 > math.MaxInt64 {
				return schemaErr("22003", "treedb/sql: column %q int64 overflow", op.RowCol.Name)
			}
			return checkDocIntWidthBounds(*op.RowCol, int64(op.Val.U64))
		}
	case collections.RowColUint64:
		if op.Val.Kind == query.KindInt64 && op.Val.I64 < 0 {
			return schemaErr("22003", "ubigint out of range for column %q", op.RowCol.Name)
		}
	}
	return nil
}

func resolveEffectiveColumnDefault(
	ctx context.Context,
	mgr *collections.CollectionManager,
	table string,
	rowCol collections.RowColumnDef,
	enumCols *map[string]*persistedUserType,
	enumColsLoaded *bool,
) (collections.RowColumnDef, bool, error) {
	if !*enumColsLoaded && mgr != nil && table != "" {
		loaded, err := loadTableEnumColumnsCtx(ctx, mgr, table)
		if err != nil {
			return rowCol, false, err
		}
		*enumCols = loaded
		*enumColsLoaded = true
	}
	ut, isUT := (*enumCols)[rowCol.Name]
	if rowCol.AutoIncrement {
		return rowCol, true, nil
	}
	if rowCol.DefaultExpr != "" {
		if isUT {
			return resolveColumnDefaultDomainType(rowCol, ut), true, nil
		}
		return rowCol, true, nil
	}
	if isUT && ut.Kind == UserTypeDomain {
		if defExpr := effectiveDomainDefaultExpr(ut); defExpr != "" {
			defCol := resolveColumnDefaultDomainType(rowCol, ut)
			defCol.DefaultExpr = defExpr
			return defCol, true, nil
		}
	}
	return rowCol, false, nil
}

func errDocNotNullViolation(colName string) error {
	return &SQLStateError{
		Code:    "23502",
		Message: fmt.Sprintf("treedb/sql: column %q is NOT NULL", colName),
	}
}

func wrapDocNotNullErr(err error, colName string) error {
	var sqlErr *SQLStateError
	if err == nil || errors.As(err, &sqlErr) || !strings.Contains(err.Error(), "is NOT NULL") {
		return err
	}
	return errDocNotNullViolation(colName)
}

func docConstraintsColumnIndexByName(dc *collections.DocumentConstraints, name string) int {
	if dc == nil {
		return -1
	}
	for i := range dc.Columns {
		if dc.Columns[i].Name == name {
			return i
		}
	}
	return -1
}

func docConstraintsColumnByName(dc *collections.DocumentConstraints, name string) (collections.DocumentColumnConstraint, int, bool) {
	if idx := docConstraintsColumnIndexByName(dc, name); idx >= 0 {
		return dc.Columns[idx], idx, true
	}
	return collections.DocumentColumnConstraint{}, -1, false
}

func docConstraintsPKCol(dc *collections.DocumentConstraints) (collections.DocumentColumnConstraint, int, bool) {
	if dc == nil {
		return collections.DocumentColumnConstraint{}, -1, false
	}
	for i, c := range dc.Columns {
		if c.PrimaryKey {
			return c, i, true
		}
	}
	return collections.DocumentColumnConstraint{}, -1, false
}

func equalDocumentConstraints(a, b *collections.DocumentConstraints) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.OrderedPrimaryKeyIDs != b.OrderedPrimaryKeyIDs || len(a.Columns) != len(b.Columns) {
		return false
	}
	for i := range a.Columns {
		if a.Columns[i] != b.Columns[i] {
			return false
		}
	}
	return true
}

func cloneDocumentConstraints(dc *collections.DocumentConstraints) *collections.DocumentConstraints {
	if dc == nil {
		return nil
	}
	cols := make([]collections.DocumentColumnConstraint, len(dc.Columns))
	copy(cols, dc.Columns)
	return &collections.DocumentConstraints{Columns: cols, OrderedPrimaryKeyIDs: dc.OrderedPrimaryKeyIDs}
}

func docConstraintsRejectRawDoc(meta collections.CollectionMeta, stmt *InsertStmt, docColIdx int) error {
	if meta.Options.DocumentConstraints == nil || docColIdx < 0 {
		return nil
	}
	return fmt.Errorf("%w: raw %q document insert is not supported on document-constrained table %q; insert declared columns instead", ErrUnsupportedSQL, stmt.Columns[docColIdx], stmt.Table)
}

func docConstraintsAssignmentsTouchPK(dc *collections.DocumentConstraints, assignments []Assignment) bool {
	if dc == nil {
		return false
	}
	for _, a := range assignments {
		if a.Column == "_id" {
			continue
		}
		resolved := resolveDocAssignmentColumn(dc, a.Column, a.ColumnQuoted)
		top := resolved
		if dot := strings.IndexByte(resolved, '.'); dot >= 0 {
			top = resolved[:dot]
		}
		if col, _, ok := docConstraintsColumnByName(dc, top); ok && col.PrimaryKey {
			return true
		}
	}
	return false
}

func isSameDocUpdateTarget(dc *collections.DocumentConstraints, target string, id *IdentExpr) bool {
	if id == nil {
		return false
	}
	rhs := id.Path()
	if dc == nil {
		return rhs == target
	}
	rhsQuoted := len(id.quotedParts) > 0 && id.quotedParts[0]
	return resolveDocAssignmentColumn(dc, rhs, rhsQuoted) == target
}

func resolveDocAssignmentColumn(dc *collections.DocumentConstraints, colName string, quoted bool) string {
	if dc == nil || colName == "" || quoted {
		return colName
	}
	resolveTop := func(seg string) string {
		lower := strings.ToLower(seg)
		if docConstraintsColumnIndexByName(dc, lower) >= 0 {
			return lower
		}
		for _, c := range dc.Columns {
			if c.FoldName && strings.ToLower(c.Name) == lower {
				return c.Name
			}
		}
		if docConstraintsColumnIndexByName(dc, seg) >= 0 {
			return seg
		}
		return seg
	}
	if dot := strings.IndexByte(colName, '.'); dot >= 0 {
		top := colName[:dot]
		return resolveTop(top) + colName[dot:]
	}
	return resolveTop(colName)
}

func allTrueSlice(n int) []bool {
	out := make([]bool, n)
	for i := range out {
		out[i] = true
	}
	return out
}

func hasUint64DocIncOp(ops []compiledUpdateOp) bool {
	for _, op := range ops {
		if op.Kind == updateOpInc && op.RowCol != nil && op.RowCol.Type == collections.RowColUint64 {
			return true
		}
	}
	return false
}

type docDomainIncCheck struct {
	op compiledUpdateOp
	ut *persistedUserType
}

func loadDocDomainIncChecks(ctx context.Context, mgr *collections.CollectionManager, col *collections.Collection, ops []compiledUpdateOp) ([]docDomainIncCheck, error) {
	if mgr == nil || col == nil || !hasIncOp(ops) {
		return nil, nil
	}
	meta := col.Meta()
	if meta.Options.DocumentConstraints == nil {
		return nil, nil
	}
	enumCols, err := loadTableEnumColumnsCtx(ctx, mgr, meta.Name)
	if err != nil || len(enumCols) == 0 {
		return nil, err
	}
	var out []docDomainIncCheck
	for _, op := range ops {
		if op.Kind != updateOpInc {
			continue
		}
		if ut, ok := enumCols[op.Path]; ok && ut.Kind == UserTypeDomain {
			out = append(out, docDomainIncCheck{op: op, ut: ut})
		}
	}
	return out, nil
}

func validateDocDomainIncChecksOnMap(ctx context.Context, m map[string]any, checks []docDomainIncCheck) error {
	for _, ck := range checks {
		raw, found := getNestedMap(m, ck.op.Path)
		if !found || raw == nil {
			continue
		}
		var qv query.Value
		if u, ok := raw.(uint64); ok {
			qv = query.Uint64Value(u)
		} else {
			qv = goAnyToQueryValue(raw)
		}
		if _, err := evalUserTypeCastValueContext(ctx, qv, ck.ut); err != nil {
			return err
		}
	}
	return nil
}

func applyTemplateV1JSONUpdateBatch(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	ids [][]byte,
	ops []compiledUpdateOp,
	domChecks []docDomainIncCheck,
) ([]collections.UpdateBatchResult, error) {
	allOps := make([][]compiledUpdateOp, len(ids))
	for i := range ids {
		allOps[i] = ops
	}
	return applyTemplateV1JSONUpdateBatchPerRow(ctx, mgr, col, ids, allOps, domChecks)
}

func applyTemplateV1JSONUpdateBatchPerRow(
	ctx context.Context,
	mgr *collections.CollectionManager,
	col *collections.Collection,
	ids [][]byte,
	allOps [][]compiledUpdateOp,
	domChecks []docDomainIncCheck,
) ([]collections.UpdateBatchResult, error) {
	colName := col.Meta().Name
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		return nil, err
	}
	defer func() { _ = mat.Close() }()
	items := make([]collections.UpdateBatchItem, len(ids))
	for i, id := range ids {
		rowBaseOps := allOps[i]
		items[i] = collections.UpdateBatchItem{
			DocumentID: id,
			Update: func(current []byte) ([]byte, bool, error) {
				rawJSON, mErr := mat.MaterializeJSONInto(nil, current)
				if mErr != nil {
					return nil, false, mErr
				}
				rowOps := rowBaseOps
				if hasDeferredDefaultOps(rowOps) {
					var vErr error
					rowOps, vErr = materializeDeferredDefaultOps(ctx, mgr, colName, rowOps)
					if vErr != nil {
						return nil, false, vErr
					}
				}
				dec := json.NewDecoder(bytes.NewReader(rawJSON))
				dec.UseNumber()
				var m map[string]any
				if dErr := dec.Decode(&m); dErr != nil {
					return nil, false, dErr
				}
				if m == nil {
					m = make(map[string]any)
				}
				origPresent := make([]bool, len(rowOps))
				for i, op := range rowOps {
					if op.Kind != updateOpInc {
						origPresent[i] = true
						continue
					}
					if ov, ok := getNestedMap(m, op.Path); ok && ov != nil {
						origPresent[i] = true
					}
				}
				if aErr := applyOpsToMap(m, rowOps); aErr != nil {
					return nil, false, aErr
				}
				if len(domChecks) > 0 {
					if dErr := validateDocDomainIncChecksOnMap(ctx, m, domChecks); dErr != nil {
						return nil, false, dErr
					}
				}
				patches := make([]collections.TemplateV1FieldPatch, 0, len(rowOps))
				for i, op := range rowOps {
					if op.Kind == updateOpInc {
						if !origPresent[i] {
							continue
						}
						val, found := getNestedMap(m, op.Path)
						if !found || val == nil {
							continue
						}
						switch v := val.(type) {
						case uint64:
							patches = append(patches, collections.PatchSetUint64(op.Path, v))
						case int64:
							if op.RowCol != nil && op.RowCol.Type == collections.RowColUint64 {
								patches = append(patches, collections.PatchSetUint64(op.Path, uint64(v)))
							} else {
								patches = append(patches, collections.PatchSetInt64(op.Path, v))
							}
						case float64:
							patches = append(patches, collections.PatchSetFloat64(op.Path, v))
						case json.Number:
							patches = append(patches, collections.PatchSetJSONNumber(op.Path, v.String()))
						}
						continue
					}
					pList, pErr := buildTemplateV1Patches([]compiledUpdateOp{op})
					if pErr != nil {
						return nil, false, pErr
					}
					patches = append(patches, pList...)
				}
				if len(patches) == 0 {
					return current, false, nil
				}
				return mat.PatchTemplateV1Document(current, patches)
			},
		}
	}
	return col.UpdateBatch(items)
}

func marshalBSONJSONPreserveFloats(buf *bytes.Buffer, v any) error {
	switch x := v.(type) {
	case nil:
		buf.WriteString("null")
		return nil
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return fmt.Errorf("treedb/sql: invalid JSON float64 value %v", x)
		}
		s := strconv.FormatFloat(x, 'g', -1, 64)
		if !strings.ContainsAny(s, ".eE") {
			s += ".0"
		}
		buf.WriteString(s)
		return nil
	case []any:
		buf.WriteByte('[')
		for i, elem := range x {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := marshalBSONJSONPreserveFloats(buf, elem); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
		return nil
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			kb, err := json.Marshal(k)
			if err != nil {
				return err
			}
			buf.Write(kb)
			buf.WriteByte(':')
			if err := marshalBSONJSONPreserveFloats(buf, x[k]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
		return nil
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		buf.Write(b)
		return nil
	}
}

func docConstraintsRejectPKUpdate(dc *collections.DocumentConstraints, table string, assignments []Assignment) error {
	if dc == nil || !docConstraintsAssignmentsTouchPK(dc, assignments) {
		return nil
	}
	pkCol, _, ok := docConstraintsPKCol(dc)
	if !ok {
		return nil
	}
	return fmt.Errorf("%w: updating PRIMARY KEY column %q on ENGINE = document table %q is not supported", ErrUnsupportedSQL, pkCol.Name, table)
}

func docConstraintRowColDef(dc *collections.DocumentConstraints, colName string) (*collections.RowColumnDef, error) {
	if dc == nil {
		return nil, nil
	}
	if dot := strings.IndexByte(colName, '.'); dot >= 0 {
		top := colName[:dot]
		c, _, ok := docConstraintsColumnByName(dc, top)
		if !ok {
			return nil, nil
		}
		if c.PrimaryKey {
			return nil, fmt.Errorf("%w: updating PRIMARY KEY column %q is not supported", ErrUnsupportedSQL, top)
		}
		if c.Type != collections.RowColJSON {
			return nil, fmt.Errorf("treedb/sql: nested path %q only allowed on json columns", colName)
		}
		return nil, nil
	}
	c, _, ok := docConstraintsColumnByName(dc, colName)
	if !ok {
		return nil, nil
	}
	rc := c.ToRowColumnDef()
	return &rc, nil
}

func rejectDocNestedDomainUpdate(
	ctx context.Context,
	mgr *collections.CollectionManager,
	table string,
	dc *collections.DocumentConstraints,
	colName string,
	enumCols *map[string]*persistedUserType,
	enumColsLoaded *bool,
) error {
	if dc == nil {
		return nil
	}
	dot := strings.IndexByte(colName, '.')
	if dot < 0 {
		return nil
	}
	top := colName[:dot]
	c, _, ok := docConstraintsColumnByName(dc, top)
	if !ok || c.Type != collections.RowColJSON || c.PrimaryKey {
		return nil
	}
	if !*enumColsLoaded && mgr != nil && table != "" {
		loaded, err := loadTableEnumColumnsCtx(ctx, mgr, table)
		if err != nil {
			return err
		}
		*enumCols = loaded
		*enumColsLoaded = true
	}
	if ut, isUT := (*enumCols)[top]; isUT && ut.Kind == UserTypeDomain {
		return &SQLStateError{
			Code:    "0A000",
			Message: fmt.Sprintf("treedb/sql: nested UPDATE on domain-constrained JSON column %q is not supported", top),
		}
	}
	return nil
}

func rowValueToDocGoValue(col collections.RowColumnDef, rv collections.RowValue, format collections.DocumentFormat) (any, error) {
	if rv.IsNull {
		return nil, nil
	}
	switch col.Type {
	case collections.RowColInt64:
		return rv.Int64, nil
	case collections.RowColUint64:
		return rv.Uint64, nil
	case collections.RowColFloat64:
		return rv.Float64, nil
	case collections.RowColBool:
		return rv.Bool, nil
	case collections.RowColString:
		return rv.String, nil
	case collections.RowColBytes:
		out := make([]byte, len(rv.Bytes))
		copy(out, rv.Bytes)
		return out, nil
	case collections.RowColJSON:
		raw := rv.Bytes
		if len(raw) == 0 {
			raw = []byte(rv.String)
		}
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		var parsed any
		if err := dec.Decode(&parsed); err != nil {
			return nil, fmt.Errorf("treedb/sql: invalid JSON for column %q: %w", col.Name, err)
		}
		if format == collections.DocumentFormatBSON {
			return convertJSONNumbersForBSON(parsed)
		}
		return parsed, nil
	case collections.RowColFloat32Vector:
		if len(rv.Float32Vector) == 0 {
			return nil, fmt.Errorf("treedb/sql: column %q float32_vector cannot be empty", col.Name)
		}
		out := make([]float32, len(rv.Float32Vector))
		copy(out, rv.Float32Vector)
		return out, nil
	default:
		return queryValueToGo(rowValueToQueryValue(col, rv)), nil
	}
}

func prepareInsertDocsWithMeta(
	ctx context.Context, mgr *collections.CollectionManager, col *collections.Collection,
	meta collections.CollectionMeta, stmt *InsertStmt, params []ParamValue,
	format collections.DocumentFormat, idColIdx, docColIdx int,
) ([][]byte, [][]byte, error) {
	if meta.Options.DocumentConstraints != nil {
		return prepareInsertDocsWithConstraints(ctx, mgr, col, meta.Options.DocumentConstraints, stmt, params, format, idColIdx)
	}
	return prepareInsertDocsWithMgr(ctx, mgr, stmt, params, format, idColIdx, docColIdx)
}

func prepareInsertDocsWithConstraints(
	ctx context.Context, mgr *collections.CollectionManager, col *collections.Collection,
	dc *collections.DocumentConstraints, stmt *InsertStmt, params []ParamValue,
	format collections.DocumentFormat, idColIdx int,
) ([][]byte, [][]byte, error) {
	enumCols, err := loadTableEnumColumnsCtx(ctx, mgr, stmt.Table)
	if err != nil {
		return nil, nil, err
	}
	numCols := len(dc.Columns)
	colDefs := make([]collections.RowColumnDef, numCols)
	for i, c := range dc.Columns {
		colDefs[i] = c.ToRowColumnDef()
	}
	pkDef, pkIdx, hasPK := docConstraintsPKCol(dc)
	pkIsID := hasPK && pkDef.Name == "_id"

	resolvedCols := make([]string, len(stmt.Columns))
	seenPaths := make(map[string]struct{}, len(stmt.Columns))
	insertToDC := make([]int, len(stmt.Columns))
	nestedToDC := make([]int, len(stmt.Columns))
	provided := make([]bool, numCols)
	nestedProvided := make([]bool, numCols)
	for ci, rawColName := range stmt.Columns {
		topQuoted := ci < len(stmt.ColumnsQuoted) && stmt.ColumnsQuoted[ci]
		colName := resolveDocAssignmentColumn(dc, rawColName, topQuoted)
		if _, dup := seenPaths[colName]; dup {
			return nil, nil, schemaErr("42701", "treedb/sql: column %q specified more than once in INSERT", colName)
		}
		seenPaths[colName] = struct{}{}
		resolvedCols[ci] = colName
		nestedToDC[ci] = -1
		di := docConstraintsColumnIndexByName(dc, colName)
		insertToDC[ci] = di
		if di >= 0 {
			if nestedProvided[di] {
				return nil, nil, fmt.Errorf("%w: cannot specify both %q and nested path targeting %q in INSERT", ErrSyntax, colName, colName)
			}
			provided[di] = true
			continue
		}
		if dot := strings.IndexByte(colName, '.'); dot >= 0 {
			top := colName[:dot]
			topIdx := docConstraintsColumnIndexByName(dc, top)
			if topIdx >= 0 {
				tc := dc.Columns[topIdx]
				if tc.PrimaryKey {
					return nil, nil, fmt.Errorf("%w: nested path %q on PRIMARY KEY column %q is not supported", ErrUnsupportedSQL, colName, top)
				}
				if tc.Type != collections.RowColJSON {
					return nil, nil, fmt.Errorf("treedb/sql: nested path %q only allowed on json columns", colName)
				}
				if provided[topIdx] {
					return nil, nil, fmt.Errorf("%w: cannot specify both %q and nested path %q in INSERT", ErrSyntax, top, colName)
				}
				nestedToDC[ci] = topIdx
				nestedProvided[topIdx] = true
			}
		}
	}
	for i := 0; i < len(resolvedCols); i++ {
		a := resolvedCols[i]
		for j := i + 1; j < len(resolvedCols); j++ {
			b := resolvedCols[j]
			if strings.HasPrefix(b, a+".") || strings.HasPrefix(a, b+".") {
				return nil, nil, fmt.Errorf("%w: conflicting nested INSERT targets %q and %q", ErrSyntax, a, b)
			}
		}
	}
	missingErr := func(name string) error {
		return &SQLStateError{Code: "23502", Message: fmt.Sprintf("treedb/sql: missing required NOT NULL column %q in INSERT into %q", name, stmt.Table)}
	}
	for di, c := range dc.Columns {
		if !provided[di] && !nestedProvided[di] && c.NotNull && !c.AutoIncrement && c.DefaultExpr == "" && !hasEffectiveDomainDefault(enumCols, c.Name) {
			return nil, nil, missingErr(c.Name)
		}
	}

	var stmtCtx context.Context
	getStmtCtx := func() context.Context {
		if stmtCtx == nil {
			stmtCtx = ensureColumnDefaultStatementCtx(ctx)
		}
		return stmtCtx
	}
	evalInsertDefault := func(rc collections.RowColumnDef) (collections.RowValue, error) {
		evalCol := rc
		ut, isEnum := enumCols[rc.Name]
		if isEnum {
			evalCol = resolveColumnDefaultDomainType(evalCol, ut)
		}
		rv, err := evalColumnDefaultRowValue(getStmtCtx(), evalCol, mgr)
		if err != nil {
			return collections.RowValue{}, wrapDocNotNullErr(err, rc.Name)
		}
		if isEnum {
			if ut.Kind == UserTypeDomain {
				rv, err = coerceRowValueForDomainContext(ctx, ut, evalCol, rv)
			} else {
				err = validateRowValueForEnumContext(ctx, ut, rv)
			}
			if err != nil {
				return collections.RowValue{}, err
			}
		}
		isJSONNull := rc.Type == collections.RowColJSON && rc.ArrayElementType == "" && !rv.IsNull && bytes.Equal(bytes.TrimSpace(rv.Bytes), []byte("null"))
		if (rv.IsNull || isJSONNull) && !rc.Nullable {
			return collections.RowValue{}, errDocNotNullViolation(rc.Name)
		}
		return rv, nil
	}

	ids := make([][]byte, len(stmt.Rows))
	docs := make([][]byte, len(stmt.Rows))
	cells := make([]collections.RowValue, numCols)
	assigned := make([]bool, numCols)
	nestedAssigned := make([]bool, numCols)
	var statementTimestamp string

	for ri, row := range stmt.Rows {
		if len(row) > len(stmt.Columns) {
			return nil, nil, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, len(row), len(stmt.Columns))
		}
		for ci := len(row); ci < len(stmt.Columns); ci++ {
			if di := insertToDC[ci]; di >= 0 && dc.Columns[di].NotNull && !dc.Columns[di].AutoIncrement && dc.Columns[di].DefaultExpr == "" && !hasEffectiveDomainDefault(enumCols, dc.Columns[di].Name) {
				return nil, nil, missingErr(dc.Columns[di].Name)
			}
		}
		clear(assigned)
		clear(nestedAssigned)
		for di := range cells {
			cells[di] = collections.RowNull()
		}

		docMap := make(map[string]any, len(stmt.Columns)+numCols)
		var explicitID []byte
		if idColIdx >= 0 && idColIdx < len(row) && !pkIsID {
			iv, err := evalDMLExprContext(ctx, row[idColIdx], params, mgr)
			if err != nil {
				return nil, nil, err
			}
			if explicitID, err = queryValueToIDBytes(iv); err != nil {
				return nil, nil, err
			}
		}

		for ci, expr := range row {
			colName, di := resolvedCols[ci], insertToDC[ci]
			if di < 0 {
				if ci == idColIdx || (isDefaultKeywordExpr(expr) && enumCols[colName] != nil && enumCols[colName].Kind == UserTypeDomain) {
					continue
				}
				v, err := evalDMLExprContext(ctx, expr, params, mgr)
				if err != nil {
					return nil, nil, err
				}
				if ut, isEnum := enumCols[colName]; isEnum {
					if v, err = evalUserTypeCastValueContext(ctx, v, ut); err != nil {
						return nil, nil, err
					}
				}
				setNestedMap(docMap, colName, queryValueToGo(v))
				if ndi := nestedToDC[ci]; ndi >= 0 {
					nestedAssigned[ndi] = true
				}
				continue
			}

			rc := colDefs[di]
			if isDefaultKeywordExpr(expr) {
				if rc.AutoIncrement || (rc.DefaultExpr == "" && enumCols[rc.Name] != nil && enumCols[rc.Name].Kind == UserTypeDomain) {
					continue
				}
				if rc.DefaultExpr != "" {
					rv, err := evalInsertDefault(rc)
					if err != nil {
						return nil, nil, err
					}
					cells[di], assigned[di] = rv, true
					continue
				}
				if !rc.Nullable {
					return nil, nil, errDocNotNullViolation(rc.Name)
				}
				continue
			}

			var rv collections.RowValue
			if rc.DeclaredType == "TIMESTAMP" && rc.Type == collections.RowColString && isInsertCurrentTimestamp(expr) {
				if statementTimestamp == "" {
					if statementTimestamp, err = formatInsertCurrentTimestamp(getStmtCtx()); err != nil {
						return nil, nil, err
					}
				}
				rv = collections.RowString(statementTimestamp)
			} else {
				evalCtx := ctx
				switch expr.(type) {
				case *LiteralExpr, *ParamExpr:
				default:
					evalCtx = getStmtCtx()
				}
				if rc.Type == collections.RowColJSON && rc.ArrayElementType == "" && (isFromJSONColLit(expr) || exprHasMixedJSON(expr, nil) || exprIsJSON(expr, nil)) {
					v, eErr := evalDMLExprForDocJSON(evalCtx, expr, params, mgr)
					if eErr != nil {
						return nil, nil, wrapDocNotNullErr(eErr, rc.Name)
					}
					if v.IsNullOrMissing() {
						if !rc.Nullable {
							return nil, nil, errDocNotNullViolation(rc.Name)
						}
						rv = collections.RowNull()
					} else if v.Kind == query.KindString {
						raw := []byte(v.AsString())
						if !json.Valid(raw) {
							return nil, nil, fmt.Errorf("treedb/sql: column %q requires valid JSON", rc.Name)
						}
						rv = collections.RowJSON(raw)
					} else if rv, err = evalExprToRowValueContext(evalCtx, &LiteralExpr{Val: v}, params, rc, mgr); err != nil {
						return nil, nil, wrapDocNotNullErr(err, rc.Name)
					}
				} else if rv, err = evalExprToRowValueContext(evalCtx, expr, params, rc, mgr); err != nil {
					if rc.Type == collections.RowColInt64 {
						err = wrapDocIntRangeErr(err)
					}
					return nil, nil, wrapDocNotNullErr(err, rc.Name)
				}
				if rc.Type == collections.RowColJSON && rc.ArrayElementType == "" && !rc.Nullable && !rv.IsNull && bytes.Equal(bytes.TrimSpace(rv.Bytes), []byte("null")) {
					return nil, nil, errDocNotNullViolation(rc.Name)
				}
			}
			if ut, isEnum := enumCols[rc.Name]; isEnum {
				if ut.Kind == UserTypeDomain {
					rv, err = coerceRowValueForDomainContext(ctx, ut, rc, rv)
				} else {
					err = validateRowValueForEnumContext(ctx, ut, rv)
				}
				if err != nil {
					return nil, nil, err
				}
			}
			if rc.Type == collections.RowColInt64 && !rv.IsNull {
				if err := checkDocIntWidthBounds(rc, rv.Int64); err != nil {
					return nil, nil, err
				}
			}
			cells[di], assigned[di] = rv, true
			if rc.AutoIncrement && !rv.IsNull {
				obsVal := rv.Int64
				if rc.Type == collections.RowColUint64 {
					if rv.Uint64 > math.MaxInt64 {
						obsVal = math.MaxInt64
					} else {
						obsVal = int64(rv.Uint64)
					}
				}
				if err := observeSerialValue(ctx, mgr, col, stmt.Table, rc.Name, obsVal); err != nil {
					return nil, nil, err
				}
			}
		}

		for di, rc := range colDefs {
			if nestedAssigned[di] {
				if ut, ok := enumCols[rc.Name]; ok && ut.Kind == UserTypeDomain {
					raw, mErr := json.Marshal(docMap[rc.Name])
					if mErr != nil {
						return nil, nil, fmt.Errorf("treedb/sql: invalid JSON for column %q: %w", rc.Name, mErr)
					}
					if _, err := coerceRowValueForDomainContext(ctx, ut, rc, collections.RowJSON(raw)); err != nil {
						return nil, nil, wrapDocNotNullErr(err, rc.Name)
					}
				}
				continue
			}
			if nestedProvided[di] && !rc.Nullable && rc.DefaultExpr == "" && !hasEffectiveDomainDefault(enumCols, rc.Name) {
				return nil, nil, missingErr(rc.Name)
			}
			if rc.AutoIncrement && !assigned[di] {
				nextVal, err := nextSerialValue(ctx, mgr, col, stmt.Table, rc.Name)
				if err != nil {
					return nil, nil, err
				}
				if rc.Type == collections.RowColUint64 {
					cells[di] = collections.RowUint64(uint64(nextVal))
				} else {
					cells[di] = collections.RowInt64(nextVal)
				}
				assigned[di] = true
			} else if !assigned[di] {
				if rc.DefaultExpr != "" {
					rv, err := evalInsertDefault(rc)
					if err != nil {
						return nil, nil, err
					}
					cells[di], assigned[di] = rv, true
				} else if ut, ok := enumCols[rc.Name]; ok && ut.Kind == UserTypeDomain {
					rv, err := evalDomainDefaultAndValidateContext(ctx, ut, rc, mgr)
					if err != nil {
						return nil, nil, wrapDocNotNullErr(err, rc.Name)
					}
					isJSONNull := rc.Type == collections.RowColJSON && rc.ArrayElementType == "" && !rv.IsNull && bytes.Equal(bytes.TrimSpace(rv.Bytes), []byte("null"))
					if (rv.IsNull || isJSONNull) && !rc.Nullable {
						return nil, nil, errDocNotNullViolation(rc.Name)
					}
					cells[di], assigned[di] = rv, true
				}
			}
			if rc.Type == collections.RowColInt64 && assigned[di] && !cells[di].IsNull {
				if err := checkDocIntWidthBounds(rc, cells[di].Int64); err != nil {
					return nil, nil, err
				}
			}
			if rc.Name != "_id" && (assigned[di] || provided[di]) {
				gv, err := rowValueToDocGoValue(rc, cells[di], format)
				if err != nil {
					return nil, nil, err
				}
				docMap[rc.Name] = gv
			}
		}

		for colName, ut := range enumCols {
			if ut.Kind != UserTypeDomain || docConstraintsColumnIndexByName(dc, colName) >= 0 {
				continue
			}
			if _, ok := docMap[colName]; ok {
				continue
			}
			v, err := evalDomainDefaultQueryValueAndValidateContext(ctx, ut, mgr)
			if err != nil {
				return nil, nil, err
			}
			if !v.IsNullOrMissing() {
				setNestedMap(docMap, colName, queryValueToGo(v))
			}
		}

		if hasPK {
			if cells[pkIdx].IsNull {
				return nil, nil, errDocNotNullViolation(pkDef.Name)
			}
			pkID, err := collections.EncodeRowPrimaryKeyID(colDefs[pkIdx], cells[pkIdx])
			if err != nil {
				return nil, nil, err
			}
			if !pkIsID && idColIdx >= 0 && idColIdx < len(row) && !bytes.Equal(explicitID, pkID) {
				return nil, nil, fmt.Errorf("treedb/sql: explicit _id %q conflicts with PRIMARY KEY column %q value %q", string(explicitID), pkDef.Name, string(pkID))
			}
			ids[ri] = pkID
		} else if len(explicitID) > 0 {
			ids[ri] = explicitID
		} else {
			ids[ri] = nextAutoRowID()
		}

		if format == collections.DocumentFormatBSON && len(ids[ri]) > 0 {
			docMap["_id"] = string(ids[ri])
		}
		encoded, err := encodeMapForFormat(docMap, format)
		if err != nil {
			return nil, nil, err
		}
		docs[ri] = encoded
	}
	return ids, docs, nil
}
