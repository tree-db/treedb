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
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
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
	return &collections.RowSchema{
		Columns:              cols,
		OrderedPrimaryKeyIDs: dc.OrderedPrimaryKeyIDs,
	}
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
		var err error
		rawJSON, err = materializeTemplateV1DocJSON(doc, stagedRawJSON, hasStagedRaw, nil, col, nil)
		if err != nil {
			return nil, false, err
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

func docIntWidthCheckKind(col collections.RowColumnDef) uint8 {
	if col.Type == collections.RowColInt64 && col.ArrayElementType == "" {
		raw := strings.TrimSpace(rowDeclaredSQLType(col))
		switch len(raw) {
		case 0:
			return 0
		case 3:
			if strings.EqualFold(raw, "INT") {
				return 4
			}
		case 4:
			if strings.EqualFold(raw, "INT8") {
				return 0
			}
			if strings.EqualFold(raw, "INT4") {
				return 4
			}
			if strings.EqualFold(raw, "INT2") {
				return 2
			}
		case 5:
			if strings.EqualFold(raw, "INT64") {
				return 0
			}
		case 6:
			if strings.EqualFold(raw, "BIGINT") {
				return 0
			}
			if strings.EqualFold(raw, "SERIAL") {
				return 4
			}
		case 7:
			if strings.EqualFold(raw, "INTEGER") {
				return 4
			}
		case 8:
			if strings.EqualFold(raw, "SMALLINT") {
				return 2
			}
		case 9:
			if strings.EqualFold(raw, "BIGSERIAL") {
				return 0
			}
		case 11:
			if strings.EqualFold(raw, "SMALLSERIAL") {
				return 2
			}
		}
	}
	switch TypeFromRowColumn(col).Kind {
	case SQLTypeInt2:
		return 2
	case SQLTypeInt4:
		return 4
	}
	return 0
}

func checkDocIntWidthBounds(col collections.RowColumnDef, v int64) error {
	switch docIntWidthCheckKind(col) {
	case 2:
		if v < math.MinInt16 || v > math.MaxInt16 {
			return schemaErr("22003", "smallint out of range for column %q", col.Name)
		}
	case 4:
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

func isSameDocUpdateTargetForMeta(meta collections.CollectionMeta, target string, id *IdentExpr) bool {
	if id == nil {
		return false
	}
	rhs := id.Path()
	rhsQuoted := len(id.quotedParts) > 0 && id.quotedParts[0]
	return resolveDocMetaColumn(meta, rhs, rhsQuoted) == target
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

// resolveDocMetaColumn resolves an unquoted document DML/ON CONFLICT target
// column against both DocumentConstraints and unconstrained DeclaredColumns /
// index fields so unquoted spellings (e.g. `email` targeting `Email TEXT UNIQUE`)
// map to the declared field spelling while preserving exact matching for quoted
// identifiers (`"email"`) and non-foldable quoted DocumentConstraints columns.
func resolveDocMetaColumn(meta collections.CollectionMeta, colName string, quoted bool) string {
	if colName == "" || quoted {
		return colName
	}
	dc := meta.Options.DocumentConstraints
	resolveTop := func(seg string) string {
		lower := strings.ToLower(seg)
		if dc != nil {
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
		}
		isNonFoldableDocCol := func(name string) bool {
			if dc != nil {
				if c, _, ok := docConstraintsColumnByName(dc, name); ok && !c.FoldName && c.Name != lower {
					return true
				}
			}
			if meta.Options.DeclaredColumnTypes != nil {
				if dt, ok := lookupDeclaredColumnTypeEntry(meta.Options.DeclaredColumnTypes, name); ok && !dt.FoldName && dt.Name != lower {
					return true
				}
			}
			return false
		}
		if meta.Options.DeclaredColumns != nil {
			for _, name := range *meta.Options.DeclaredColumns {
				if name == lower {
					return name
				}
			}
			var foldedMatch string
			foldedCount := 0
			for _, name := range *meta.Options.DeclaredColumns {
				if isNonFoldableDocCol(name) {
					continue
				}
				if strings.ToLower(name) == lower {
					foldedMatch = name
					foldedCount++
				}
			}
			if foldedCount == 1 {
				return foldedMatch
			}
			for _, name := range *meta.Options.DeclaredColumns {
				if name == seg {
					return name
				}
			}
		}
		var idxFolded string
		idxFoldedCount := 0
		for _, idx := range meta.Indexes {
			for _, field := range indexDefinitionFields(idx) {
				if strings.ContainsRune(field, '.') {
					continue
				}
				if field == lower {
					return field
				}
				if !isNonFoldableDocCol(field) && strings.ToLower(field) == lower {
					if idxFolded != field {
						idxFolded = field
						idxFoldedCount++
					}
				}
			}
		}
		if idxFoldedCount == 1 {
			return idxFolded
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

type pooledInsertDocsSlab struct {
	ids                [][]byte
	docs               [][]byte
	usedRows           int
	docSlab            []byte
	idSlab             []byte
	colDefs            []collections.RowColumnDef
	colEnum            []*persistedUserType
	colMissingRequired []bool
	resolvedCols       []string
	insertToDC         []int
	nestedToDC         []int
	provided           []bool
	nestedProvided     []bool
	directFields       []docDirectField
	prefixBuf          []byte
	cells              []collections.RowValue
	assigned           []bool
	scratch            []byte
}

var insertDocsSlabPool = sync.Pool{
	New: func() any { return &pooledInsertDocsSlab{} },
}

func releasePooledInsertDocsSlab(s *pooledInsertDocsSlab) {
	if s == nil {
		return
	}
	if cap(s.ids) > 8192 {
		s.ids = nil
	} else {
		if s.usedRows > 0 && s.usedRows <= len(s.ids) {
			clear(s.ids[:s.usedRows])
		} else if len(s.ids) > 0 {
			clear(s.ids)
		}
		s.ids = s.ids[:0]
	}
	if cap(s.docs) > 8192 {
		s.docs = nil
	} else {
		if s.usedRows > 0 && s.usedRows <= len(s.docs) {
			clear(s.docs[:s.usedRows])
		} else if len(s.docs) > 0 {
			clear(s.docs)
		}
		s.docs = s.docs[:0]
	}
	s.usedRows = 0
	if cap(s.docSlab) > 512<<10 {
		s.docSlab = nil
	} else {
		s.docSlab = s.docSlab[:0]
	}
	if cap(s.idSlab) > 128<<10 {
		s.idSlab = nil
	} else {
		s.idSlab = s.idSlab[:0]
	}
	if cap(s.colDefs) > 128 {
		s.colDefs = nil
		s.colEnum = nil
		s.colMissingRequired = nil
		s.provided = nil
		s.nestedProvided = nil
		s.directFields = nil
		s.cells = nil
		s.assigned = nil
	} else {
		clear(s.colDefs)
		clear(s.colEnum)
		clear(s.directFields)
		clear(s.cells)
		s.colDefs = s.colDefs[:0]
		s.colEnum = s.colEnum[:0]
		s.colMissingRequired = s.colMissingRequired[:0]
		s.provided = s.provided[:0]
		s.nestedProvided = s.nestedProvided[:0]
		s.directFields = s.directFields[:0]
		s.cells = s.cells[:0]
		s.assigned = s.assigned[:0]
	}
	if cap(s.resolvedCols) > 128 {
		s.resolvedCols = nil
		s.insertToDC = nil
		s.nestedToDC = nil
	} else {
		clear(s.resolvedCols)
		s.resolvedCols = s.resolvedCols[:0]
		s.insertToDC = s.insertToDC[:0]
		s.nestedToDC = s.nestedToDC[:0]
	}
	if cap(s.scratch) > 64<<10 {
		s.scratch = nil
	} else {
		s.scratch = s.scratch[:0]
	}
	if cap(s.prefixBuf) > 4<<10 {
		s.prefixBuf = nil
	} else {
		s.prefixBuf = s.prefixBuf[:0]
	}
	insertDocsSlabPool.Put(s)
}

func prepareInsertDocsWithMeta(
	ctx context.Context, mgr *collections.CollectionManager, col *collections.Collection,
	meta collections.CollectionMeta, stmt *InsertStmt, params []ParamValue,
	format collections.DocumentFormat, idColIdx, docColIdx int,
) ([][]byte, [][]byte, error) {
	if meta.Options.DocumentConstraints != nil {
		return prepareInsertDocsWithConstraintsAndMetaWithSlab(ctx, mgr, col, meta, meta.Options.DocumentConstraints, stmt, params, format, idColIdx, nil)
	}
	return prepareInsertDocsWithMgrAndMeta(ctx, mgr, meta, stmt, params, format, idColIdx, docColIdx)
}

func prepareInsertDocsWithMetaPooled(
	ctx context.Context, mgr *collections.CollectionManager, col *collections.Collection,
	meta collections.CollectionMeta, stmt *InsertStmt, params []ParamValue,
	format collections.DocumentFormat, idColIdx, docColIdx int,
) ([][]byte, [][]byte, func(), error) {
	if meta.Options.DocumentConstraints != nil {
		slab := insertDocsSlabPool.Get().(*pooledInsertDocsSlab)
		ids, docs, err := prepareInsertDocsWithConstraintsAndMetaWithSlab(ctx, mgr, col, meta, meta.Options.DocumentConstraints, stmt, params, format, idColIdx, slab)
		if err != nil {
			releasePooledInsertDocsSlab(slab)
			return nil, nil, nil, err
		}
		return ids, docs, func() { releasePooledInsertDocsSlab(slab) }, nil
	}
	ids, docs, err := prepareInsertDocsWithMgrAndMeta(ctx, mgr, meta, stmt, params, format, idColIdx, docColIdx)
	return ids, docs, func() {}, err
}

type docDirectField struct {
	colIdx      int
	stmtColIdx  int
	prefixStart int
	prefixEnd   int
	key         string
	jsonPrefix  string
}

type docExtraDomainCol struct {
	name string
	ut   *persistedUserType
}

var docBSONArrayIdx = [64]string{
	"0", "1", "2", "3", "4", "5", "6", "7", "8", "9",
	"10", "11", "12", "13", "14", "15", "16", "17", "18", "19",
	"20", "21", "22", "23", "24", "25", "26", "27", "28", "29",
	"30", "31", "32", "33", "34", "35", "36", "37", "38", "39",
	"40", "41", "42", "43", "44", "45", "46", "47", "48", "49",
	"50", "51", "52", "53", "54", "55", "56", "57", "58", "59",
	"60", "61", "62", "63",
}

func docBSONArrayKey(i int) string {
	if i >= 0 && i < len(docBSONArrayIdx) {
		return docBSONArrayIdx[i]
	}
	return strconv.Itoa(i)
}

func isKnownDocDirectColType(t collections.RowColumnType) bool {
	switch t {
	case collections.RowColInt64,
		collections.RowColUint64,
		collections.RowColFloat64,
		collections.RowColBool,
		collections.RowColString,
		collections.RowColBytes,
		collections.RowColJSON,
		collections.RowColFloat32Vector:
		return true
	default:
		return false
	}
}

func decodeDocJSONCellValue(col collections.RowColumnDef, rv collections.RowValue) (any, error) {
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
	return parsed, nil
}

const docPKHexDigits = "0123456789abcdef"

func appendOrderedUint64HexID(dst []byte, u uint64) ([]byte, []byte) {
	start := len(dst)
	if cap(dst)-start < 16 {
		dst = slices.Grow(dst, 16)
	}
	dst = dst[:start+16]
	b := dst[start : start+16 : start+16]
	b[15] = docPKHexDigits[u&0xf]
	b[14] = docPKHexDigits[(u>>4)&0xf]
	b[13] = docPKHexDigits[(u>>8)&0xf]
	b[12] = docPKHexDigits[(u>>12)&0xf]
	b[11] = docPKHexDigits[(u>>16)&0xf]
	b[10] = docPKHexDigits[(u>>20)&0xf]
	b[9] = docPKHexDigits[(u>>24)&0xf]
	b[8] = docPKHexDigits[(u>>28)&0xf]
	b[7] = docPKHexDigits[(u>>32)&0xf]
	b[6] = docPKHexDigits[(u>>36)&0xf]
	b[5] = docPKHexDigits[(u>>40)&0xf]
	b[4] = docPKHexDigits[(u>>44)&0xf]
	b[3] = docPKHexDigits[(u>>48)&0xf]
	b[2] = docPKHexDigits[(u>>52)&0xf]
	b[1] = docPKHexDigits[(u>>56)&0xf]
	b[0] = docPKHexDigits[(u>>60)&0xf]
	return dst, b
}

func appendRowSchemaJSONStringBytes(dst, s []byte) []byte {
	dst = append(dst, '"')
	n := len(s)
	i := 0
	for i+4 <= n {
		b0, b1, b2, b3 := s[i], s[i+1], s[i+2], s[i+3]
		if (b0|b1|b2|b3) < utf8.RuneSelf &&
			rowSchemaJSONHTMLSafeSet[b0] &&
			rowSchemaJSONHTMLSafeSet[b1] &&
			rowSchemaJSONHTMLSafeSet[b2] &&
			rowSchemaJSONHTMLSafeSet[b3] {
			i += 4
			continue
		}
		break
	}
	for i < n {
		b := s[i]
		if b < utf8.RuneSelf && rowSchemaJSONHTMLSafeSet[b] {
			i++
			continue
		}
		break
	}
	if i == n {
		dst = append(dst, s...)
		return append(dst, '"')
	}

	start := 0
	for i < n {
		if b := s[i]; b < utf8.RuneSelf {
			if rowSchemaJSONHTMLSafeSet[b] {
				i++
				continue
			}
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			switch b {
			case '\\', '"':
				dst = append(dst, '\\', b)
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', rowSchemaJSONHexDigits[b>>4], rowSchemaJSONHexDigits[b&0xF])
			}
			i++
			start = i
			continue
		}
		c, size := utf8.DecodeRune(s[i:])
		if c == utf8.RuneError && size == 1 {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, `\ufffd`...)
			i += size
			start = i
			continue
		}
		if c == '\u2028' || c == '\u2029' {
			if start < i {
				dst = append(dst, s[start:i]...)
			}
			dst = append(dst, `\u202`...)
			dst = append(dst, rowSchemaJSONHexDigits[c&0xF])
			i += size
			start = i
			continue
		}
		i += size
	}
	if start < n {
		dst = append(dst, s[start:]...)
	}
	return append(dst, '"')
}

func isDocColSimpleLower(s string) (allLower, hasDot bool) {
	allLower = true
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '.' {
			hasDot = true
		} else if c >= 'A' && c <= 'Z' {
			allLower = false
		}
	}
	return allLower, hasDot
}

func docHasDotPrefix(s, prefix string) bool {
	return len(s) > len(prefix) && s[len(prefix)] == '.' && s[:len(prefix)] == prefix
}

func appendDocCellJSON(dst []byte, col collections.RowColumnDef, rv collections.RowValue) ([]byte, error) {
	return appendDocCellJSONPtr(dst, &col, &rv)
}

func appendDocCellJSONPtr(dst []byte, col *collections.RowColumnDef, rv *collections.RowValue) ([]byte, error) {
	if rv.IsNull {
		return append(dst, "null"...), nil
	}
	switch col.Type {
	case collections.RowColInt64:
		return strconv.AppendInt(dst, rv.Int64, 10), nil
	case collections.RowColUint64:
		return strconv.AppendUint(dst, rv.Uint64, 10), nil
	case collections.RowColFloat64:
		return appendRowSchemaJSONFloat64(dst, rv.Float64, col.Name)
	case collections.RowColBool:
		if rv.Bool {
			return append(dst, "true"...), nil
		}
		return append(dst, "false"...), nil
	case collections.RowColString:
		return appendRowSchemaJSONString(dst, rv.String), nil
	case collections.RowColBytes:
		dst = append(dst, '"')
		dst = base64.StdEncoding.AppendEncode(dst, rv.Bytes)
		return append(dst, '"'), nil
	case collections.RowColJSON:
		parsed, err := decodeDocJSONCellValue(*col, *rv)
		if err != nil {
			return nil, err
		}
		encoded, err := json.Marshal(parsed)
		if err != nil {
			return nil, err
		}
		return append(dst, encoded...), nil
	case collections.RowColFloat32Vector:
		if len(rv.Float32Vector) == 0 {
			return nil, fmt.Errorf("treedb/sql: column %q float32_vector cannot be empty", col.Name)
		}
		dst = append(dst, '[')
		var err error
		for i, elem := range rv.Float32Vector {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst, err = appendRowSchemaJSONFloat32(dst, elem, col.Name)
			if err != nil {
				return nil, err
			}
		}
		return append(dst, ']'), nil
	default:
		return nil, fmt.Errorf("treedb/sql: unsupported column type %q for %q", col.Type, col.Name)
	}
}

func validateDocBSONFieldName(key string) error {
	if strings.IndexByte(key, 0) >= 0 {
		return fmt.Errorf("treedb/sql: BSON field name %q contains NUL byte", key)
	}
	return nil
}

func validateDocBSONValueKeys(v any) error {
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			if err := validateDocBSONFieldName(k); err != nil {
				return err
			}
			if err := validateDocBSONValueKeys(val); err != nil {
				return err
			}
		}
	case []any:
		for _, elem := range x {
			if err := validateDocBSONValueKeys(elem); err != nil {
				return err
			}
		}
	}
	return nil
}

func appendDocBSONAnyElement(dst []byte, key string, v any) ([]byte, error) {
	if err := validateDocBSONFieldName(key); err != nil {
		return nil, err
	}
	switch x := v.(type) {
	case nil:
		return bsoncore.AppendNullElement(dst, key), nil
	case bool:
		return bsoncore.AppendBooleanElement(dst, key, x), nil
	case int64:
		return bsoncore.AppendInt64Element(dst, key, x), nil
	case float64:
		return bsoncore.AppendDoubleElement(dst, key, x), nil
	case string:
		return bsoncore.AppendStringElement(dst, key, x), nil
	case []any:
		idx, b := bsoncore.AppendArrayElementStart(dst, key)
		var err error
		for i, elem := range x {
			b, err = appendDocBSONAnyElement(b, docBSONArrayKey(i), elem)
			if err != nil {
				return nil, err
			}
		}
		return bsoncore.AppendArrayEnd(b, idx)
	case map[string]any:
		idx, b := bsoncore.AppendDocumentElementStart(dst, key)
		var err error
		for k, val := range x {
			b, err = appendDocBSONAnyElement(b, k, val)
			if err != nil {
				return nil, err
			}
		}
		return bsoncore.AppendDocumentEnd(b, idx)
	default:
		return nil, fmt.Errorf("treedb/sql: unsupported BSON value type %T for field %q", v, key)
	}
}

func appendDocCellBSON(dst []byte, key string, col collections.RowColumnDef, rv collections.RowValue) ([]byte, error) {
	if err := validateDocBSONFieldName(key); err != nil {
		return nil, err
	}
	if rv.IsNull {
		return bsoncore.AppendNullElement(dst, key), nil
	}
	switch col.Type {
	case collections.RowColInt64:
		return bsoncore.AppendInt64Element(dst, key, rv.Int64), nil
	case collections.RowColUint64:
		if rv.Uint64 <= math.MaxInt64 {
			return bsoncore.AppendInt64Element(dst, key, int64(rv.Uint64)), nil
		}
		if d, err := bson.ParseDecimal128(strconv.FormatUint(rv.Uint64, 10)); err == nil {
			h, l := d.GetBytes()
			return bsoncore.AppendDecimal128Element(dst, key, h, l), nil
		}
		return bsoncore.AppendDoubleElement(dst, key, float64(rv.Uint64)), nil
	case collections.RowColFloat64:
		return bsoncore.AppendDoubleElement(dst, key, rv.Float64), nil
	case collections.RowColBool:
		return bsoncore.AppendBooleanElement(dst, key, rv.Bool), nil
	case collections.RowColString:
		return bsoncore.AppendStringElement(dst, key, rv.String), nil
	case collections.RowColBytes:
		return bsoncore.AppendBinaryElement(dst, key, 0x00, rv.Bytes), nil
	case collections.RowColJSON:
		parsed, err := decodeDocJSONCellValue(col, rv)
		if err != nil {
			return nil, err
		}
		converted, err := convertJSONNumbersForBSON(parsed)
		if err != nil {
			return nil, err
		}
		return appendDocBSONAnyElement(dst, key, converted)
	case collections.RowColFloat32Vector:
		if len(rv.Float32Vector) == 0 {
			return nil, fmt.Errorf("treedb/sql: column %q float32_vector cannot be empty", col.Name)
		}
		idx, b := bsoncore.AppendArrayElementStart(dst, key)
		for i, elem := range rv.Float32Vector {
			b = bsoncore.AppendDoubleElement(b, docBSONArrayKey(i), float64(elem))
		}
		return bsoncore.AppendArrayEnd(b, idx)
	default:
		return nil, fmt.Errorf("treedb/sql: unsupported column type %q for %q", col.Type, col.Name)
	}
}

func resolveDocInsertRowIDInto(
	idSlab *[]byte,
	hasPK, pkIsID bool,
	pkDef collections.DocumentColumnConstraint,
	pkColDef collections.RowColumnDef,
	pkCell collections.RowValue,
	idColIdx, rowLen int,
	explicitID []byte,
) ([]byte, error) {
	return resolveDocInsertRowIDIntoPtr(idSlab, hasPK, pkIsID, &pkDef, &pkColDef, &pkCell, idColIdx, rowLen, explicitID)
}

func resolveDocInsertRowIDIntoPtr(
	idSlab *[]byte,
	hasPK, pkIsID bool,
	pkDef *collections.DocumentColumnConstraint,
	pkColDef *collections.RowColumnDef,
	pkCell *collections.RowValue,
	idColIdx, rowLen int,
	explicitID []byte,
) ([]byte, error) {
	if hasPK {
		if pkCell.IsNull {
			return nil, errDocNotNullViolation(pkDef.Name)
		}
		var (
			pkID []byte
			err  error
		)
		if idSlab != nil {
			switch pkColDef.Type {
			case collections.RowColInt64:
				*idSlab, pkID = appendOrderedUint64HexID(*idSlab, uint64(pkCell.Int64)^(uint64(1)<<63))
			case collections.RowColUint64:
				*idSlab, pkID = appendOrderedUint64HexID(*idSlab, pkCell.Uint64)
			default:
				*idSlab, pkID, err = collections.AppendRowPrimaryKeyID(*idSlab, *pkColDef, *pkCell)
			}
		} else {
			pkID, err = collections.EncodeRowPrimaryKeyID(*pkColDef, *pkCell)
		}
		if err != nil {
			return nil, err
		}
		if !pkIsID && idColIdx >= 0 && idColIdx < rowLen && !bytes.Equal(explicitID, pkID) {
			return nil, fmt.Errorf("treedb/sql: explicit _id %q conflicts with PRIMARY KEY column %q value %q", string(explicitID), pkDef.Name, string(pkID))
		}
		return pkID, nil
	}
	if len(explicitID) > 0 {
		return explicitID, nil
	}
	return nextAutoRowID(), nil
}

func resolveDocInsertRowID(
	hasPK, pkIsID bool,
	pkDef collections.DocumentColumnConstraint,
	pkColDef collections.RowColumnDef,
	pkCell collections.RowValue,
	idColIdx, rowLen int,
	explicitID []byte,
) ([]byte, error) {
	return resolveDocInsertRowIDInto(nil, hasPK, pkIsID, pkDef, pkColDef, pkCell, idColIdx, rowLen, explicitID)
}

func prepareInsertDocsWithConstraints(
	ctx context.Context, mgr *collections.CollectionManager, col *collections.Collection,
	dc *collections.DocumentConstraints, stmt *InsertStmt, params []ParamValue,
	format collections.DocumentFormat, idColIdx int,
) ([][]byte, [][]byte, error) {
	var meta collections.CollectionMeta
	meta.Options.DocumentConstraints = dc
	return prepareInsertDocsWithConstraintsAndMetaWithSlab(ctx, mgr, col, meta, dc, stmt, params, format, idColIdx, nil)
}

func prepareInsertDocsWithConstraintsAndMeta(
	ctx context.Context, mgr *collections.CollectionManager, col *collections.Collection,
	meta collections.CollectionMeta, dc *collections.DocumentConstraints, stmt *InsertStmt, params []ParamValue,
	format collections.DocumentFormat, idColIdx int,
) ([][]byte, [][]byte, error) {
	return prepareInsertDocsWithConstraintsAndMetaWithSlab(ctx, mgr, col, meta, dc, stmt, params, format, idColIdx, nil)
}

func prepareInsertDocsWithConstraintsAndMetaWithSlab(
	ctx context.Context, mgr *collections.CollectionManager, col *collections.Collection,
	meta collections.CollectionMeta, dc *collections.DocumentConstraints, stmt *InsertStmt, params []ParamValue,
	format collections.DocumentFormat, idColIdx int, slab *pooledInsertDocsSlab,
) ([][]byte, [][]byte, error) {
	enumCols, err := loadTableEnumColumnsCtx(ctx, mgr, stmt.Table)
	if err != nil {
		return nil, nil, err
	}
	numCols := len(dc.Columns)
	var (
		colDefs            []collections.RowColumnDef
		colEnum            []*persistedUserType
		colMissingRequired []bool
	)
	if slab != nil {
		if cap(slab.colDefs) < numCols {
			slab.colDefs = make([]collections.RowColumnDef, numCols)
			slab.colEnum = make([]*persistedUserType, numCols)
			slab.colMissingRequired = make([]bool, numCols)
		} else {
			slab.colDefs = slab.colDefs[:numCols]
			slab.colEnum = slab.colEnum[:numCols]
			clear(slab.colEnum)
			slab.colMissingRequired = slab.colMissingRequired[:numCols]
			clear(slab.colMissingRequired)
		}
		colDefs = slab.colDefs
		colEnum = slab.colEnum
		colMissingRequired = slab.colMissingRequired
	} else {
		colDefs = make([]collections.RowColumnDef, numCols)
		colEnum = make([]*persistedUserType, numCols)
		colMissingRequired = make([]bool, numCols)
	}
	hasUnknownColType := false
	hasJSONCol := false
	hasAutoInc := false
	hasDefaultExpr := false
	hasUUIDCol := false
	hasTimestampCol := false
	hasBytesCol := false
	hasFloat32Vec := false
	hasIDColInDC := false
	for i := range dc.Columns {
		c := &dc.Columns[i]
		colDefs[i] = c.ToRowColumnDef()
		if len(enumCols) > 0 {
			colEnum[i] = enumCols[c.Name]
		}
		ut := colEnum[i]
		hasDomDef := ut != nil && ut.Kind == UserTypeDomain && effectiveDomainDefaultExpr(ut) != ""
		colMissingRequired[i] = c.NotNull && !c.AutoIncrement && c.DefaultExpr == "" && !hasDomDef
		if c.AutoIncrement {
			hasAutoInc = true
		}
		if c.DefaultExpr != "" {
			hasDefaultExpr = true
		}
		if c.Name == "_id" {
			hasIDColInDC = true
		} else {
			switch c.Type {
			case collections.RowColInt64, collections.RowColUint64, collections.RowColFloat64, collections.RowColBool:
			case collections.RowColString:
				if isUUIDDeclaredType(c.DeclaredType) {
					hasUUIDCol = true
				}
				if c.DeclaredType == "TIMESTAMP" {
					hasTimestampCol = true
				}
			case collections.RowColBytes:
				hasBytesCol = true
			case collections.RowColJSON:
				hasJSONCol = true
			case collections.RowColFloat32Vector:
				hasFloat32Vec = true
			default:
				hasUnknownColType = true
			}
		}
	}
	var extraDomainCols []docExtraDomainCol
	for colName, ut := range enumCols {
		if ut != nil && ut.Kind == UserTypeDomain && docConstraintsColumnIndexByName(dc, colName) < 0 {
			extraDomainCols = append(extraDomainCols, docExtraDomainCol{name: colName, ut: ut})
		}
	}
	pkDef, pkIdx, hasPK := docConstraintsPKCol(dc)
	pkIsID := hasPK && pkDef.Name == "_id"
	pkIsFixedInt := hasPK && (dc.Columns[pkIdx].Type == collections.RowColInt64 || dc.Columns[pkIdx].Type == collections.RowColUint64)

	nStmtCols := len(stmt.Columns)
	var (
		resolvedCols   []string
		insertToDC     []int
		nestedToDC     []int
		provided       []bool
		nestedProvided []bool
	)
	if slab != nil {
		if cap(slab.resolvedCols) < nStmtCols {
			slab.resolvedCols = make([]string, nStmtCols)
			slab.insertToDC = make([]int, nStmtCols)
			slab.nestedToDC = make([]int, nStmtCols)
		} else {
			slab.resolvedCols = slab.resolvedCols[:nStmtCols]
			slab.insertToDC = slab.insertToDC[:nStmtCols]
			slab.nestedToDC = slab.nestedToDC[:nStmtCols]
		}
		if cap(slab.provided) < numCols {
			slab.provided = make([]bool, numCols)
			slab.nestedProvided = make([]bool, numCols)
		} else {
			slab.provided = slab.provided[:numCols]
			clear(slab.provided)
			slab.nestedProvided = slab.nestedProvided[:numCols]
			clear(slab.nestedProvided)
		}
		resolvedCols = slab.resolvedCols
		insertToDC = slab.insertToDC
		nestedToDC = slab.nestedToDC
		provided = slab.provided
		nestedProvided = slab.nestedProvided
	} else {
		resolvedCols = make([]string, nStmtCols)
		insertToDC = make([]int, nStmtCols)
		nestedToDC = make([]int, nStmtCols)
		provided = make([]bool, numCols)
		nestedProvided = make([]bool, numCols)
	}
	var seenPaths map[string]struct{}
	if nStmtCols > 16 {
		seenPaths = make(map[string]struct{}, nStmtCols)
	}
	hasNestedProvided := false
	hasUnmappedInsertCol := false
	hasDotCol := false
	for ci, rawColName := range stmt.Columns {
		topQuoted := ci < len(stmt.ColumnsQuoted) && stmt.ColumnsQuoted[ci]
		var (
			colName string
			di      = -1
		)
		if rawColName != "" {
			allLower, hasDot := isDocColSimpleLower(rawColName)
			if !hasDot && (topQuoted || allLower) {
				if ci < numCols && dc.Columns[ci].Name == rawColName {
					colName = rawColName
					di = ci
				} else if idx := docConstraintsColumnIndexByName(dc, rawColName); idx >= 0 {
					colName = rawColName
					di = idx
				}
			}
		}
		if di < 0 {
			colName = resolveDocMetaColumn(meta, rawColName, topQuoted)
			di = docConstraintsColumnIndexByName(dc, colName)
		}
		if seenPaths != nil {
			if _, dup := seenPaths[colName]; dup {
				return nil, nil, schemaErr("42701", "treedb/sql: column %q specified more than once in INSERT", colName)
			}
			seenPaths[colName] = struct{}{}
		} else {
			for j := 0; j < ci; j++ {
				if resolvedCols[j] == colName {
					return nil, nil, schemaErr("42701", "treedb/sql: column %q specified more than once in INSERT", colName)
				}
			}
		}
		if strings.IndexByte(colName, '.') >= 0 {
			hasDotCol = true
		}
		resolvedCols[ci] = colName
		nestedToDC[ci] = -1
		insertToDC[ci] = di
		if di >= 0 {
			if nestedProvided[di] {
				return nil, nil, fmt.Errorf("%w: cannot specify both %q and nested path targeting %q in INSERT", ErrSyntax, colName, colName)
			}
			provided[di] = true
			continue
		}
		if ci != idColIdx {
			hasUnmappedInsertCol = true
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
				hasNestedProvided = true
			}
		}
	}
	if hasDotCol {
		for i := 0; i < len(resolvedCols); i++ {
			a := resolvedCols[i]
			for j := i + 1; j < len(resolvedCols); j++ {
				b := resolvedCols[j]
				if docHasDotPrefix(b, a) || docHasDotPrefix(a, b) {
					return nil, nil, fmt.Errorf("%w: conflicting nested INSERT targets %q and %q", ErrSyntax, a, b)
				}
			}
		}
	}
	missingErr := func(name string) error {
		return &SQLStateError{Code: "23502", Message: fmt.Sprintf("treedb/sql: missing required NOT NULL column %q in INSERT into %q", name, stmt.Table)}
	}
	allColsProvided := true
	for di := range dc.Columns {
		if !provided[di] {
			allColsProvided = false
			if !nestedProvided[di] && colMissingRequired[di] {
				return nil, nil, missingErr(dc.Columns[di].Name)
			}
		}
	}

	canDirectEncode := !hasNestedProvided && !hasUnmappedInsertCol && len(extraDomainCols) == 0 && !hasUnknownColType
	var (
		directFields []docDirectField
		prefixBuf    []byte
	)
	if canDirectEncode {
		if slab != nil {
			if cap(slab.directFields) < numCols {
				slab.directFields = make([]docDirectField, 0, numCols)
			} else {
				slab.directFields = slab.directFields[:0]
			}
			directFields = slab.directFields
			prefixBuf = slab.prefixBuf[:0]
		} else {
			directFields = make([]docDirectField, 0, numCols)
			if format != collections.DocumentFormatBSON && numCols > 0 {
				prefixBuf = make([]byte, 0, numCols*16)
			}
		}
		var dcToInsertBuf [16]int
		var dcToInsert []int
		if numCols <= len(dcToInsertBuf) {
			dcToInsert = dcToInsertBuf[:numCols]
		} else {
			dcToInsert = make([]int, numCols)
		}
		for i := range dcToInsert {
			dcToInsert[i] = -1
		}
		for ci, di := range insertToDC {
			if di >= 0 {
				dcToInsert[di] = ci
			}
		}
		isSorted := true
		var prevKey string
		for di := range colDefs {
			name := colDefs[di].Name
			if name == "_id" {
				continue
			}
			if len(directFields) > 0 && name < prevKey {
				isSorted = false
			}
			prevKey = name
			directFields = append(directFields, docDirectField{colIdx: di, stmtColIdx: dcToInsert[di], key: name})
		}
		if !isSorted {
			slices.SortFunc(directFields, func(a, b docDirectField) int {
				return strings.Compare(a.key, b.key)
			})
		}
		for i := 1; i < len(directFields); i++ {
			if directFields[i-1].key == directFields[i].key {
				canDirectEncode = false
				directFields = nil
				break
			}
		}
		if canDirectEncode && format != collections.DocumentFormatBSON {
			for i := range directFields {
				sepStart := len(prefixBuf)
				if i == 0 {
					prefixBuf = append(prefixBuf, '{')
				} else {
					prefixBuf = append(prefixBuf, ',')
				}
				prefixBuf = appendRowSchemaJSONString(prefixBuf, directFields[i].key)
				prefixBuf = append(prefixBuf, ':')
				directFields[i].prefixStart = sepStart
				directFields[i].prefixEnd = len(prefixBuf)
			}
		}
		if slab != nil {
			slab.directFields = directFields
			slab.prefixBuf = prefixBuf
		}
	}

	var stmtCtx context.Context
	getStmtCtx := func() context.Context {
		if stmtCtx == nil {
			stmtCtx = ensureColumnDefaultStatementCtx(ctx)
		}
		return stmtCtx
	}
	evalInsertDefault := func(di int, rc collections.RowColumnDef) (collections.RowValue, error) {
		evalCol := rc
		ut := colEnum[di]
		if ut != nil {
			evalCol = resolveColumnDefaultDomainType(evalCol, ut)
		}
		rv, err := evalColumnDefaultRowValue(getStmtCtx(), evalCol, mgr)
		if err != nil {
			return collections.RowValue{}, wrapDocNotNullErr(err, rc.Name)
		}
		if ut != nil {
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

	nRows := len(stmt.Rows)
	var (
		ids      [][]byte
		docs     [][]byte
		cells    []collections.RowValue
		assigned []bool
		scratch  []byte
		docSlab  []byte
		idSlab   []byte
	)
	if slab != nil {
		if cap(slab.ids) < nRows {
			slab.ids = make([][]byte, nRows)
		} else {
			slab.ids = slab.ids[:nRows]
		}
		if cap(slab.docs) < nRows {
			slab.docs = make([][]byte, nRows)
		} else {
			slab.docs = slab.docs[:nRows]
		}
		slab.usedRows = nRows
		if cap(slab.cells) < numCols {
			slab.cells = make([]collections.RowValue, numCols)
			slab.assigned = make([]bool, numCols)
		} else {
			slab.cells = slab.cells[:numCols]
			slab.assigned = slab.assigned[:numCols]
		}
		ids = slab.ids
		docs = slab.docs
		cells = slab.cells
		assigned = slab.assigned
		if hasPK && (nRows > 1 || pkIsFixedInt) {
			needIDBytes := nRows * 16
			if cap(slab.idSlab) < needIDBytes {
				slab.idSlab = make([]byte, 0, needIDBytes)
			} else {
				slab.idSlab = slab.idSlab[:0]
			}
			idSlab = slab.idSlab
		}
		if cap(slab.docSlab) > 0 {
			docSlab = slab.docSlab[:0]
		}
	} else {
		ids = make([][]byte, nRows)
		docs = make([][]byte, nRows)
		cells = make([]collections.RowValue, numCols)
		assigned = make([]bool, numCols)
	}
	var idSlabPtr *[]byte
	if slab != nil && hasPK && (nRows > 1 || pkIsFixedInt) {
		idSlabPtr = &idSlab
	}
	var nestedAssigned []bool
	var preDecodedJSON []any
	if !canDirectEncode {
		nestedAssigned = make([]bool, numCols)
	} else if nRows > 0 {
		needScratch := len(directFields)*24 + 16
		if slab != nil {
			if cap(slab.scratch) < needScratch {
				slab.scratch = make([]byte, 0, needScratch)
			} else {
				slab.scratch = slab.scratch[:0]
			}
			scratch = slab.scratch
		} else {
			scratch = make([]byte, 0, needScratch)
		}
		if hasJSONCol {
			preDecodedJSON = make([]any, numCols)
		}
	}
	var statementTimestamp string
	var batchedSerialNext []int64
	var hasBatchedSerial []bool
	if len(stmt.Rows) > 1 {
		for di, rc := range colDefs {
			if !rc.AutoIncrement || nestedProvided[di] {
				continue
			}
			hasExplicit := false
			if provided[di] {
				colCI := -1
				for ci, mappedDI := range insertToDC {
					if mappedDI == di {
						colCI = ci
						break
					}
				}
				if colCI >= 0 {
					for _, row := range stmt.Rows {
						if colCI < len(row) && !isDefaultKeywordExpr(row[colCI]) {
							hasExplicit = true
							break
						}
					}
				}
			}
			if hasExplicit {
				continue
			}
			startVal, err := nextSerialValues(ctx, mgr, col, stmt.Table, rc.Name, len(stmt.Rows))
			if err != nil {
				return nil, nil, err
			}
			if batchedSerialNext == nil {
				batchedSerialNext = make([]int64, numCols)
				hasBatchedSerial = make([]bool, numCols)
			}
			batchedSerialNext[di] = startVal
			hasBatchedSerial[di] = true
		}
	}

	var colIntWidthBuf [16]uint8
	var colIntWidth []uint8
	if numCols <= len(colIntWidthBuf) {
		colIntWidth = colIntWidthBuf[:numCols]
	} else {
		colIntWidth = make([]uint8, numCols)
	}
	for di := range colDefs {
		if colDefs[di].Type == collections.RowColInt64 {
			colIntWidth[di] = docIntWidthCheckKind(colDefs[di])
		}
	}

	canFlatJSONFast := canDirectEncode &&
		format != collections.DocumentFormatBSON &&
		idColIdx < 0 &&
		len(enumCols) == 0 &&
		!hasJSONCol &&
		!hasFloat32Vec &&
		!hasBytesCol &&
		!hasAutoInc &&
		!hasDefaultExpr &&
		!hasUUIDCol &&
		!hasTimestampCol &&
		!hasIDColInDC &&
		allColsProvided &&
		nStmtCols == numCols &&
		len(directFields) == numCols

	var (
		fastIntBuf   [16]int64
		fastBytesBuf [16][]byte
		fastNullBuf  [16]bool
		fastInt      []int64
		fastBytes    [][]byte
		fastNull     []bool
	)
	if canFlatJSONFast && nRows > 0 {
		if numCols <= len(fastIntBuf) {
			fastInt = fastIntBuf[:numCols]
			fastBytes = fastBytesBuf[:numCols]
			fastNull = fastNullBuf[:numCols]
		} else {
			fastInt = make([]int64, numCols)
			fastBytes = make([][]byte, numCols)
			fastNull = make([]bool, numCols)
		}
	}
	useDocSlabForSingle := slab != nil

	for ri, row := range stmt.Rows {
		if len(row) > len(stmt.Columns) {
			return nil, nil, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, len(row), len(stmt.Columns))
		}
		if canFlatJSONFast && len(row) == nStmtCols {
			fastOK := true
			for ci := 0; ci < nStmtCols; ci++ {
				expr := row[ci]
				var v query.Value
				switch e := expr.(type) {
				case *LiteralExpr:
					if e == nil {
						fastOK = false
						break
					}
					v = e.Val
				case *ParamExpr:
					if e == nil || e.Index < 0 || e.Index >= len(params) || params[e.Index].IsVec {
						fastOK = false
						break
					}
					v = params[e.Index].Val
				case *UnaryExpr:
					if e == nil || e.Op != query.OpNeg {
						fastOK = false
						break
					}
					lit, ok := e.Child.(*LiteralExpr)
					if !ok || lit == nil || lit.Val.Kind != query.KindInt64 || lit.Val.I64 == math.MinInt64 {
						fastOK = false
						break
					}
					v = query.Int64Value(-lit.Val.I64)
				default:
					fastOK = false
				}
				if !fastOK {
					break
				}
				di := insertToDC[ci]
				colDef := &colDefs[di]
				if v.IsNullOrMissing() {
					if !colDef.Nullable {
						return nil, nil, errDocNotNullViolation(colDef.Name)
					}
					fastNull[di] = true
					continue
				}
				fastNull[di] = false
				switch colDef.Type {
				case collections.RowColInt64:
					var i64 int64
					if v.Kind == query.KindInt64 {
						i64 = v.I64
					} else if v.Kind == query.KindUint64 {
						if v.U64 > math.MaxInt64 {
							fastOK = false
							break
						}
						i64 = int64(v.U64)
					} else {
						fastOK = false
						break
					}
					if w := colIntWidth[di]; w != 0 {
						if w == 2 && (i64 < math.MinInt16 || i64 > math.MaxInt16) {
							return nil, nil, schemaErr("22003", "smallint out of range for column %q", colDef.Name)
						}
						if w == 4 && (i64 < math.MinInt32 || i64 > math.MaxInt32) {
							return nil, nil, schemaErr("22003", "integer out of range for column %q", colDef.Name)
						}
					}
					fastInt[di] = i64
				case collections.RowColUint64:
					if v.Kind == query.KindUint64 {
						fastInt[di] = int64(v.U64)
					} else if v.Kind == query.KindInt64 && v.I64 >= 0 {
						fastInt[di] = v.I64
					} else {
						fastOK = false
					}
				case collections.RowColString:
					if v.Kind != query.KindString {
						fastOK = false
						break
					}
					fastBytes[di] = v.Bytes
				case collections.RowColBool:
					if v.Kind != query.KindBool {
						fastOK = false
						break
					}
					if v.Bool {
						fastInt[di] = 1
					} else {
						fastInt[di] = 0
					}
				case collections.RowColFloat64:
					var f float64
					switch v.Kind {
					case query.KindFloat64:
						f = v.F64
					case query.KindInt64:
						f = float64(v.I64)
					case query.KindUint64:
						f = float64(v.U64)
					default:
						fastOK = false
					}
					if fastOK {
						fastInt[di] = int64(math.Float64bits(f))
					}
				default:
					fastOK = false
				}
				if !fastOK {
					break
				}
			}
			if fastOK {
				scratch = scratch[:0]
				for i := range directFields {
					f := &directFields[i]
					di := f.colIdx
					scratch = append(scratch, prefixBuf[f.prefixStart:f.prefixEnd]...)
					if fastNull[di] {
						scratch = append(scratch, "null"...)
						continue
					}
					switch colDefs[di].Type {
					case collections.RowColInt64:
						scratch = strconv.AppendInt(scratch, fastInt[di], 10)
					case collections.RowColUint64:
						scratch = strconv.AppendUint(scratch, uint64(fastInt[di]), 10)
					case collections.RowColString:
						scratch = appendRowSchemaJSONStringBytes(scratch, fastBytes[di])
					case collections.RowColBool:
						if fastInt[di] != 0 {
							scratch = append(scratch, "true"...)
						} else {
							scratch = append(scratch, "false"...)
						}
					case collections.RowColFloat64:
						scratch, err = appendRowSchemaJSONFloat64(scratch, math.Float64frombits(uint64(fastInt[di])), colDefs[di].Name)
						if err != nil {
							return nil, nil, err
						}
					}
				}
				scratch = append(scratch, '}')
				if hasPK {
					if fastNull[pkIdx] {
						return nil, nil, errDocNotNullViolation(pkDef.Name)
					}
					switch colDefs[pkIdx].Type {
					case collections.RowColInt64:
						u := uint64(fastInt[pkIdx]) ^ (uint64(1) << 63)
						if idSlabPtr != nil {
							var rowID []byte
							*idSlabPtr, rowID = appendOrderedUint64HexID(*idSlabPtr, u)
							ids[ri] = rowID
						} else {
							_, ids[ri] = appendOrderedUint64HexID(nil, u)
						}
					case collections.RowColUint64:
						u := uint64(fastInt[pkIdx])
						if idSlabPtr != nil {
							var rowID []byte
							*idSlabPtr, rowID = appendOrderedUint64HexID(*idSlabPtr, u)
							ids[ri] = rowID
						} else {
							_, ids[ri] = appendOrderedUint64HexID(nil, u)
						}
					case collections.RowColString:
						b := fastBytes[pkIdx]
						if len(b) == 0 {
							return nil, nil, fmt.Errorf("collections: PRIMARY KEY column %q cannot be empty", pkDef.Name)
						}
						if idSlabPtr != nil {
							start := len(*idSlabPtr)
							*idSlabPtr = append(*idSlabPtr, b...)
							ids[ri] = (*idSlabPtr)[start:len(*idSlabPtr):len(*idSlabPtr)]
						} else {
							pkID := make([]byte, len(b))
							copy(pkID, b)
							ids[ri] = pkID
						}
					default:
						pkCell := collections.RowValue{IsNull: false, Int64: fastInt[pkIdx], Uint64: uint64(fastInt[pkIdx]), Float64: math.Float64frombits(uint64(fastInt[pkIdx])), Bool: fastInt[pkIdx] != 0}
						rowID, rErr := resolveDocInsertRowIDIntoPtr(idSlabPtr, true, pkIsID, &pkDef, &colDefs[pkIdx], &pkCell, idColIdx, len(row), nil)
						if rErr != nil {
							return nil, nil, rErr
						}
						ids[ri] = rowID
					}
				} else {
					ids[ri] = nextAutoRowID()
				}
				if (nRows > 1 || useDocSlabForSingle) && len(scratch) <= 4096 {
					const maxDocSlabChunk = 1 << 20
					perRow := len(scratch) + 8
					if perRow < 32 {
						perRow = 32
					}
					if docSlab == nil || cap(docSlab)-len(docSlab) < len(scratch) {
						rem := nRows - ri
						var chunkCap int
						if rem > maxDocSlabChunk/perRow {
							chunkCap = maxDocSlabChunk
						} else {
							chunkCap = rem * perRow
						}
						if chunkCap < len(scratch) {
							chunkCap = len(scratch)
						}
						docSlab = make([]byte, 0, chunkCap)
					}
					start := len(docSlab)
					docSlab = append(docSlab, scratch...)
					docs[ri] = docSlab[start:len(docSlab):len(docSlab)]
					continue
				}
				out := make([]byte, len(scratch))
				copy(out, scratch)
				docs[ri] = out
				continue
			}
		}
		for ci := len(row); ci < len(stmt.Columns); ci++ {
			if di := insertToDC[ci]; di >= 0 && colMissingRequired[di] {
				return nil, nil, missingErr(dc.Columns[di].Name)
			}
		}
		clear(assigned)
		if !canDirectEncode {
			clear(nestedAssigned)
		} else if preDecodedJSON != nil {
			clear(preDecodedJSON)
		}
		for di := range cells {
			cells[di] = collections.RowNull()
		}

		var docMap map[string]any
		if !canDirectEncode {
			docMap = make(map[string]any, len(stmt.Columns)+numCols)
		}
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
			ut := colEnum[di]
			if isDefaultKeywordExpr(expr) {
				if rc.AutoIncrement || (rc.DefaultExpr == "" && ut != nil && ut.Kind == UserTypeDomain) {
					continue
				}
				if rc.DefaultExpr != "" {
					rv, err := evalInsertDefault(di, rc)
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
			fastIntLit := false
			if rc.Type == collections.RowColInt64 && rc.ArrayElementType == "" {
				if lit, isLit := expr.(*LiteralExpr); isLit && lit != nil && lit.Val.Kind == query.KindInt64 {
					rv = collections.RowInt64(lit.Val.I64)
					fastIntLit = true
				}
			}
			if !fastIntLit {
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
					if rv, err = evalExprToRowValueContext(evalCtx, expr, params, rc, mgr); err != nil {
						if rc.Type == collections.RowColInt64 {
							err = wrapDocIntRangeErr(err)
						}
						return nil, nil, wrapDocNotNullErr(err, rc.Name)
					}
					if rc.Type == collections.RowColJSON && rc.ArrayElementType == "" && !rc.Nullable && !rv.IsNull && bytes.Equal(bytes.TrimSpace(rv.Bytes), []byte("null")) {
						return nil, nil, errDocNotNullViolation(rc.Name)
					}
				}
			}
			if ut != nil {
				if ut.Kind == UserTypeDomain {
					rv, err = coerceRowValueForDomainContext(ctx, ut, rc, rv)
				} else {
					err = validateRowValueForEnumContext(ctx, ut, rv)
				}
				if err != nil {
					return nil, nil, err
				}
			}
			if w := colIntWidth[di]; w != 0 && !rv.IsNull {
				if w == 2 && (rv.Int64 < math.MinInt16 || rv.Int64 > math.MaxInt16) {
					return nil, nil, schemaErr("22003", "smallint out of range for column %q", rc.Name)
				}
				if w == 4 && (rv.Int64 < math.MinInt32 || rv.Int64 > math.MaxInt32) {
					return nil, nil, schemaErr("22003", "integer out of range for column %q", rc.Name)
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
			ut := colEnum[di]
			if !canDirectEncode {
				if nestedAssigned[di] {
					if ut != nil && ut.Kind == UserTypeDomain {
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
				if nestedProvided[di] && colMissingRequired[di] {
					return nil, nil, missingErr(rc.Name)
				}
			}
			if rc.AutoIncrement && !assigned[di] {
				var nextVal int64
				if hasBatchedSerial != nil && hasBatchedSerial[di] {
					nextVal = batchedSerialNext[di]
					batchedSerialNext[di]++
				} else {
					var err error
					nextVal, err = nextSerialValue(ctx, mgr, col, stmt.Table, rc.Name)
					if err != nil {
						return nil, nil, err
					}
				}
				if rc.Type == collections.RowColUint64 {
					cells[di] = collections.RowUint64(uint64(nextVal))
				} else {
					cells[di] = collections.RowInt64(nextVal)
				}
				assigned[di] = true
			} else if !assigned[di] {
				if rc.DefaultExpr != "" {
					rv, err := evalInsertDefault(di, rc)
					if err != nil {
						return nil, nil, err
					}
					cells[di], assigned[di] = rv, true
				} else if ut != nil && ut.Kind == UserTypeDomain {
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
			if w := colIntWidth[di]; w != 0 && assigned[di] && !cells[di].IsNull {
				if w == 2 && (cells[di].Int64 < math.MinInt16 || cells[di].Int64 > math.MaxInt16) {
					return nil, nil, schemaErr("22003", "smallint out of range for column %q", rc.Name)
				}
				if w == 4 && (cells[di].Int64 < math.MinInt32 || cells[di].Int64 > math.MaxInt32) {
					return nil, nil, schemaErr("22003", "integer out of range for column %q", rc.Name)
				}
			}
			if rc.Name != "_id" && (assigned[di] || provided[di]) {
				if canDirectEncode {
					if format == collections.DocumentFormatBSON {
						if err := validateDocBSONFieldName(rc.Name); err != nil {
							return nil, nil, err
						}
					}
					if !cells[di].IsNull {
						switch rc.Type {
						case collections.RowColJSON:
							parsed, jErr := decodeDocJSONCellValue(rc, cells[di])
							if jErr != nil {
								return nil, nil, jErr
							}
							if format == collections.DocumentFormatBSON {
								if parsed, jErr = convertJSONNumbersForBSON(parsed); jErr != nil {
									return nil, nil, jErr
								}
								if jErr = validateDocBSONValueKeys(parsed); jErr != nil {
									return nil, nil, jErr
								}
							}
							preDecodedJSON[di] = parsed
						case collections.RowColFloat32Vector:
							if len(cells[di].Float32Vector) == 0 {
								return nil, nil, fmt.Errorf("treedb/sql: column %q float32_vector cannot be empty", rc.Name)
							}
						}
					}
				} else {
					gv, err := rowValueToDocGoValue(rc, cells[di], format)
					if err != nil {
						return nil, nil, err
					}
					docMap[rc.Name] = gv
				}
			}
		}

		for _, ed := range extraDomainCols {
			if _, ok := docMap[ed.name]; ok {
				continue
			}
			v, err := evalDomainDefaultQueryValueAndValidateContext(ctx, ed.ut, mgr)
			if err != nil {
				return nil, nil, err
			}
			if !v.IsNullOrMissing() {
				setNestedMap(docMap, ed.name, queryValueToGo(v))
			}
		}

		var pkCell collections.RowValue
		var pkColDef collections.RowColumnDef
		if hasPK {
			pkCell = cells[pkIdx]
			pkColDef = colDefs[pkIdx]
		}

		if canDirectEncode {
			scratch = scratch[:0]
			if format == collections.DocumentFormatBSON {
				var docIdx int32
				docIdx, scratch = bsoncore.AppendDocumentStart(scratch)
				for _, f := range directFields {
					di := f.colIdx
					if !assigned[di] && !provided[di] {
						continue
					}
					if colDefs[di].Type == collections.RowColJSON && !cells[di].IsNull {
						scratch, err = appendDocBSONAnyElement(scratch, f.key, preDecodedJSON[di])
					} else {
						scratch, err = appendDocCellBSON(scratch, f.key, colDefs[di], cells[di])
					}
					if err != nil {
						return nil, nil, err
					}
				}
				rowID, err := resolveDocInsertRowIDIntoPtr(idSlabPtr, hasPK, pkIsID, &pkDef, &pkColDef, &pkCell, idColIdx, len(row), explicitID)
				if err != nil {
					return nil, nil, err
				}
				ids[ri] = rowID
				if len(rowID) > 0 {
					scratch = bsoncore.AppendStringElement(scratch, "_id", string(rowID))
				}
				scratch, err = bsoncore.AppendDocumentEnd(scratch, docIdx)
				if err != nil {
					return nil, nil, err
				}
			} else {
				scratch = append(scratch, '{')
				emitted := false
				for _, f := range directFields {
					di := f.colIdx
					if !assigned[di] && !provided[di] {
						continue
					}
					if emitted {
						scratch = append(scratch, ',')
					}
					scratch = append(scratch, prefixBuf[f.prefixStart+1:f.prefixEnd]...)
					if colDefs[di].Type == collections.RowColJSON && !cells[di].IsNull {
						encoded, mErr := json.Marshal(preDecodedJSON[di])
						if mErr != nil {
							return nil, nil, mErr
						}
						scratch = append(scratch, encoded...)
					} else {
						scratch, err = appendDocCellJSONPtr(scratch, &colDefs[di], &cells[di])
						if err != nil {
							return nil, nil, err
						}
					}
					emitted = true
				}
				scratch = append(scratch, '}')
				rowID, err := resolveDocInsertRowIDIntoPtr(idSlabPtr, hasPK, pkIsID, &pkDef, &pkColDef, &pkCell, idColIdx, len(row), explicitID)
				if err != nil {
					return nil, nil, err
				}
				ids[ri] = rowID
			}
			if (len(stmt.Rows) > 1 || useDocSlabForSingle) && len(scratch) <= 4096 {
				const maxDocSlabChunk = 1 << 20
				perRow := len(scratch) + 8
				if perRow < 32 {
					perRow = 32
				}
				if docSlab == nil || cap(docSlab)-len(docSlab) < len(scratch) {
					rem := len(stmt.Rows) - ri
					var chunkCap int
					if rem > maxDocSlabChunk/perRow {
						chunkCap = maxDocSlabChunk
					} else {
						chunkCap = rem * perRow
					}
					if chunkCap < len(scratch) {
						chunkCap = len(scratch)
					}
					docSlab = make([]byte, 0, chunkCap)
				}
				start := len(docSlab)
				docSlab = append(docSlab, scratch...)
				docs[ri] = docSlab[start:len(docSlab):len(docSlab)]
				continue
			}
			out := make([]byte, len(scratch))
			copy(out, scratch)
			docs[ri] = out
			continue
		}

		rowID, err := resolveDocInsertRowIDIntoPtr(idSlabPtr, hasPK, pkIsID, &pkDef, &pkColDef, &pkCell, idColIdx, len(row), explicitID)
		if err != nil {
			return nil, nil, err
		}
		ids[ri] = rowID
		if format == collections.DocumentFormatBSON && len(rowID) > 0 {
			docMap["_id"] = string(rowID)
		}
		encoded, err := encodeMapForFormat(docMap, format)
		if err != nil {
			return nil, nil, err
		}
		docs[ri] = encoded
	}
	if slab != nil {
		if docSlab != nil {
			slab.docSlab = docSlab
		}
		if idSlab != nil {
			slab.idSlab = idSlab
		}
		if scratch != nil {
			slab.scratch = scratch
		}
	}
	return ids, docs, nil
}
