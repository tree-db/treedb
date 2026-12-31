package sql

import (
	"fmt"
	"math"
	"strings"

	"treedb.dev/collections"
	"treedb.dev/query"
)

const pkLowerHexDigits = "0123456789abcdef"

// encodeOrderedUint64Hex formats u as a fixed-width 16-byte lowercase ASCII
// hex string. Fixed-width big-endian hex preserves uint64 numeric order under
// lexicographic bytes.Compare while remaining valid UTF-8 text.
func encodeOrderedUint64Hex(u uint64) []byte {
	var buf [16]byte
	return encodeOrderedUint64HexInto(&buf, u)
}

func encodeInt64PKIDInto(buf *[16]byte, v int64) []byte {
	return encodeOrderedUint64HexInto(buf, uint64(v)^(uint64(1)<<63))
}

func encodeInt64PKID(v int64) []byte {
	var buf [16]byte
	return encodeInt64PKIDInto(&buf, v)
}

func encodeUint64PKIDInto(buf *[16]byte, v uint64) []byte {
	return encodeOrderedUint64HexInto(buf, v)
}

func encodeUint64PKID(v uint64) []byte {
	var buf [16]byte
	return encodeUint64PKIDInto(&buf, v)
}

func encodeFloat64PKIDInto(buf *[16]byte, f float64) []byte {
	if f == 0 {
		f = 0 // canonicalize -0.0 to +0.0 so SQL-equal zeroes map to one ID
	}
	bits := math.Float64bits(f)
	if bits&(uint64(1)<<63) != 0 {
		bits = ^bits
	} else {
		bits ^= uint64(1) << 63
	}
	return encodeOrderedUint64HexInto(buf, bits)
}

func encodeFloat64PKID(f float64) []byte {
	var buf [16]byte
	return encodeFloat64PKIDInto(&buf, f)
}

// EncodeRowPrimaryKeyID encodes a non-null RowSchema primary key (or declared
// _id) value into canonical, UTF-8-safe, byte-order-preserving _id bytes.
func EncodeRowPrimaryKeyID(col collections.RowColumnDef, v collections.RowValue) ([]byte, error) {
	return collections.EncodeRowPrimaryKeyID(col, v)
}

func rowSchemaPrimaryKeyColumn(schema *collections.RowSchema) (collections.RowColumnDef, bool) {
	if schema == nil || !schema.OrderedPrimaryKeyIDs {
		return collections.RowColumnDef{}, false
	}
	for _, col := range schema.Columns {
		if col.PrimaryKey && col.Name != "" && col.Name != "_id" {
			return col, true
		}
	}
	return collections.RowColumnDef{}, false
}

func docConstraintsPrimaryKeyColumn(dc *collections.DocumentConstraints) (collections.RowColumnDef, bool) {
	if dc == nil || !dc.OrderedPrimaryKeyIDs {
		return collections.RowColumnDef{}, false
	}
	for _, col := range dc.Columns {
		if col.PrimaryKey && col.Name != "" && col.Name != "_id" {
			return col.ToRowColumnDef(), true
		}
	}
	return collections.RowColumnDef{}, false
}

func orderedPrimaryKeyColumn(meta collections.CollectionMeta) (collections.RowColumnDef, bool) {
	if meta.Options.RowSchema != nil {
		return rowSchemaPrimaryKeyColumn(meta.Options.RowSchema)
	}
	return docConstraintsPrimaryKeyColumn(meta.Options.DocumentConstraints)
}

// encodePKQueryValueForSeek converts a literal/bound query.Value into the exact
// canonical _id byte representation for pkCol when the value has an exact
// order-preserving representation in pkCol's domain. When it returns ok=false
// (e.g., NULL, NaN, Inf, non-integer float for an INT64 PK, negative int for
// UINT64 PK, or cross-type mismatch), callers must leave the predicate
// unrewritten so standard SQL evaluation handles it identically.
func encodePKQueryValueForSeek(col collections.RowColumnDef, v query.Value) ([]byte, bool) {
	if v.IsNullOrMissing() {
		return nil, false
	}
	switch col.Type {
	case collections.RowColInt64:
		switch v.Kind {
		case query.KindInt64:
			return encodeInt64PKID(v.I64), true
		case query.KindUint64:
			if v.U64 <= math.MaxInt64 {
				return encodeInt64PKID(int64(v.U64)), true
			}
		}
		return nil, false
	case collections.RowColUint64:
		switch v.Kind {
		case query.KindUint64:
			return encodeUint64PKID(v.U64), true
		case query.KindInt64:
			if v.I64 >= 0 {
				return encodeUint64PKID(uint64(v.I64)), true
			}
		}
		return nil, false
	case collections.RowColFloat64:
		switch v.Kind {
		case query.KindFloat64:
			if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) {
				return nil, false
			}
			return encodeFloat64PKID(v.F64), true
		case query.KindInt64:
			f := float64(v.I64)
			if int64(f) == v.I64 {
				return encodeFloat64PKID(f), true
			}
		case query.KindUint64:
			f := float64(v.U64)
			if uint64(f) == v.U64 {
				return encodeFloat64PKID(f), true
			}
		}
		return nil, false
	case collections.RowColString:
		if v.Kind == query.KindString {
			if isUUIDDeclaredType(col.DeclaredType) {
				norm, ok := query.NormalizeUUID(v.AsString())
				if !ok {
					return nil, false
				}
				return []byte(norm), true
			}
			return append([]byte(nil), v.Bytes...), true
		}
		return nil, false
	case collections.RowColBytes:
		if v.Kind == query.KindBytes {
			return append([]byte(nil), v.Bytes...), true
		}
		return nil, false
	case collections.RowColBool:
		if v.Kind == query.KindBool {
			if v.Bool {
				return []byte("true"), true
			}
			return []byte("false"), true
		}
		return nil, false
	default:
		return nil, false
	}
}

func resolveQueryLitOrParam(e *query.Expr, params []query.Value) (query.Value, bool) {
	if e == nil {
		return query.Value{}, false
	}
	switch e.Kind {
	case query.ExprLiteral:
		return e.Lit, true
	case query.ExprParamRef:
		if e.ParamIndex >= 0 && e.ParamIndex < len(params) {
			return params[e.ParamIndex], true
		}
	}
	return query.Value{}, false
}

func isPKRangeOp(op query.BinaryOp) bool {
	switch op {
	case query.OpEq, query.OpLt, query.OpLte, query.OpGt, query.OpGte:
		return true
	default:
		return false
	}
}

func flipQueryCmpOp(op query.BinaryOp) query.BinaryOp {
	switch op {
	case query.OpLt:
		return query.OpGt
	case query.OpLte:
		return query.OpGte
	case query.OpGt:
		return query.OpLt
	case query.OpGte:
		return query.OpLte
	default:
		return op
	}
}

func encodePKQueryValueForPushdownInto(col collections.RowColumnDef, v query.Value, buf *[16]byte) ([]byte, bool) {
	if v.IsNullOrMissing() {
		return nil, false
	}
	switch col.Type {
	case collections.RowColInt64:
		switch v.Kind {
		case query.KindInt64:
			return encodeInt64PKIDInto(buf, v.I64), true
		case query.KindUint64:
			if v.U64 <= math.MaxInt64 {
				return encodeInt64PKIDInto(buf, int64(v.U64)), true
			}
		}
		return nil, false
	case collections.RowColUint64:
		switch v.Kind {
		case query.KindUint64:
			return encodeUint64PKIDInto(buf, v.U64), true
		case query.KindInt64:
			if v.I64 >= 0 {
				return encodeUint64PKIDInto(buf, uint64(v.I64)), true
			}
		}
		return nil, false
	case collections.RowColFloat64:
		switch v.Kind {
		case query.KindFloat64:
			if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) {
				return nil, false
			}
			return encodeFloat64PKIDInto(buf, v.F64), true
		case query.KindInt64:
			f := float64(v.I64)
			if int64(f) == v.I64 {
				return encodeFloat64PKIDInto(buf, f), true
			}
		case query.KindUint64:
			f := float64(v.U64)
			if uint64(f) == v.U64 {
				return encodeFloat64PKIDInto(buf, f), true
			}
		}
		return nil, false
	case collections.RowColString:
		if v.Kind == query.KindString {
			if isUUIDDeclaredType(col.DeclaredType) {
				norm, ok := query.NormalizeUUID(v.AsString())
				if !ok {
					return nil, false
				}
				return []byte(norm), true
			}
			return v.Bytes, true
		}
		return nil, false
	case collections.RowColBytes:
		if v.Kind == query.KindBytes {
			return v.Bytes, true
		}
		return nil, false
	case collections.RowColBool:
		if v.Kind == query.KindBool {
			if v.Bool {
				return pkBoolTrueBytes, true
			}
			return pkBoolFalseBytes, true
		}
		return nil, false
	default:
		return nil, false
	}
}

// extractPointIDPredicateForSchemaInto extracts a single-key equality predicate
// (WHERE _id = <lit|param> or WHERE <pk_col> = <lit|param>) into caller-owned
// pkBuf when possible to avoid heap-allocating fixed-width ordered hex IDs.
// The returned slice may alias pkBuf or params[i].Val.Bytes; callers that retain
// the slice past pkBuf's lifetime must copy it.
func extractPointIDPredicateForSchemaInto(
	where Expr,
	params []ParamValue,
	schema *collections.RowSchema,
	tableName string,
	tableAlias string,
	pkBuf *[16]byte,
) ([]byte, bool, error) {
	pkCol, hasPK := rowSchemaPrimaryKeyColumn(schema)
	hasUUIDID := false
	if schema != nil {
		if idCol, ok := rowSchemaColumnByName(schema, "_id"); ok && isUUIDDeclaredType(idCol.DeclaredType) {
			hasUUIDID = true
		}
	}
	return extractPointIDPredicateForPKInto(where, params, pkCol, hasPK, hasUUIDID, tableName, tableAlias, pkBuf)
}

func extractPointIDPredicateForMetaInto(
	where Expr,
	params []ParamValue,
	meta collections.CollectionMeta,
	tableName string,
	tableAlias string,
	pkBuf *[16]byte,
) ([]byte, bool, error) {
	pkCol, hasPK := orderedPrimaryKeyColumn(meta)
	hasUUIDID := false
	if schema := meta.Options.RowSchema; schema != nil {
		if idCol, ok := rowSchemaColumnByName(schema, "_id"); ok && isUUIDDeclaredType(idCol.DeclaredType) {
			hasUUIDID = true
		}
	}
	return extractPointIDPredicateForPKInto(where, params, pkCol, hasPK, hasUUIDID, tableName, tableAlias, pkBuf)
}

func extractPointIDPredicateForPKInto(
	where Expr,
	params []ParamValue,
	pkCol collections.RowColumnDef,
	hasPK bool,
	hasUUIDID bool,
	tableName string,
	tableAlias string,
	pkBuf *[16]byte,
) ([]byte, bool, error) {
	bin, ok := where.(*BinaryExpr)
	if !ok || bin.Op != query.OpEq {
		return nil, false, nil
	}
	var (
		valExpr Expr
		isPK    bool
	)
	if id, ok := bin.Left.(*IdentExpr); ok {
		if identMatchesColumn(id, "_id", tableName, tableAlias) {
			valExpr = bin.Right
		} else if hasPK && identMatchesColumn(id, pkCol.Name, tableName, tableAlias) {
			valExpr = bin.Right
			isPK = true
		} else {
			return nil, false, nil
		}
	} else if id, ok := bin.Right.(*IdentExpr); ok {
		if identMatchesColumn(id, "_id", tableName, tableAlias) {
			valExpr = bin.Left
		} else if hasPK && identMatchesColumn(id, pkCol.Name, tableName, tableAlias) {
			valExpr = bin.Left
			isPK = true
		} else {
			return nil, false, nil
		}
	} else {
		return nil, false, nil
	}
	switch ve := valExpr.(type) {
	case *LiteralExpr:
	case *ParamExpr:
		if ve.Index >= 0 && ve.Index < len(params) && params[ve.Index].IsVec {
			return nil, false, nil
		}
	default:
		return nil, false, nil
	}
	v, err := evalDMLExpr(valExpr, params)
	if err != nil {
		return nil, false, err
	}
	if isPK {
		encoded, ok := encodePKQueryValueForPushdownInto(pkCol, v, pkBuf)
		if !ok {
			return nil, false, nil
		}
		return encoded, true, nil
	}
	if v.Kind != query.KindString {
		return nil, false, nil
	}
	if hasUUIDID {
		norm, ok := query.NormalizeUUID(v.AsString())
		if !ok {
			return nil, false, &SQLStateError{
				Code:    sqlStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type uuid: %q", v.AsString()),
			}
		}
		return []byte(norm), true, nil
	}
	return v.Bytes, true, nil
}

func matchPKConjunct(e *query.Expr, pkCol collections.RowColumnDef, params []query.Value) (query.BinaryOp, []byte, bool) {
	var buf [16]byte
	op, enc, ok := matchPKConjunctInto(e, pkCol, params, &buf)
	if !ok {
		return 0, nil, false
	}
	if len(enc) > 0 && &enc[0] == &buf[0] {
		cp := make([]byte, len(enc))
		copy(cp, enc)
		enc = cp
	}
	return op, enc, true
}

func matchPKConjunctInto(e *query.Expr, pkCol collections.RowColumnDef, params []query.Value, buf *[16]byte) (query.BinaryOp, []byte, bool) {
	if e == nil {
		return 0, nil, false
	}
	if e.Kind == query.ExprBinary && isPKRangeOp(e.BinOp) {
		if e.Left != nil && e.Left.Kind == query.ExprFieldRef && e.Left.Path == pkCol.Name {
			if v, ok := resolveQueryLitOrParam(e.Right, params); ok {
				if enc, ok := encodePKQueryValueForPushdownInto(pkCol, v, buf); ok {
					return e.BinOp, enc, true
				}
			}
		} else if e.Right != nil && e.Right.Kind == query.ExprFieldRef && e.Right.Path == pkCol.Name {
			if v, ok := resolveQueryLitOrParam(e.Left, params); ok {
				if enc, ok := encodePKQueryValueForPushdownInto(pkCol, v, buf); ok {
					return flipQueryCmpOp(e.BinOp), enc, true
				}
			}
		}
		return 0, nil, false
	}
	// Single-element IN (v) on the PK column is equivalent to pk = v.
	if e.Kind == query.ExprInList && !e.Negated && e.Child != nil && e.Child.Kind == query.ExprFieldRef && e.Child.Path == pkCol.Name && len(e.List) == 1 {
		if enc, ok := encodePKQueryValueForPushdownInto(pkCol, e.List[0], buf); ok {
			return query.OpEq, enc, true
		}
	}
	return 0, nil, false
}

// collectLeadingIndexFields returns the set of leading field names for all
// non-PK secondary indexes on the collection.
func collectLeadingIndexFields(meta collections.CollectionMeta, pkName string) map[string]struct{} {
	if len(meta.Indexes) == 0 {
		return nil
	}
	var out map[string]struct{}
	for _, idx := range meta.Indexes {
		var lead string
		if len(idx.Components) > 0 {
			lead = idx.Components[0].Field
		} else {
			lead = idx.Field
		}
		if lead == "" || lead == pkName || lead == "_id" {
			continue
		}
		if out == nil {
			out = make(map[string]struct{}, len(meta.Indexes))
		}
		out[lead] = struct{}{}
	}
	return out
}

func exprHasIndexedNonPKConjunct(e *query.Expr, leadingFields map[string]struct{}, params []query.Value) bool {
	if e == nil || len(leadingFields) == 0 {
		return false
	}
	if e.Kind == query.ExprBinary && e.BinOp == query.OpAnd {
		return exprHasIndexedNonPKConjunct(e.Left, leadingFields, params) ||
			exprHasIndexedNonPKConjunct(e.Right, leadingFields, params)
	}
	if e.Kind == query.ExprBinary && isPKRangeOp(e.BinOp) {
		if e.Left != nil && e.Left.Kind == query.ExprFieldRef {
			if _, ok := leadingFields[e.Left.Path]; ok {
				if _, litOK := resolveQueryLitOrParam(e.Right, params); litOK {
					return true
				}
			}
		}
		if e.Right != nil && e.Right.Kind == query.ExprFieldRef {
			if _, ok := leadingFields[e.Right.Path]; ok {
				if _, litOK := resolveQueryLitOrParam(e.Left, params); litOK {
					return true
				}
			}
		}
	}
	if e.Kind == query.ExprInList && !e.Negated && e.Child != nil && e.Child.Kind == query.ExprFieldRef && len(e.List) > 0 {
		if _, ok := leadingFields[e.Child.Path]; ok {
			return true
		}
	}
	return false
}

// rewritePlanPrimaryKeyPredicates pushes top-level WHERE predicates on a
// declared RowSchema PRIMARY KEY column directly onto _id so TreeDB/query
// selects RoutePrimaryKeyRange (clustered B+Tree seek/range scan) instead of
// falling back to a full-table scan.
//
// Policy:
//   - Point equality (pk = $1 or 1-element pk IN ($1)): always pushed, since a
//     primary-key point lookup reads at most 1 primary document.
//   - Range predicates (pk >= $1 AND pk < $2, pk BETWEEN $1 AND $2, etc.):
//     pushed when no other top-level conjunct constrains the leading field of
//     a secondary index (preserving compound/covering secondary index routes
//     such as WHERE bucket = $1 AND id >= $2 AND id < $3).
//   - ORDER BY pk [ASC|DESC]: when pushdown activates on a non-grouped query
//     with a single ORDER BY key matching pk, rewrites the ORDER BY key to _id
//     so RoutePrimaryKeyRange satisfies ordering directly with zero sort.
const maxPKInPushdownLen = 65536

func isPKInConjunctEligible(e *query.Expr, pkCol collections.RowColumnDef, buf *[16]byte) bool {
	if e == nil || e.Kind != query.ExprInList || e.Negated || e.MatchArrayElem {
		return false
	}
	if e.Child == nil || e.Child.Kind != query.ExprFieldRef || e.Child.Path != pkCol.Name {
		return false
	}
	if len(e.List) <= 1 || len(e.List) > maxPKInPushdownLen {
		return false
	}
	for _, v := range e.List {
		if _, ok := encodePKQueryValueForPushdownInto(pkCol, v, buf); !ok {
			return false
		}
	}
	return true
}

func rewritePKInConjunct(e *query.Expr, pkCol collections.RowColumnDef, buf *[16]byte) (*query.Expr, bool) {
	if !isPKInConjunctEligible(e, pkCol, buf) {
		return nil, false
	}
	encoded := make([]query.Value, len(e.List))
	for i, v := range e.List {
		enc, _ := encodePKQueryValueForPushdownInto(pkCol, v, buf)
		encoded[i] = query.StringValue(string(enc))
	}
	return &query.Expr{
		Kind:  query.ExprInList,
		Child: query.Field("_id"),
		List:  encoded,
	}, true
}

func rewritePlanPrimaryKeyPredicates(plan *query.QueryPlan, meta collections.CollectionMeta, params []query.Value) {
	if plan == nil || plan.Filter == nil {
		return
	}
	if plan.Unnest != nil || plan.TextSearch != nil || plan.VectorSearch != nil || plan.HybridSearch != nil {
		return
	}
	pkCol, ok := orderedPrimaryKeyColumn(meta)
	if !ok {
		return
	}

	var hasPKEq, hasPKIn, hasPKRange bool
	var pkBuf [16]byte
	var inspect func(e *query.Expr)
	inspect = func(e *query.Expr) {
		if e == nil {
			return
		}
		if e.Kind == query.ExprBinary && e.BinOp == query.OpAnd {
			inspect(e.Left)
			inspect(e.Right)
			return
		}
		if op, _, matched := matchPKConjunctInto(e, pkCol, params, &pkBuf); matched {
			if op == query.OpEq {
				hasPKEq = true
			} else {
				hasPKRange = true
			}
			return
		}
		if isPKInConjunctEligible(e, pkCol, &pkBuf) {
			hasPKIn = true
		}
	}
	inspect(plan.Filter)

	if !hasPKEq && !hasPKIn && !hasPKRange {
		return
	}
	if !hasPKEq && !hasPKIn {
		leadingFields := collectLeadingIndexFields(meta, pkCol.Name)
		if exprHasIndexedNonPKConjunct(plan.Filter, leadingFields, params) {
			return
		}
	}

	var rewrite func(e *query.Expr) *query.Expr
	rewrite = func(e *query.Expr) *query.Expr {
		if e == nil {
			return nil
		}
		if e.Kind == query.ExprBinary && e.BinOp == query.OpAnd {
			left := rewrite(e.Left)
			right := rewrite(e.Right)
			if left == e.Left && right == e.Right {
				return e
			}
			return query.And(left, right)
		}
		if op, enc, matched := matchPKConjunctInto(e, pkCol, params, &pkBuf); matched {
			return &query.Expr{
				Kind:  query.ExprBinary,
				BinOp: op,
				Left:  query.Field("_id"),
				Right: query.Lit(query.StringValue(string(enc))),
			}
		}
		if rewritten, matched := rewritePKInConjunct(e, pkCol, &pkBuf); matched {
			return rewritten
		}
		return e
	}
	plan.Filter = rewrite(plan.Filter)

	if plan.GroupBy == nil && len(plan.OrderBy) == 1 {
		ob := plan.OrderBy[0]
		isPKOrder := ob.Field == pkCol.Name ||
			(ob.Expr != nil && ob.Expr.Kind == query.ExprFieldRef && ob.Expr.Path == pkCol.Name)
		if isPKOrder {
			plan.OrderBy[0].Field = "_id"
			plan.OrderBy[0].Expr = query.Field("_id")
		}
	}
}

func identMatchesColumn(id *IdentExpr, colName, tableName, tableAlias string) bool {
	if id == nil || colName == "" {
		return false
	}
	p := id.Path()
	if p == colName {
		return true
	}
	if tableAlias != "" && strings.HasPrefix(p, tableAlias+".") && p[len(tableAlias)+1:] == colName {
		return true
	}
	if tableName != "" && strings.HasPrefix(p, tableName+".") && p[len(tableName)+1:] == colName {
		return true
	}
	if tableName != "" && !strings.Contains(tableName, ".") && len(p) > 7 && strings.EqualFold(p[:7], "public.") {
		rest := p[7:]
		if strings.HasPrefix(rest, tableName+".") && rest[len(tableName)+1:] == colName {
			return true
		}
	}
	if tableAlias == "" && strings.Contains(tableName, ".") {
		bare := bareTableQualifier(tableName)
		if bare != "" && strings.HasPrefix(p, bare+".") && p[len(bare)+1:] == colName {
			return true
		}
	}
	return false
}
