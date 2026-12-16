package sql

import (
	"context"
	"errors"

	"treedb.dev/collections"
	"treedb.dev/query"
)

// prepareSecondaryRead recognizes a narrow shape that can use a single ordered
// secondary index with no residual filtering or sorting. The collection
// confirms index identity, schema and projection at the captured snapshot.
func prepareSecondaryRead(
	ctx context.Context, col *collections.Collection, sel *SelectStmt, params []ParamValue, opts query.QueryOptions,
) (*collections.RowSecondaryRead, []string, error) {
	if sel.Explain || sel.HasExtended || sel.Distinct || sel.Locking != nil || sel.Unnest != nil ||
		sel.Join != nil || len(sel.ExtraJoins) != 0 || len(sel.GroupBy) != 0 || sel.Having != nil ||
		len(sel.With) != 0 || len(sel.Values) != 0 || sel.From.Subquery != nil || sel.From.TableFunc != nil ||
		len(sel.From.ColumnAliases) != 0 || sel.Limit != nil || sel.Offset != nil ||
		len(sel.OrderBy) != 1 || len(sel.Select) == 0 || len(sel.Select) > 16 ||
		opts.MaxScanDocs > 0 || opts.MaxResultBytes > 0 || opts.NullSemantics == query.NullSemanticsMongo {
		return nil, nil, nil
	}
	ob := sel.OrderBy[0]
	primary, ok := extractSimpleColRef(ob.Expr, sel.From.Name, sel.From.Alias)
	if !ok || ob.Desc || ob.HasNullsOrder {
		return nil, nil, nil
	}
	bounds := collections.RowSecondaryRange{PrimaryField: primary}
	if !bindSecondaryRange(sel, params, &bounds) {
		return nil, nil, nil
	}
	var scratch [16]string
	fields := scratch[:len(sel.Select)]
	var labels []string
	for i, item := range sel.Select {
		field, ok := extractSimpleColRef(item.Expr, sel.From.Name, sel.From.Alias)
		if !ok || item.Star || item.Alias != "" {
			return nil, nil, nil
		}
		fields[i] = field
		if label := defaultExprName(item.Expr, ""); label != field {
			if labels == nil {
				labels = make([]string, len(fields))
				copy(labels, fields[:i])
			}
			labels[i] = label
		} else if labels != nil {
			labels[i] = field
		}
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
	}
	read, err := col.OpenRowSecondaryRead(bounds, fields)
	if err != nil || read == nil {
		return nil, nil, err
	}
	if labels == nil {
		labels = fields
	}
	return read, labels, nil
}

func bindSecondaryRange(sel *SelectStmt, params []ParamValue, bounds *collections.RowSecondaryRange) bool {
	root, ok := sel.Where.(*BinaryExpr)
	if !ok || root.Op != query.OpAnd {
		return false
	}
	nested, ok := root.Left.(*BinaryExpr)
	last := root.Right
	if !ok || nested.Op != query.OpAnd {
		nested, ok = root.Right.(*BinaryExpr)
		last = root.Left
		if !ok || nested.Op != query.OpAnd {
			return false
		}
	}
	var lower, upper bool
	for _, expr := range [...]Expr{nested.Left, nested.Right, last} {
		pred, ok := expr.(*BinaryExpr)
		if !ok {
			return false
		}
		field, ok := extractSimpleColRef(pred.Left, sel.From.Name, sel.From.Alias)
		if !ok {
			return false
		}
		isParam, param, value, ok := extractLitOrParamExpr(pred.Right)
		if !ok {
			return false
		}
		if isParam {
			if param >= len(params) || params[param].IsVec {
				return false
			}
			value = params[param].Val
		}
		if value.Kind != query.KindInt64 {
			return false
		}
		switch {
		case pred.Op == query.OpEq && field != bounds.PrimaryField && bounds.PrefixField == "":
			bounds.PrefixField, bounds.Prefix = field, value.I64
		case (pred.Op == query.OpGt || pred.Op == query.OpGte) && field == bounds.PrimaryField && !lower:
			bounds.Lower, bounds.LowerInclusive, lower = value.I64, pred.Op == query.OpGte, true
		case (pred.Op == query.OpLt || pred.Op == query.OpLte) && field == bounds.PrimaryField && !upper:
			bounds.Upper, bounds.UpperInclusive, upper = value.I64, pred.Op == query.OpLte, true
		default:
			return false
		}
	}
	return bounds.PrefixField != "" && lower && upper
}

func streamSecondaryRead(ctx context.Context, read *collections.RowSecondaryRead, emit func([]query.Value) error) error {
	var scratch [16]query.Value
	_, err := read.Visit(ctx, func(projected []collections.ProjectedScalar) error {
		vals := scratch[:len(projected)]
		for i := range projected {
			vals[i] = query.ValueFromProjectedScalar(projected[i])
		}
		return emit(vals)
	})
	return errors.Join(err, read.Close())
}

// emitBufferedSecondaryRead copies projected rows within the query memory
// budget and closes the read before passing rows to a possibly blocking emitter.
func emitBufferedSecondaryRead(
	ctx context.Context, read *collections.RowSecondaryRead, cols []string, maxMemBytes int64, emit func([]query.Value) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if maxMemBytes <= 0 {
		maxMemBytes = query.DefaultMaxMemoryBytes
	}
	var cells [16]streamCell
	var payload [256]byte
	rows := streamedRows{numCols: len(cols), maxMemBytes: maxMemBytes, cells: cells[:0], byteBuf: payload[:0]}
	if err := streamSecondaryRead(ctx, read, rows.appendRow); err != nil {
		return err
	}
	var scratch [16]query.Value
	vals := scratch[:rows.numCols]
	for row := range rows.numRows {
		if err := ctx.Err(); err != nil {
			return err
		}
		base := row * rows.numCols
		for i, cell := range rows.cells[base : base+rows.numCols] {
			switch cell.kind {
			case query.KindInt64:
				vals[i] = query.Int64Value(cell.i64)
			case query.KindBytes:
				off := int(cell.i64)
				end := off + cell.size
				vals[i] = query.BytesValue(rows.byteBuf[off:end:end])
			default:
				vals[i] = query.NullValue()
			}
		}
		if err := emit(vals); err != nil {
			return err
		}
	}
	return ctx.Err()
}
