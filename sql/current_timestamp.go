package sql

import (
	"context"
	"strings"
	"time"

	"treedb.dev/query"
)

// HasInsertCurrentTimestamp reports whether a VALUES expression can use the
// statement clock. The target column is checked at execution.
func HasInsertCurrentTimestamp(stmt Stmt) bool {
	insert, ok := stmt.(*InsertStmt)
	return ok && insert.hasCurrentTimestamp
}

func isInsertCurrentTimestamp(expr Expr) bool {
	id, ok := expr.(*IdentExpr)
	return ok && len(id.Parts) == 1 && (len(id.quotedParts) == 0 || !id.quotedParts[0]) &&
		strings.EqualFold(id.Parts[0], "CURRENT_TIMESTAMP")
}

type insertStatementTimestampKey struct{}

func (c *sqlConn) withInsertStatementTimestamp(ctx context.Context, stmt Stmt) context.Context {
	if c.txStartMicros != 0 || !HasInsertCurrentTimestamp(stmt) {
		return ctx
	}
	return context.WithValue(ctx, insertStatementTimestampKey{}, time.Now().UnixMicro())
}

func formatInsertCurrentTimestamp(ctx context.Context) (string, error) {
	var micros int64
	if c := catalogConn(ctx); c != nil {
		micros = c.txStartMicros
	}
	if micros == 0 {
		micros, _ = ctx.Value(insertStatementTimestampKey{}).(int64)
		if micros == 0 {
			// Direct Insert callers have no driver's statement context.
			micros = time.Now().UnixMicro()
		}
	}

	loc := time.UTC
	if lookup := SessionParamLookupFromContext(ctx); lookup != nil {
		if zone, ok := lookup("timezone"); ok {
			var err error
			loc, err = loadPGTimeZoneW7(zone)
			if err != nil {
				return "", err
			}
		}
	}
	return query.FormatPGTimestampW7(time.UnixMicro(micros).In(loc), false), nil
}
