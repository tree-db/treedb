package sql

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"treedb.dev/collections"
	"treedb.dev/query"
)

var columnDefaultASTCache sync.Map // map[string]Expr

func parseColumnDefaultExprCached(exprSQL string) (Expr, error) {
	if cached, ok := columnDefaultASTCache.Load(exprSQL); ok {
		return cached.(Expr), nil
	}
	p := &parser{lex: NewLexer(exprSQL)}
	p.advance()
	expr, err := p.parseExpr()
	if err != nil {
		return nil, fmt.Errorf("treedb/sql: invalid DEFAULT expression %q: %w", exprSQL, err)
	}
	if p.cur.Kind != TokEOF {
		return nil, fmt.Errorf("%w: unexpected trailing token %q in DEFAULT expression %q", ErrSyntax, p.cur.Raw, exprSQL)
	}
	columnDefaultASTCache.Store(exprSQL, expr)
	return expr, nil
}

func validateColumnDefaultExpr(col collections.RowColumnDef, expr Expr) error {
	if strings.TrimSpace(col.DefaultExpr) == "" {
		return fmt.Errorf("%w: DEFAULT expression for column %q cannot be empty", ErrSyntax, col.Name)
	}
	if expr == nil {
		var err error
		expr, err = parseColumnDefaultExprCached(col.DefaultExpr)
		if err != nil {
			return err
		}
	}
	return validateColumnDefaultExprAST(col, expr)
}

func validateColumnDefaultExprAST(col collections.RowColumnDef, e Expr) error {
	if e == nil {
		return fmt.Errorf("%w: DEFAULT expression for column %q cannot be empty", ErrSyntax, col.Name)
	}
	switch n := e.(type) {
	case *LiteralExpr:
		return nil
	case *ParamExpr:
		return &SQLStateError{
			Code:    sqlStateSyntaxError,
			Message: fmt.Sprintf("cannot use parameter references in DEFAULT expression for column %q", col.Name),
		}
	case *IdentExpr:
		if isInsertCurrentTimestamp(n) {
			if col.Type != collections.RowColString {
				return fmt.Errorf("treedb/sql: DEFAULT CURRENT_TIMESTAMP on column %q requires a timestamp/timestamptz/text column (got %s)", col.Name, col.Type)
			}
			return nil
		}
		if isCurrentDateExpr(n) {
			if col.Type != collections.RowColString {
				return fmt.Errorf("treedb/sql: DEFAULT CURRENT_DATE on column %q requires a date/text column (got %s)", col.Name, col.Type)
			}
			return nil
		}
		return fmt.Errorf("treedb/sql: DEFAULT expression for column %q cannot reference column or identifier %q", col.Name, n.Path())
	case *BinaryExpr:
		if err := validateColumnDefaultExprAST(col, n.Left); err != nil {
			return err
		}
		return validateColumnDefaultExprAST(col, n.Right)
	case *UnaryExpr:
		return validateColumnDefaultExprAST(col, n.Child)
	case *InExpr:
		if err := validateColumnDefaultExprAST(col, n.Child); err != nil {
			return err
		}
		for _, item := range n.List {
			if err := validateColumnDefaultExprAST(col, item); err != nil {
				return err
			}
		}
		return nil
	case *BetweenExpr:
		if err := validateColumnDefaultExprAST(col, n.Child); err != nil {
			return err
		}
		if err := validateColumnDefaultExprAST(col, n.Low); err != nil {
			return err
		}
		return validateColumnDefaultExprAST(col, n.High)
	case *LikeExpr:
		if err := validateColumnDefaultExprAST(col, n.Child); err != nil {
			return err
		}
		return validateColumnDefaultExprAST(col, n.Pattern)
	case *JSONPathExpr:
		return validateColumnDefaultExprAST(col, n.Target)
	case *FuncExpr:
		upperFn := strings.ToUpper(n.Name)
		if isAggregateFuncName(upperFn) {
			return fmt.Errorf("%w: DEFAULT expression for column %q cannot contain aggregate function %s", ErrUnsupportedSQL, col.Name, n.Name)
		}
		if len(n.Args) == 0 && (upperFn == "NOW" || upperFn == "CURRENT_TIMESTAMP") {
			if col.Type != collections.RowColString {
				return fmt.Errorf("treedb/sql: DEFAULT %s() on column %q requires a timestamp/timestamptz/text column (got %s)", n.Name, col.Name, col.Type)
			}
			return nil
		}
		for _, arg := range n.Args {
			if err := validateColumnDefaultExprAST(col, arg); err != nil {
				return err
			}
		}
		return nil
	case *CastExpr:
		return validateColumnDefaultExprAST(col, n.Expr)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if err := validateColumnDefaultExprAST(col, el); err != nil {
				return err
			}
		}
		return nil
	case *SubscriptExpr:
		if err := validateColumnDefaultExprAST(col, n.Target); err != nil {
			return err
		}
		return validateColumnDefaultExprAST(col, n.Index)
	case *CaseExpr:
		if n.Operand != nil {
			if err := validateColumnDefaultExprAST(col, n.Operand); err != nil {
				return err
			}
		}
		for _, w := range n.Whens {
			if err := validateColumnDefaultExprAST(col, w.Cond); err != nil {
				return err
			}
			if err := validateColumnDefaultExprAST(col, w.Result); err != nil {
				return err
			}
		}
		if n.Else != nil {
			return validateColumnDefaultExprAST(col, n.Else)
		}
		return nil
	case *SubqueryExpr, *InSubqueryExpr, *ExistsExpr:
		return fmt.Errorf("%w: DEFAULT expression for column %q cannot contain subqueries", ErrUnsupportedSQL, col.Name)
	case *WindowExpr:
		return fmt.Errorf("%w: DEFAULT expression for column %q cannot contain window functions", ErrUnsupportedSQL, col.Name)
	default:
		return fmt.Errorf("%w: unsupported expression in DEFAULT clause for column %q", ErrUnsupportedSQL, col.Name)
	}
}

func ensureColumnDefaultStatementCtx(ctx context.Context) context.Context {
	if c := catalogConn(ctx); c != nil && c.txStartMicros != 0 {
		return ctx
	}
	if _, ok := ctx.Value(insertStatementTimestampKey{}).(int64); ok {
		return ctx
	}
	return context.WithValue(ctx, insertStatementTimestampKey{}, time.Now().UnixMicro())
}

func columnDefaultTimestampTime(ctx context.Context) (time.Time, error) {
	var micros int64
	if c := catalogConn(ctx); c != nil {
		micros = c.txStartMicros
	}
	if micros == 0 {
		micros, _ = ctx.Value(insertStatementTimestampKey{}).(int64)
		if micros == 0 {
			micros = time.Now().UnixMicro()
		}
	}
	loc := time.UTC
	if lookup := SessionParamLookupFromContext(ctx); lookup != nil {
		if zone, ok := lookup("timezone"); ok {
			var err error
			loc, err = loadPGTimeZoneW7(zone)
			if err != nil {
				return time.Time{}, err
			}
		}
	}
	return time.UnixMicro(micros).In(loc), nil
}

func columnDefaultNowWithTZ(sc collections.RowColumnDef) bool {
	declared := strings.ToUpper(strings.TrimSpace(sc.DeclaredType))
	if declared == "TIMESTAMP" || strings.HasPrefix(declared, "TIMESTAMP(") {
		return false
	}
	return true
}

func evalColumnDefaultRowValue(ctx context.Context, sc collections.RowColumnDef, mgr *collections.CollectionManager) (collections.RowValue, error) {
	expr, err := parseColumnDefaultExprCached(sc.DefaultExpr)
	if err != nil {
		return collections.RowValue{}, err
	}
	if err := validateColumnDefaultExprAST(sc, expr); err != nil {
		return collections.RowValue{}, err
	}
	if isNowOrCurrentTimestampExpr(expr) {
		t, err := columnDefaultTimestampTime(ctx)
		if err != nil {
			return collections.RowValue{}, err
		}
		return collections.RowString(query.FormatPGTimestampW7(t, columnDefaultNowWithTZ(sc))), nil
	}
	if isCurrentDateExpr(expr) {
		t, err := columnDefaultTimestampTime(ctx)
		if err != nil {
			return collections.RowValue{}, err
		}
		return collections.RowString(t.Format("2006-01-02")), nil
	}
	return evalExprToRowValueContext(ctx, expr, nil, sc, mgr)
}

func isNowOrCurrentTimestampExpr(expr Expr) bool {
	if isInsertCurrentTimestamp(expr) {
		return true
	}
	fn, ok := expr.(*FuncExpr)
	return ok && len(fn.Args) == 0 && (eqFoldASCII(fn.Name, "NOW") || eqFoldASCII(fn.Name, "CURRENT_TIMESTAMP"))
}

func isCurrentDateExpr(expr Expr) bool {
	id, ok := expr.(*IdentExpr)
	return ok && len(id.Parts) == 1 && (len(id.quotedParts) == 0 || !id.quotedParts[0]) && eqFoldASCII(id.Parts[0], "CURRENT_DATE")
}
