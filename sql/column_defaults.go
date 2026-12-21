package sql

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"treedb.dev/collections"
	"treedb.dev/query"
)

const maxColumnDefaultASTCacheEntries = 1024

var (
	columnDefaultASTCacheMu sync.Mutex
	columnDefaultASTCache   = make(map[string]Expr)
)

func parseColumnDefaultExpr(exprSQL string) (Expr, error) {
	p := &parser{lex: NewLexer(exprSQL)}
	p.advance()
	expr, err := p.parseExpr()
	if err != nil {
		return nil, fmt.Errorf("treedb/sql: invalid DEFAULT expression %q: %w", exprSQL, err)
	}
	if p.cur.Kind != TokEOF {
		return nil, fmt.Errorf("%w: unexpected trailing token %q in DEFAULT expression %q", ErrSyntax, p.cur.Raw, exprSQL)
	}
	return expr, nil
}

func parseColumnDefaultExprCached(exprSQL string) (Expr, error) {
	columnDefaultASTCacheMu.Lock()
	if cached, ok := columnDefaultASTCache[exprSQL]; ok {
		columnDefaultASTCacheMu.Unlock()
		return cached, nil
	}
	columnDefaultASTCacheMu.Unlock()

	expr, err := parseColumnDefaultExpr(exprSQL)
	if err != nil {
		return nil, err
	}

	columnDefaultASTCacheMu.Lock()
	if len(columnDefaultASTCache) >= maxColumnDefaultASTCacheEntries {
		clear(columnDefaultASTCache)
	}
	columnDefaultASTCache[exprSQL] = expr
	columnDefaultASTCacheMu.Unlock()
	return expr, nil
}

func validateColumnDefaultExpr(ctx context.Context, mgr *collections.CollectionManager, col collections.RowColumnDef, expr Expr) error {
	if strings.TrimSpace(col.DefaultExpr) == "" {
		return fmt.Errorf("%w: DEFAULT expression for column %q cannot be empty", ErrSyntax, col.Name)
	}
	if expr == nil {
		var err error
		expr, err = parseColumnDefaultExpr(col.DefaultExpr)
		if err != nil {
			return err
		}
	}
	if err := validateColumnDefaultExprASTWithMgr(col, expr, mgr); err != nil {
		return err
	}
	if columnDefaultIsVolatile(expr) {
		targetType := rowDeclaredSQLType(col)
		if targetType == "" {
			targetType = string(col.Type)
		}
		if err := validateToRegRoleArgsInDefault(expr); err != nil {
			return err
		}
		inferred, ok := inferVolatileDefaultType(expr)
		if !ok {
			return fmt.Errorf("treedb/sql: volatile default for column %q cannot be statically validated against %s", col.Name, targetType)
		}
		if !volatileDefaultExprCompatible(inferred, col) {
			return fmt.Errorf("treedb/sql: default for column %q produces %s which is incompatible with %s", col.Name, inferred, targetType)
		}
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	stubCtx := context.WithValue(ctx, insertStatementTimestampKey{}, int64(0))
	valCol := col
	valCol.Nullable = true
	if _, err := evalColumnDefaultExpr(stubCtx, valCol, expr, mgr); err != nil {
		return fmt.Errorf("treedb/sql: invalid DEFAULT expression for column %q: %w", col.Name, err)
	}
	return nil
}

func validateColumnDefaultExprAST(col collections.RowColumnDef, e Expr) error {
	return validateColumnDefaultExprASTAt(col, e, true, nil)
}

func validateColumnDefaultExprASTWithMgr(col collections.RowColumnDef, e Expr, mgr *collections.CollectionManager) error {
	return validateColumnDefaultExprASTAt(col, e, true, mgr)
}

func validateColumnDefaultExprASTAt(col collections.RowColumnDef, e Expr, atRoot bool, mgr *collections.CollectionManager) error {
	if e == nil {
		return fmt.Errorf("%w: DEFAULT expression for column %q cannot be empty", ErrSyntax, col.Name)
	}
	switch n := e.(type) {
	case *LiteralExpr:
		if atRoot && !n.Val.IsNullOrMissing() {
			if _, err := evalExprToRowValueContext(context.Background(), n, nil, col, nil); err != nil {
				return fmt.Errorf("treedb/sql: incompatible DEFAULT literal for column %q: %w", col.Name, err)
			}
		}
		return nil
	case *ParamExpr:
		return &SQLStateError{
			Code:    sqlStateSyntaxError,
			Message: fmt.Sprintf("cannot use parameter references in DEFAULT expression for column %q", col.Name),
		}
	case *IdentExpr:
		if isInsertCurrentTimestamp(n) {
			if atRoot && (col.Type != collections.RowColString || isUUIDDeclaredType(col.DeclaredType)) {
				return fmt.Errorf("treedb/sql: DEFAULT CURRENT_TIMESTAMP on column %q requires a timestamp/timestamptz/text column (got %s)", col.Name, col.Type)
			}
			return nil
		}
		if isCurrentDateExpr(n) {
			if atRoot && (col.Type != collections.RowColString || isUUIDDeclaredType(col.DeclaredType)) {
				return fmt.Errorf("treedb/sql: DEFAULT CURRENT_DATE on column %q requires a date/text column (got %s)", col.Name, col.Type)
			}
			return nil
		}
		if len(n.Parts) == 1 && (len(n.quotedParts) == 0 || !n.quotedParts[0]) &&
			(eqFoldASCII(n.Parts[0], "LOCALTIME") || eqFoldASCII(n.Parts[0], "LOCALTIMESTAMP")) {
			if atRoot && (col.Type != collections.RowColString || isUUIDDeclaredType(col.DeclaredType)) {
				return fmt.Errorf("treedb/sql: DEFAULT %s on column %q requires a timestamp/timestamptz/text column (got %s)", n.Parts[0], col.Name, col.Type)
			}
		}
		return fmt.Errorf("treedb/sql: DEFAULT expression for column %q cannot reference column or identifier %q", col.Name, n.Path())
	case *BinaryExpr:
		if err := validateColumnDefaultExprASTAt(col, n.Left, false, mgr); err != nil {
			return err
		}
		return validateColumnDefaultExprASTAt(col, n.Right, false, mgr)
	case *UnaryExpr:
		switch n.Op {
		case query.OpNeg, query.OpNot, query.OpBitNot, query.OpIsNull, query.OpIsNotNull:
		default:
			return fmt.Errorf("%w: unsupported unary operator in DEFAULT clause for column %q", ErrUnsupportedSQL, col.Name)
		}
		return validateColumnDefaultExprASTAt(col, n.Child, false, mgr)
	case *InExpr:
		if err := validateColumnDefaultExprASTAt(col, n.Child, false, mgr); err != nil {
			return err
		}
		for _, item := range n.List {
			if err := validateColumnDefaultExprASTAt(col, item, false, mgr); err != nil {
				return err
			}
		}
		return nil
	case *BetweenExpr:
		if err := validateColumnDefaultExprASTAt(col, n.Child, false, mgr); err != nil {
			return err
		}
		if err := validateColumnDefaultExprASTAt(col, n.Low, false, mgr); err != nil {
			return err
		}
		return validateColumnDefaultExprASTAt(col, n.High, false, mgr)
	case *LikeExpr:
		if err := validateColumnDefaultExprASTAt(col, n.Child, false, mgr); err != nil {
			return err
		}
		return validateColumnDefaultExprASTAt(col, n.Pattern, false, mgr)
	case *JSONPathExpr:
		return fmt.Errorf("%w: JSON path expression is not supported in DEFAULT clause for column %q", ErrUnsupportedSQL, col.Name)
	case *FuncExpr:
		upperFn := strings.ToUpper(n.Name)
		if isAggregateFuncName(upperFn) {
			return fmt.Errorf("%w: DEFAULT expression for column %q cannot contain aggregate function %s", ErrUnsupportedSQL, col.Name, n.Name)
		}
		if len(n.Args) == 0 && (upperFn == "NOW" || upperFn == "CURRENT_TIMESTAMP" || upperFn == "LOCALTIMESTAMP" || upperFn == "LOCALTIME") {
			if atRoot && (col.Type != collections.RowColString || isUUIDDeclaredType(col.DeclaredType)) {
				return fmt.Errorf("treedb/sql: DEFAULT %s() on column %q requires a timestamp/timestamptz/text column (got %s)", n.Name, col.Name, col.Type)
			}
			return nil
		}
		for _, arg := range n.Args {
			if err := validateColumnDefaultExprASTAt(col, arg, false, mgr); err != nil {
				return err
			}
		}
		stubCtx := context.WithValue(context.Background(), insertStatementTimestampKey{}, int64(0))
		resolved, err := resolveColumnDefaultTemporalExpr(stubCtx, col, n)
		if err != nil {
			return err
		}
		if _, err := compileMemExpr(resolved, &memTable{}, nil); err != nil {
			return fmt.Errorf("treedb/sql: invalid DEFAULT expression for column %q: %w", col.Name, err)
		}
		return nil
	case *CastExpr:
		if _, err := normalizeCastTargetType(n.TargetType); err != nil {
			if mgr != nil {
				if _, ok, lErr := lookupUserType(mgr, n.TargetType); lErr != nil {
					return lErr
				} else if ok {
					return validateColumnDefaultExprASTAt(col, n.Expr, false, mgr)
				}
			}
			return fmt.Errorf("treedb/sql: invalid DEFAULT cast target type %q for column %q: %w", n.TargetType, col.Name, err)
		}
		return validateColumnDefaultExprASTAt(col, n.Expr, false, mgr)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if err := validateColumnDefaultExprASTAt(col, el, false, mgr); err != nil {
				return err
			}
		}
		return nil
	case *SubscriptExpr:
		if err := validateColumnDefaultExprASTAt(col, n.Target, false, mgr); err != nil {
			return err
		}
		return validateColumnDefaultExprASTAt(col, n.Index, false, mgr)
	case *CaseExpr:
		if n.Operand != nil {
			if err := validateColumnDefaultExprASTAt(col, n.Operand, false, mgr); err != nil {
				return err
			}
		}
		for _, w := range n.Whens {
			if err := validateColumnDefaultExprASTAt(col, w.Cond, false, mgr); err != nil {
				return err
			}
			if err := validateColumnDefaultExprASTAt(col, w.Result, false, mgr); err != nil {
				return err
			}
		}
		if n.Else != nil {
			return validateColumnDefaultExprASTAt(col, n.Else, false, mgr)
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

func columnDefaultLocation(ctx context.Context) (*time.Location, error) {
	loc := time.UTC
	if lookup := SessionParamLookupFromContext(ctx); lookup != nil {
		if zone, ok := lookup("timezone"); ok {
			var err error
			loc, err = loadPGTimeZoneW7(zone)
			if err != nil {
				return nil, err
			}
		}
	}
	return loc, nil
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
	loc, err := columnDefaultLocation(ctx)
	if err != nil {
		return time.Time{}, err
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

func isVolatileDefaultFuncName(upper string) bool {
	switch upper {
	case "NOW", "CURRENT_TIMESTAMP", "CURRENT_DATE":
		return false
	}
	return isVolatileGeneratedFuncName(upper)
}

func columnDefaultIsVolatile(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *FuncExpr:
		if isVolatileDefaultFuncName(strings.ToUpper(n.Name)) {
			return true
		}
		for _, arg := range n.Args {
			if columnDefaultIsVolatile(arg) {
				return true
			}
		}
		return false
	case *BinaryExpr:
		return columnDefaultIsVolatile(n.Left) || columnDefaultIsVolatile(n.Right)
	case *UnaryExpr:
		return columnDefaultIsVolatile(n.Child)
	case *InExpr:
		if columnDefaultIsVolatile(n.Child) {
			return true
		}
		for _, item := range n.List {
			if columnDefaultIsVolatile(item) {
				return true
			}
		}
		return false
	case *BetweenExpr:
		return columnDefaultIsVolatile(n.Child) || columnDefaultIsVolatile(n.Low) || columnDefaultIsVolatile(n.High)
	case *LikeExpr:
		return columnDefaultIsVolatile(n.Child) || columnDefaultIsVolatile(n.Pattern)
	case *CastExpr:
		return columnDefaultIsVolatile(n.Expr)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if columnDefaultIsVolatile(el) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return columnDefaultIsVolatile(n.Target) || columnDefaultIsVolatile(n.Index)
	case *CaseExpr:
		if columnDefaultIsVolatile(n.Operand) || columnDefaultIsVolatile(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if columnDefaultIsVolatile(w.Cond) || columnDefaultIsVolatile(w.Result) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

const mixedTemporalTextTag = "__treedb_mixed_temporal_text__"

type volatileDefaultType struct {
	rowType           collections.RowColumnType
	declaredType      string
	hasTemporalBranch bool
}

func (v volatileDefaultType) String() string {
	if v.declaredType != "" {
		return v.declaredType
	}
	return string(v.rowType)
}

func inferVolatileDefaultType(e Expr) (volatileDefaultType, bool) {
	if e == nil {
		return volatileDefaultType{}, false
	}
	scope := ExprTypeScope{
		LookupIdent: func(id *IdentExpr) (SQLType, bool) {
			if isInsertCurrentTimestamp(id) {
				return SQLType{Kind: SQLTypeTimestamptz}, true
			}
			if isCurrentDateExpr(id) {
				return SQLType{Kind: SQLTypeDate}, true
			}
			return SQLType{}, false
		},
	}
	return sqlTypeToVolatileDefaultType(inferDefaultSQLType(e, scope))
}

func inferDefaultSQLType(e Expr, scope ExprTypeScope) SQLType {
	if e == nil {
		return SQLType{Kind: SQLTypeUnknown}
	}
	switch n := e.(type) {
	case *FuncExpr:
		upper := strings.ToUpper(n.Name)
		// query/expr.go returns NULLIF's first argument unchanged when operands
		// differ (without coercing to a merged type).
		if upper == "NULLIF" {
			if len(n.Args) != 2 {
				return SQLType{Kind: SQLTypeUnknown}
			}
			return inferDefaultSQLType(n.Args[0], scope)
		}
		if upper == "COALESCE" || upper == "IFNULL" {
			return mergeDefaultBranches(n.Args, scope)
		}
		if upper == "ABS" {
			if len(n.Args) != 1 {
				return SQLType{Kind: SQLTypeUnknown}
			}
			argT := inferDefaultSQLType(n.Args[0], scope)
			switch {
			case argT.Kind == SQLTypeNull:
				return SQLType{Kind: SQLTypeNull}
			case argT.Kind == SQLTypeOID:
				return SQLType{Kind: SQLTypeInt8, MayOverflowInt64: false}
			case isSignedIntKind(argT.Kind):
				return SQLType{Kind: SQLTypeInt8, MayOverflowInt64: true}
			case argT.Kind == SQLTypeUint64:
				return SQLType{Kind: SQLTypeUint64, MayOverflowInt64: true}
			case isFloatOrNumericKind(argT.Kind):
				return SQLType{Kind: SQLTypeFloat8}
			default:
				return SQLType{Kind: SQLTypeUnknown}
			}
		}
		switch upper {
		case "MOD", "ROUND", "SQRT", "DIV", "GCD", "LCM", "WIDTH_BUCKET":
			switch upper {
			case "MOD", "DIV", "GCD", "LCM":
				if len(n.Args) != 2 {
					return SQLType{Kind: SQLTypeUnknown}
				}
			case "WIDTH_BUCKET":
				if len(n.Args) != 4 {
					return SQLType{Kind: SQLTypeUnknown}
				}
			case "ROUND":
				if len(n.Args) != 1 && len(n.Args) != 2 {
					return SQLType{Kind: SQLTypeUnknown}
				}
			case "SQRT":
				if len(n.Args) != 1 {
					return SQLType{Kind: SQLTypeUnknown}
				}
			}
			hasFloat := false
			hasUint64 := false
			hasNumeric := false
			var arg0Type SQLType
			for i, a := range n.Args {
				at := inferDefaultSQLType(a, scope)
				if i == 0 {
					arg0Type = at
				}
				switch {
				case at.Kind == SQLTypeNull:
					continue
				case isFloatOrNumericKind(at.Kind):
					if upper == "GCD" || upper == "LCM" || (upper == "WIDTH_BUCKET" && i == 3) {
						return SQLType{Kind: SQLTypeUnknown}
					}
					hasFloat = true
					hasNumeric = true
				case at.Kind == SQLTypeUint64:
					hasUint64 = true
					hasNumeric = true
				case isNumericKind(at.Kind):
					hasNumeric = true
				default:
					return SQLType{Kind: SQLTypeUnknown}
				}
			}
			if !hasNumeric {
				return SQLType{Kind: SQLTypeNull}
			}
			switch upper {
			case "MOD":
				if hasFloat {
					return SQLType{Kind: SQLTypeFloat8}
				}
				if hasUint64 {
					return SQLType{Kind: SQLTypeUint64}
				}
				return SQLType{Kind: SQLTypeInt8}
			case "DIV":
				if arg0Type.Kind == SQLTypeUint64 {
					return SQLType{Kind: SQLTypeUint64}
				}
				return SQLType{Kind: SQLTypeInt8}
			case "ROUND":
				if arg0Type.Kind == SQLTypeUint64 {
					return SQLType{Kind: SQLTypeUint64}
				}
				if isIntLikeKind(arg0Type.Kind) {
					return SQLType{Kind: SQLTypeInt8}
				}
				return SQLType{Kind: SQLTypeFloat8}
			case "SQRT":
				return SQLType{Kind: SQLTypeFloat8}
			default:
				return SQLType{Kind: SQLTypeInt8}
			}
		}
		if upper == "TO_REGROLE" || upper == "PG_CATALOG.TO_REGROLE" {
			if len(n.Args) != 1 || !isToRegRoleTextOrNullKind(inferDefaultSQLType(n.Args[0], scope).Kind) {
				return SQLType{Kind: SQLTypeUnknown}
			}
			return SQLType{Kind: SQLTypeOID}
		}
		// Only delegate to InferExprType for the explicit allowlist of
		// functions already supported in volatile DEFAULT expressions (plus
		// temporal clock functions); fail closed for all other catalog functions.
		switch upper {
		case "NOW", "CURRENT_TIMESTAMP", "CURRENT_DATE",
			"NEXTVAL", "SETVAL", "CURRVAL", "LASTVAL",
			"TXID_CURRENT", "PG_CURRENT_XACT_ID", "PG_BACKEND_PID",
			"LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH", "OCTET_LENGTH", "BIT_LENGTH", "STRPOS",
			"RANDOM",
			"GEN_RANDOM_UUID", "UUID_GENERATE_V4",
			"CURRENT_DATABASE", "CURRENT_SCHEMA", "CURRENT_USER", "SESSION_USER",
			"CURRENT_SETTING", "SET_CONFIG", "VERSION", "TIMEOFDAY",
			"LOWER", "UPPER", "TRIM", "BTRIM", "LTRIM", "RTRIM",
			"SUBSTR", "SUBSTRING", "REPLACE", "CONCAT", "CONCAT_WS",
			"QUOTE_IDENT", "QUOTE_LITERAL", "QUOTE_NULLABLE",
			"LEFT", "RIGHT", "LPAD", "RPAD", "INITCAP",
			"REPEAT", "REVERSE", "MD5", "FORMAT":
			return InferExprType(e, scope)
		default:
			return SQLType{Kind: SQLTypeUnknown}
		}
	case *CaseExpr:
		branches := make([]Expr, 0, len(n.Whens)+1)
		for _, w := range n.Whens {
			branches = append(branches, w.Result)
		}
		if n.Else != nil {
			branches = append(branches, n.Else)
		}
		return mergeDefaultBranches(branches, scope)
	case *UnaryExpr:
		switch n.Op {
		case query.OpNot:
			child := inferDefaultSQLType(n.Child, scope)
			if child.Kind != SQLTypeBool && child.Kind != SQLTypeNull {
				return SQLType{Kind: SQLTypeUnknown}
			}
			return SQLType{Kind: SQLTypeBool}
		case query.OpNeg:
			child := inferDefaultSQLType(n.Child, scope)
			switch {
			case child.Kind == SQLTypeNull:
				return SQLType{Kind: SQLTypeNull}
			case isSignedIntKind(child.Kind) || child.Kind == SQLTypeUint64 || child.Kind == SQLTypeOID:
				return SQLType{Kind: SQLTypeInt8, MayOverflowInt64: child.Kind != SQLTypeOID}
			case isFloatOrNumericKind(child.Kind):
				return SQLType{Kind: SQLTypeFloat8}
			default:
				return SQLType{Kind: SQLTypeUnknown}
			}
		case query.OpBitNot:
			child := inferDefaultSQLType(n.Child, scope)
			if child.Kind == SQLTypeNull {
				return SQLType{Kind: SQLTypeNull}
			}
			if isSignedIntKind(child.Kind) || child.Kind == SQLTypeUint64 || child.Kind == SQLTypeOID {
				return SQLType{Kind: SQLTypeInt8}
			}
			return SQLType{Kind: SQLTypeUnknown}
		case query.OpIsNull, query.OpIsNotNull:
			child := inferDefaultSQLType(n.Child, scope)
			if child.Kind == SQLTypeUnknown {
				return SQLType{Kind: SQLTypeUnknown}
			}
			return SQLType{Kind: SQLTypeBool}
		default:
			return InferExprType(e, scope)
		}
	case *BinaryExpr:
		switch n.Op {
		case query.OpAdd, query.OpSub, query.OpMul, query.OpMod:
			l := inferDefaultSQLType(n.Left, scope)
			r := inferDefaultSQLType(n.Right, scope)
			if l.Kind == SQLTypeUnknown || r.Kind == SQLTypeUnknown {
				return SQLType{Kind: SQLTypeUnknown}
			}
			if l.Kind == SQLTypeNull && r.Kind == SQLTypeNull {
				return SQLType{Kind: SQLTypeNull}
			}
			if !isNumericKind(l.Kind) && l.Kind != SQLTypeNull || !isNumericKind(r.Kind) && r.Kind != SQLTypeNull {
				return SQLType{Kind: SQLTypeUnknown}
			}
			if isFloatOrNumericKind(l.Kind) || isFloatOrNumericKind(r.Kind) {
				return SQLType{Kind: SQLTypeFloat8}
			}
			return SQLType{Kind: SQLTypeInt8, MayOverflowInt64: n.Op != query.OpMod}
		case query.OpDiv, query.OpPow:
			l := inferDefaultSQLType(n.Left, scope)
			r := inferDefaultSQLType(n.Right, scope)
			if l.Kind == SQLTypeUnknown || r.Kind == SQLTypeUnknown {
				return SQLType{Kind: SQLTypeUnknown}
			}
			if l.Kind == SQLTypeNull && r.Kind == SQLTypeNull {
				return SQLType{Kind: SQLTypeNull}
			}
			if !isNumericKind(l.Kind) && l.Kind != SQLTypeNull || !isNumericKind(r.Kind) && r.Kind != SQLTypeNull {
				return SQLType{Kind: SQLTypeUnknown}
			}
			return SQLType{Kind: SQLTypeFloat8}
		case query.OpBitAnd, query.OpBitOr, query.OpBitXor, query.OpBitShiftLeft, query.OpBitShiftRight:
			l := inferDefaultSQLType(n.Left, scope)
			r := inferDefaultSQLType(n.Right, scope)
			if l.Kind == SQLTypeUnknown || r.Kind == SQLTypeUnknown {
				return SQLType{Kind: SQLTypeUnknown}
			}
			if l.Kind == SQLTypeNull && r.Kind == SQLTypeNull {
				return SQLType{Kind: SQLTypeNull}
			}
			if (!isIntLikeKind(l.Kind) && l.Kind != SQLTypeNull) || (!isIntLikeKind(r.Kind) && r.Kind != SQLTypeNull) {
				return SQLType{Kind: SQLTypeUnknown}
			}
			return SQLType{Kind: SQLTypeInt8}
		default:
			// Concat (||), comparisons, logical ops, JSONB ops, etc. delegate
			// directly to InferExprType without propagating nested mixed-branch
			// rejection.
			return InferExprType(e, scope)
		}
	case *ArrayExpr, *SubscriptExpr:
		return SQLType{Kind: SQLTypeUnknown}
	default:
		// Casts, literals, identifiers, etc. delegate directly to InferExprType
		// without propagating nested mixed-branch rejection.
		return InferExprType(e, scope)
	}
}

func mergeDefaultBranches(branches []Expr, scope ExprTypeScope) SQLType {
	types := make([]SQLType, 0, len(branches))
	hasUntypedLit := false
	invalidUntypedTemporalLit := false
	hasStringRow := false
	hasNonStringRow := false
	hasNonTemporalString := false
	hasTemporalBranch := false
	var firstTypedKind SQLTypeKind
	allSameTypedKind := true
	for _, b := range branches {
		if b == nil {
			continue
		}
		t := inferDefaultSQLType(b, scope)
		switch t.Kind {
		case SQLTypeNull, SQLTypeUntypedParam:
			continue
		case SQLTypeUnknown:
			return SQLType{Kind: SQLTypeUnknown}
		case SQLTypeUntypedLiteral:
			hasUntypedLit = true
			if lit, ok := b.(*LiteralExpr); !ok || lit.Val.Kind != query.KindString {
				invalidUntypedTemporalLit = true
			} else if _, _, ok := query.ParsePGTimestampW7(string(lit.Val.Bytes)); !ok {
				invalidUntypedTemporalLit = true
			}
			types = append(types, t)
			continue
		case SQLTypeText, SQLTypeVarchar, SQLTypeBPChar, SQLTypeName, SQLTypeUUID:
			hasStringRow = true
			hasNonTemporalString = true
			if t.RawDeclared == mixedTemporalTextTag {
				hasTemporalBranch = true
			}
		case SQLTypeDate, SQLTypeTimestamp, SQLTypeTimestamptz:
			hasStringRow = true
			hasTemporalBranch = true
		default:
			hasNonStringRow = true
		}
		if firstTypedKind == SQLTypeUnknown {
			firstTypedKind = t.Kind
		} else if firstTypedKind != t.Kind {
			allSameTypedKind = false
		}
		types = append(types, t)
	}
	if len(types) == 0 {
		return SQLType{Kind: SQLTypeNull}
	}
	if hasUntypedLit && hasNonStringRow {
		return SQLType{Kind: SQLTypeUnknown}
	}
	// All RowColString-backed kinds (UUID, DATE, TIMESTAMP, TIMESTAMPTZ, TEXT,
	// VARCHAR, BPCHAR, NAME) and untyped string literals share RowColString
	// storage: preserve a single uniform kind when paired only with NULL or
	// untyped literals, merge pure temporal branches via MergeBranchTypes, and
	// widen mixed string-row kinds (e.g. DATE + TEXT, UUID + TEXT) to TEXT.
	if hasStringRow && !hasNonStringRow {
		if !hasNonTemporalString {
			if invalidUntypedTemporalLit {
				return SQLType{Kind: SQLTypeText, RawDeclared: mixedTemporalTextTag}
			}
			if allSameTypedKind {
				return SQLType{Kind: firstTypedKind}
			}
			merged, err := MergeBranchTypes(types)
			if err != nil {
				return SQLType{Kind: SQLTypeUnknown}
			}
			return merged
		}
		if allSameTypedKind {
			if t := (SQLType{Kind: firstTypedKind}); t.Kind == SQLTypeText && hasTemporalBranch {
				return SQLType{Kind: SQLTypeText, RawDeclared: mixedTemporalTextTag}
			}
			return SQLType{Kind: firstTypedKind}
		}
		if hasTemporalBranch {
			return SQLType{Kind: SQLTypeText, RawDeclared: mixedTemporalTextTag}
		}
		return SQLType{Kind: SQLTypeText}
	}
	merged, err := MergeBranchTypes(types)
	if err != nil {
		return SQLType{Kind: SQLTypeUnknown}
	}
	return merged
}

func sqlTypeToVolatileDefaultType(t SQLType) (volatileDefaultType, bool) {
	if t.Kind == SQLTypeUntypedLiteral {
		return volatileDefaultType{rowType: collections.RowColString}, true
	}
	if t.Kind == SQLTypeArray {
		return volatileDefaultType{}, false
	}
	rt := t.RowColType()
	if rt == "" {
		return volatileDefaultType{}, false
	}
	var declared string
	switch t.Kind {
	case SQLTypeUUID:
		declared = "UUID"
	case SQLTypeDate:
		declared = "DATE"
	case SQLTypeTimestamp:
		declared = "TIMESTAMP"
	case SQLTypeTimestamptz:
		declared = "TIMESTAMPTZ"
	}
	return volatileDefaultType{
		rowType:           rt,
		declaredType:      declared,
		hasTemporalBranch: t.RawDeclared == mixedTemporalTextTag,
	}, true
}

func validateToRegRoleArgsInDefault(e Expr) error {
	switch n := e.(type) {
	case nil:
		return nil
	case *FuncExpr:
		upper := strings.ToUpper(n.Name)
		if upper == "TO_REGROLE" || upper == "PG_CATALOG.TO_REGROLE" {
			if !toRegRoleArgIsTextOrNull(n.Args) {
				return fmt.Errorf("%w: to_regrole(text) requires a single text or NULL argument", ErrSyntax)
			}
		}
		for _, a := range n.Args {
			if err := validateToRegRoleArgsInDefault(a); err != nil {
				return err
			}
		}
	case *CastExpr:
		return validateToRegRoleArgsInDefault(n.Expr)
	case *UnaryExpr:
		return validateToRegRoleArgsInDefault(n.Child)
	case *BinaryExpr:
		if err := validateToRegRoleArgsInDefault(n.Left); err != nil {
			return err
		}
		return validateToRegRoleArgsInDefault(n.Right)
	case *CaseExpr:
		if err := validateToRegRoleArgsInDefault(n.Operand); err != nil {
			return err
		}
		for _, w := range n.Whens {
			if err := validateToRegRoleArgsInDefault(w.Cond); err != nil {
				return err
			}
			if err := validateToRegRoleArgsInDefault(w.Result); err != nil {
				return err
			}
		}
		return validateToRegRoleArgsInDefault(n.Else)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if err := validateToRegRoleArgsInDefault(el); err != nil {
				return err
			}
		}
	case *SubscriptExpr:
		if err := validateToRegRoleArgsInDefault(n.Target); err != nil {
			return err
		}
		return validateToRegRoleArgsInDefault(n.Index)
	case *InExpr:
		if err := validateToRegRoleArgsInDefault(n.Child); err != nil {
			return err
		}
		for _, item := range n.List {
			if err := validateToRegRoleArgsInDefault(item); err != nil {
				return err
			}
		}
	case *BetweenExpr:
		if err := validateToRegRoleArgsInDefault(n.Child); err != nil {
			return err
		}
		if err := validateToRegRoleArgsInDefault(n.Low); err != nil {
			return err
		}
		return validateToRegRoleArgsInDefault(n.High)
	case *LikeExpr:
		if err := validateToRegRoleArgsInDefault(n.Child); err != nil {
			return err
		}
		return validateToRegRoleArgsInDefault(n.Pattern)
	}
	return nil
}

func toRegRoleArgIsTextOrNull(args []Expr) bool {
	if len(args) != 1 || args[0] == nil {
		return false
	}
	if lit, ok := args[0].(*LiteralExpr); ok && lit.Val.IsNullOrMissing() {
		return true
	}
	if t, ok := inferVolatileDefaultType(args[0]); ok {
		return t.rowType == collections.RowColString
	}
	if !columnDefaultIsVolatile(args[0]) && !exprNeedsSession(true, args[0]) {
		if v, err := evalDMLExpr(args[0], nil); err == nil {
			return v.IsNullOrMissing() || v.Kind == query.KindString
		}
	}
	return false
}

func inferVolatileDefaultRowType(e Expr) (collections.RowColumnType, bool) {
	inferred, ok := inferVolatileDefaultType(e)
	if !ok {
		return "", false
	}
	return inferred.rowType, true
}

func isTemporalLogicalType(declared string) bool {
	switch declared {
	case "DATE", "TIMESTAMP", "TIMESTAMPTZ":
		return true
	}
	return false
}

func volatileDefaultExprCompatible(inferred volatileDefaultType, target collections.RowColumnDef) bool {
	if isTemporalDeclaredType(target) {
		return isTemporalLogicalType(inferred.declaredType)
	}
	if isUUIDDeclaredType(target.DeclaredType) && (isTemporalLogicalType(inferred.declaredType) || inferred.hasTemporalBranch) {
		return false
	}
	if target.Type == collections.RowColJSON && target.ArrayElementType == "" && inferred.rowType == collections.RowColString {
		return false
	}
	return volatileDefaultTypeCompatible(inferred.rowType, target)
}

func volatileDefaultTypeCompatible(inferred collections.RowColumnType, target collections.RowColumnDef) bool {
	if inferred == target.Type {
		return true
	}
	if inferred == collections.RowColInt64 && (target.Type == collections.RowColUint64 || target.Type == collections.RowColFloat64) {
		return true
	}
	if inferred == collections.RowColUint64 && target.Type == collections.RowColFloat64 {
		return true
	}
	if target.Type == collections.RowColJSON && target.ArrayElementType == "" {
		switch inferred {
		case collections.RowColInt64, collections.RowColUint64, collections.RowColFloat64, collections.RowColBool:
			return true
		}
	}
	return false
}

func hasDeferredDefaultOps(ops []compiledUpdateOp) bool {
	for i := range ops {
		if ops[i].DefaultCol != nil {
			return true
		}
	}
	return false
}

func hasVolatileDefaultOps(ops []compiledUpdateOp) bool {
	for i := range ops {
		if ops[i].DefaultCol != nil && ops[i].DefaultVolatile {
			return true
		}
	}
	return false
}

func defaultRowValueToUpdateQueryValue(col collections.RowColumnDef, rv collections.RowValue) query.Value {
	if col.Type == collections.RowColJSON && col.ArrayElementType == "" && !rv.IsNull {
		if len(rv.Bytes) > 0 {
			return query.StringValue(string(rv.Bytes))
		}
		return query.StringValue(rv.String)
	}
	return rowValueToQueryValue(col, rv)
}

func materializeDeferredDefaultOps(ctx context.Context, mgr *collections.CollectionManager, table string, ops []compiledUpdateOp) ([]compiledUpdateOp, error) {
	if !hasDeferredDefaultOps(ops) {
		return ops, nil
	}
	out := make([]compiledUpdateOp, len(ops))
	copy(out, ops)
	for i := range out {
		if out[i].DefaultCol == nil {
			continue
		}
		sc := *out[i].DefaultCol
		rv, err := evalColumnDefaultRowValue(ctx, sc, mgr)
		if err != nil {
			return nil, err
		}
		out[i].Val = defaultRowValueToUpdateQueryValue(sc, rv)
		out[i].DefaultCol = nil
	}
	if err := validateUpdateOpsEnumColumns(ctx, mgr, table, out); err != nil {
		return nil, err
	}
	for _, op := range out {
		if op.Kind == updateOpSet && op.RowCol != nil {
			if _, err := buildTemplateV1PatchForRowColumn(op); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

func validateAlterColumnDefault(ctx context.Context, col collections.RowColumnDef, mgr *collections.CollectionManager, targetUT *persistedUserType) error {
	col = resolveColumnDefaultDomainType(col, targetUT)
	targetType := rowDeclaredSQLType(col)
	if targetType == "" {
		targetType = string(col.Type)
	}
	expr, err := parseColumnDefaultExpr(col.DefaultExpr)
	if err != nil {
		return fmt.Errorf("treedb/sql: default for column %q is incompatible with new type %s (use DROP DEFAULT first): %w", col.Name, targetType, err)
	}
	valCol := col
	valCol.Nullable = true
	if err := validateColumnDefaultExprASTWithMgr(valCol, expr, mgr); err != nil {
		return fmt.Errorf("treedb/sql: default for column %q is incompatible with new type %s (use DROP DEFAULT first): %w", col.Name, targetType, err)
	}
	if columnDefaultIsVolatile(expr) {
		inferred, ok := inferVolatileDefaultType(expr)
		if !ok {
			return fmt.Errorf("treedb/sql: volatile default for column %q cannot be statically validated against new type %s (use DROP DEFAULT first)", col.Name, targetType)
		}
		if !volatileDefaultExprCompatible(inferred, valCol) {
			return fmt.Errorf("treedb/sql: default for column %q produces %s which is incompatible with new type %s (use DROP DEFAULT first)", col.Name, inferred, targetType)
		}
		if targetUT != nil {
			return fmt.Errorf("treedb/sql: volatile default for column %q cannot be statically validated against new type %s (use DROP DEFAULT first)", col.Name, targetUT.Name)
		}
		return nil
	}
	rv, err := evalColumnDefaultExpr(ctx, valCol, expr, mgr)
	if err != nil {
		return fmt.Errorf("treedb/sql: default for column %q is incompatible with new type %s (use DROP DEFAULT first): %w", col.Name, targetType, err)
	}
	if targetUT != nil {
		if targetUT.Kind == UserTypeDomain {
			if _, err := coerceRowValueForDomainContext(ctx, targetUT, col, rv); err != nil {
				return fmt.Errorf("treedb/sql: default for column %q is incompatible with new domain %s (use DROP DEFAULT first): %w", col.Name, targetUT.Name, err)
			}
		} else if err := validateRowValueForEnumContext(ctx, targetUT, rv); err != nil {
			return fmt.Errorf("treedb/sql: default for column %q is incompatible with new enum %s (use DROP DEFAULT first): %w", col.Name, targetUT.Name, err)
		}
	}
	return nil
}

func parseTemporalDeclaredPrecision(declared string) (prec int, hasPrec bool) {
	declared = strings.ToUpper(strings.TrimSpace(declared))
	_, rest, ok := strings.Cut(declared, "(")
	if !ok {
		return 6, false
	}
	numStr, _, ok := strings.Cut(rest, ")")
	if !ok {
		return 6, false
	}
	p, err := strconv.Atoi(strings.TrimSpace(numStr))
	if err != nil || p < 0 {
		return 6, false
	}
	if p > 6 {
		p = 6
	}
	return p, true
}

func formatColumnDefaultTimestamp(t time.Time, sc collections.RowColumnDef) string {
	declared := strings.ToUpper(strings.TrimSpace(sc.DeclaredType))
	if declared == "DATE" {
		return t.Format("2006-01-02")
	}
	withTZ := columnDefaultNowWithTZ(sc)
	if prec, hasPrec := parseTemporalDeclaredPrecision(declared); hasPrec && prec < 6 {
		unit := time.Microsecond
		for i := 0; i < 6-prec; i++ {
			unit *= 10
		}
		t = t.Round(unit)
	}
	return query.FormatPGTimestampW7(t, withTZ)
}

func formatColumnDefaultCurrentDate(t time.Time, sc collections.RowColumnDef) string {
	declared := strings.ToUpper(strings.TrimSpace(sc.DeclaredType))
	if declared == "TIMESTAMP" || strings.HasPrefix(declared, "TIMESTAMP(") ||
		declared == "TIMESTAMPTZ" || strings.HasPrefix(declared, "TIMESTAMPTZ(") {
		midnight := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, t.Location())
		return formatColumnDefaultTimestamp(midnight, sc)
	}
	return t.Format("2006-01-02")
}

func resolveColumnDefaultTemporalExpr(ctx context.Context, sc collections.RowColumnDef, e Expr) (Expr, error) {
	if e == nil {
		return nil, nil
	}
	if isNowOrCurrentTimestampExpr(e) {
		t, err := columnDefaultTimestampTime(ctx)
		if err != nil {
			return nil, err
		}
		return &CastExpr{
			TargetType: "TIMESTAMPTZ",
			Expr:       &LiteralExpr{Val: query.StringValue(query.FormatPGTimestampW7(t, true))},
		}, nil
	}
	if isCurrentDateExpr(e) {
		t, err := columnDefaultTimestampTime(ctx)
		if err != nil {
			return nil, err
		}
		return &CastExpr{
			TargetType: "DATE",
			Expr:       &LiteralExpr{Val: query.StringValue(t.Format("2006-01-02"))},
		}, nil
	}
	switch n := e.(type) {
	case *BinaryExpr:
		left, err := resolveColumnDefaultTemporalExpr(ctx, sc, n.Left)
		if err != nil {
			return nil, err
		}
		right, err := resolveColumnDefaultTemporalExpr(ctx, sc, n.Right)
		if err != nil {
			return nil, err
		}
		if left == n.Left && right == n.Right {
			return n, nil
		}
		cp := *n
		cp.Left = left
		cp.Right = right
		return &cp, nil
	case *UnaryExpr:
		child, err := resolveColumnDefaultTemporalExpr(ctx, sc, n.Child)
		if err != nil {
			return nil, err
		}
		if child == n.Child {
			return n, nil
		}
		cp := *n
		cp.Child = child
		return &cp, nil
	case *InExpr:
		child, err := resolveColumnDefaultTemporalExpr(ctx, sc, n.Child)
		if err != nil {
			return nil, err
		}
		changed := child != n.Child
		list := make([]Expr, len(n.List))
		for i, item := range n.List {
			r, err := resolveColumnDefaultTemporalExpr(ctx, sc, item)
			if err != nil {
				return nil, err
			}
			if r != item {
				changed = true
			}
			list[i] = r
		}
		if !changed {
			return n, nil
		}
		cp := *n
		cp.Child = child
		cp.List = list
		return &cp, nil
	case *BetweenExpr:
		child, err := resolveColumnDefaultTemporalExpr(ctx, sc, n.Child)
		if err != nil {
			return nil, err
		}
		low, err := resolveColumnDefaultTemporalExpr(ctx, sc, n.Low)
		if err != nil {
			return nil, err
		}
		high, err := resolveColumnDefaultTemporalExpr(ctx, sc, n.High)
		if err != nil {
			return nil, err
		}
		if child == n.Child && low == n.Low && high == n.High {
			return n, nil
		}
		cp := *n
		cp.Child = child
		cp.Low = low
		cp.High = high
		return &cp, nil
	case *LikeExpr:
		child, err := resolveColumnDefaultTemporalExpr(ctx, sc, n.Child)
		if err != nil {
			return nil, err
		}
		pat, err := resolveColumnDefaultTemporalExpr(ctx, sc, n.Pattern)
		if err != nil {
			return nil, err
		}
		if child == n.Child && pat == n.Pattern {
			return n, nil
		}
		cp := *n
		cp.Child = child
		cp.Pattern = pat
		return &cp, nil
	case *JSONPathExpr:
		target, err := resolveColumnDefaultTemporalExpr(ctx, sc, n.Target)
		if err != nil {
			return nil, err
		}
		if target == n.Target {
			return n, nil
		}
		cp := *n
		cp.Target = target
		return &cp, nil
	case *FuncExpr:
		changed := false
		args := make([]Expr, len(n.Args))
		for i, arg := range n.Args {
			r, err := resolveColumnDefaultTemporalExpr(ctx, sc, arg)
			if err != nil {
				return nil, err
			}
			if r != arg {
				changed = true
			}
			args[i] = r
		}
		if !changed {
			return n, nil
		}
		cp := *n
		cp.Args = args
		return &cp, nil
	case *CastExpr:
		inner, err := resolveColumnDefaultTemporalExpr(ctx, sc, n.Expr)
		if err != nil {
			return nil, err
		}
		if castCol, ok := temporalCastColumnDef(n.TargetType, sc.Name); ok && !columnDefaultIsVolatile(inner) {
			if lit, isLit := inner.(*LiteralExpr); isLit && lit.Val.Kind == query.KindString {
				rv, err := coerceColumnDefaultTemporalRowValue(ctx, castCol, collections.RowString(string(lit.Val.Bytes)), defaultExprPreservesLiteralWallClock(n.Expr))
				if err != nil {
					return nil, err
				}
				return &LiteralExpr{Val: query.StringValue(rv.String)}, nil
			}
			if columnDefaultUsesStatementClock(n.Expr) {
				v, err := evalDMLExprContext(ctx, inner, nil, nil)
				if err != nil {
					return nil, err
				}
				if v.IsNullOrMissing() {
					return &LiteralExpr{Val: query.NullValue()}, nil
				}
				if v.Kind == query.KindString {
					rv, err := coerceColumnDefaultTemporalRowValue(ctx, castCol, collections.RowString(string(v.Bytes)), defaultExprPreservesLiteralWallClock(n.Expr))
					if err != nil {
						return nil, err
					}
					return &LiteralExpr{Val: query.StringValue(rv.String)}, nil
				}
			}
		}
		if inner == n.Expr {
			return n, nil
		}
		cp := *n
		cp.Expr = inner
		return &cp, nil
	case *ArrayExpr:
		changed := false
		elems := make([]Expr, len(n.Elements))
		for i, el := range n.Elements {
			r, err := resolveColumnDefaultTemporalExpr(ctx, sc, el)
			if err != nil {
				return nil, err
			}
			if r != el {
				changed = true
			}
			elems[i] = r
		}
		if !changed {
			return n, nil
		}
		cp := *n
		cp.Elements = elems
		return &cp, nil
	case *SubscriptExpr:
		target, err := resolveColumnDefaultTemporalExpr(ctx, sc, n.Target)
		if err != nil {
			return nil, err
		}
		idx, err := resolveColumnDefaultTemporalExpr(ctx, sc, n.Index)
		if err != nil {
			return nil, err
		}
		if target == n.Target && idx == n.Index {
			return n, nil
		}
		cp := *n
		cp.Target = target
		cp.Index = idx
		return &cp, nil
	case *CaseExpr:
		operand, err := resolveColumnDefaultTemporalExpr(ctx, sc, n.Operand)
		if err != nil {
			return nil, err
		}
		changed := operand != n.Operand
		whens := make([]CaseWhen, len(n.Whens))
		for i, w := range n.Whens {
			cond, err := resolveColumnDefaultTemporalExpr(ctx, sc, w.Cond)
			if err != nil {
				return nil, err
			}
			res, err := resolveColumnDefaultTemporalExpr(ctx, sc, w.Result)
			if err != nil {
				return nil, err
			}
			if cond != w.Cond || res != w.Result {
				changed = true
			}
			whens[i] = CaseWhen{Cond: cond, Result: res}
		}
		elseExpr, err := resolveColumnDefaultTemporalExpr(ctx, sc, n.Else)
		if err != nil {
			return nil, err
		}
		if elseExpr != n.Else {
			changed = true
		}
		if !changed {
			return n, nil
		}
		cp := *n
		cp.Operand = operand
		cp.Whens = whens
		cp.Else = elseExpr
		return &cp, nil
	default:
		return e, nil
	}
}

func splitCastTargetTypeModifier(targetType string) (base, precSuffix string) {
	t := strings.ToUpper(strings.TrimSpace(targetType))
	if lp := strings.IndexByte(t, '('); lp >= 0 {
		if rp := strings.IndexByte(t[lp+1:], ')'); rp >= 0 {
			rp += lp + 1
			precSuffix = "(" + strings.TrimSpace(t[lp+1:rp]) + ")"
			base = strings.Join(strings.Fields(t[:lp]+" "+t[rp+1:]), " ")
			return base, precSuffix
		}
		return strings.TrimSpace(t[:lp]), ""
	}
	return strings.Join(strings.Fields(t), " "), ""
}

func temporalCastColumnDef(targetType, colName string) (collections.RowColumnDef, bool) {
	base, precSuffix := splitCastTargetTypeModifier(targetType)
	var declared string
	switch base {
	case "DATE":
		declared = "DATE"
	case "TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE":
		declared = "TIMESTAMP" + precSuffix
	case "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE":
		declared = "TIMESTAMPTZ" + precSuffix
	default:
		return collections.RowColumnDef{}, false
	}
	return collections.RowColumnDef{
		Name:         colName,
		Type:         collections.RowColString,
		DeclaredType: declared,
	}, true
}

func isTemporalDeclaredType(sc collections.RowColumnDef) bool {
	if sc.Type != collections.RowColString {
		return false
	}
	d := strings.ToUpper(strings.TrimSpace(sc.DeclaredType))
	return d == "DATE" ||
		d == "TIMESTAMP" || strings.HasPrefix(d, "TIMESTAMP(") ||
		d == "TIMESTAMPTZ" || strings.HasPrefix(d, "TIMESTAMPTZ(")
}

func defaultExprPreservesLiteralWallClock(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *LiteralExpr:
		return n.Val.Kind == query.KindString
	case *CastExpr:
		base, _ := splitCastTargetTypeModifier(n.TargetType)
		switch base {
		case "TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE", "DATE", "TEXT", "VARCHAR", "CHARACTER VARYING", "CHAR", "CHARACTER":
			return defaultExprPreservesLiteralWallClock(n.Expr)
		}
		return false
	default:
		return false
	}
}

func coerceColumnDefaultTemporalRowValue(ctx context.Context, sc collections.RowColumnDef, rv collections.RowValue, preserveLiteralWallClock bool) (collections.RowValue, error) {
	if rv.IsNull || !isTemporalDeclaredType(sc) {
		return rv, nil
	}
	t, hasTZ, ok := query.ParsePGTimestampW7(rv.String)
	if !ok {
		return collections.RowValue{}, fmt.Errorf("treedb/sql: invalid %s DEFAULT value %q for column %q", strings.ToUpper(strings.TrimSpace(sc.DeclaredType)), rv.String, sc.Name)
	}
	declared := strings.ToUpper(strings.TrimSpace(sc.DeclaredType))
	if declared == "DATE" {
		if hasTZ && !preserveLiteralWallClock {
			loc, err := columnDefaultLocation(ctx)
			if err != nil {
				return collections.RowValue{}, err
			}
			t = t.In(loc)
		}
		return collections.RowString(t.Format("2006-01-02")), nil
	}
	isWithTZ := columnDefaultNowWithTZ(sc)
	if isWithTZ {
		loc, err := columnDefaultLocation(ctx)
		if err != nil {
			return collections.RowValue{}, err
		}
		if hasTZ {
			t = t.In(loc)
		} else {
			t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), loc)
		}
	} else if hasTZ && !preserveLiteralWallClock {
		loc, err := columnDefaultLocation(ctx)
		if err != nil {
			return collections.RowValue{}, err
		}
		t = t.In(loc)
	}
	return collections.RowString(formatColumnDefaultTimestamp(t, sc)), nil
}

func evalColumnDefaultRowValue(ctx context.Context, sc collections.RowColumnDef, mgr *collections.CollectionManager) (collections.RowValue, error) {
	expr, err := parseColumnDefaultExprCached(sc.DefaultExpr)
	if err != nil {
		return collections.RowValue{}, err
	}
	if err := validateColumnDefaultExprASTWithMgr(sc, expr, mgr); err != nil {
		return collections.RowValue{}, err
	}
	return evalColumnDefaultExpr(ctx, sc, expr, mgr)
}

func evalColumnDefaultExpr(ctx context.Context, sc collections.RowColumnDef, expr Expr, mgr *collections.CollectionManager) (collections.RowValue, error) {
	if isNowOrCurrentTimestampExpr(expr) {
		if isUUIDDeclaredType(sc.DeclaredType) {
			return collections.RowValue{}, &SQLStateError{
				Code:    sqlStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type uuid: default timestamp on column %q", sc.Name),
			}
		}
		t, err := columnDefaultTimestampTime(ctx)
		if err != nil {
			return collections.RowValue{}, err
		}
		return collections.RowString(formatColumnDefaultTimestamp(t, sc)), nil
	}
	if isCurrentDateExpr(expr) {
		if isUUIDDeclaredType(sc.DeclaredType) {
			return collections.RowValue{}, &SQLStateError{
				Code:    sqlStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type uuid: default date on column %q", sc.Name),
			}
		}
		t, err := columnDefaultTimestampTime(ctx)
		if err != nil {
			return collections.RowValue{}, err
		}
		return collections.RowString(formatColumnDefaultCurrentDate(t, sc)), nil
	}
	resolved, err := resolveColumnDefaultTemporalExpr(ctx, sc, expr)
	if err != nil {
		return collections.RowValue{}, err
	}
	rv, err := evalExprToRowValueContext(ctx, resolved, nil, sc, mgr)
	if err != nil {
		return collections.RowValue{}, err
	}
	if sc.Type == collections.RowColString && !rv.IsNull && isUUIDDeclaredType(sc.DeclaredType) {
		norm, ok := query.NormalizeUUID(rv.String)
		if !ok {
			return collections.RowValue{}, &SQLStateError{
				Code:    sqlStateInvalidTextRepr,
				Message: fmt.Sprintf("invalid input syntax for type uuid: %q", rv.String),
			}
		}
		rv.String = norm
	}
	return coerceColumnDefaultTemporalRowValue(ctx, sc, rv, defaultExprPreservesLiteralWallClock(expr))
}

func columnDefaultUsesStatementClock(e Expr) bool {
	if e == nil {
		return false
	}
	if isNowOrCurrentTimestampExpr(e) || isCurrentDateExpr(e) {
		return true
	}
	switch n := e.(type) {
	case *FuncExpr:
		for _, arg := range n.Args {
			if columnDefaultUsesStatementClock(arg) {
				return true
			}
		}
	case *BinaryExpr:
		return columnDefaultUsesStatementClock(n.Left) || columnDefaultUsesStatementClock(n.Right)
	case *UnaryExpr:
		return columnDefaultUsesStatementClock(n.Child)
	case *InExpr:
		if columnDefaultUsesStatementClock(n.Child) {
			return true
		}
		for _, item := range n.List {
			if columnDefaultUsesStatementClock(item) {
				return true
			}
		}
	case *BetweenExpr:
		return columnDefaultUsesStatementClock(n.Child) || columnDefaultUsesStatementClock(n.Low) || columnDefaultUsesStatementClock(n.High)
	case *LikeExpr:
		return columnDefaultUsesStatementClock(n.Child) || columnDefaultUsesStatementClock(n.Pattern)
	case *CastExpr:
		return columnDefaultUsesStatementClock(n.Expr)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if columnDefaultUsesStatementClock(el) {
				return true
			}
		}
	case *SubscriptExpr:
		return columnDefaultUsesStatementClock(n.Target) || columnDefaultUsesStatementClock(n.Index)
	case *CaseExpr:
		if columnDefaultUsesStatementClock(n.Operand) || columnDefaultUsesStatementClock(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if columnDefaultUsesStatementClock(w.Cond) || columnDefaultUsesStatementClock(w.Result) {
				return true
			}
		}
	}
	return false
}

// HasInsertTemporalDefault reports whether stmt is an INSERT that leaves any
// column whose DEFAULT uses the statement clock (NOW, CURRENT_TIMESTAMP,
// CURRENT_DATE) omitted or explicitly assigned DEFAULT.
func HasInsertTemporalDefault(stmt Stmt, schema *collections.RowSchema) bool {
	if schema == nil {
		return false
	}
	ins, ok := stmt.(*InsertStmt)
	if !ok {
		return false
	}
	colPos := make(map[string]int, len(ins.Columns))
	for i, name := range ins.Columns {
		colPos[name] = i
	}
	for i, sc := range schema.Columns {
		if sc.DefaultExpr == "" || sc.GeneratedExpr != "" {
			continue
		}
		expr, err := parseColumnDefaultExprCached(sc.DefaultExpr)
		if err != nil || !columnDefaultUsesStatementClock(expr) {
			continue
		}
		if len(ins.Columns) == 0 {
			if ins.Select != nil {
				return true
			}
			for _, row := range ins.Rows {
				if i >= len(row) || isDefaultKeywordExpr(row[i]) {
					return true
				}
			}
			continue
		}
		idx, present := colPos[sc.Name]
		if !present {
			return true
		}
		for _, row := range ins.Rows {
			if idx < len(row) && isDefaultKeywordExpr(row[idx]) {
				return true
			}
		}
	}
	return false
}

// HasUpdateTemporalDefault reports whether stmt is an UPDATE that assigns
// DEFAULT to any column whose DEFAULT uses the statement clock (NOW,
// CURRENT_TIMESTAMP, CURRENT_DATE).
func HasUpdateTemporalDefault(stmt Stmt, schema *collections.RowSchema) bool {
	if schema == nil {
		return false
	}
	upd, ok := stmt.(*UpdateStmt)
	if !ok {
		return false
	}
	for _, a := range upd.Assignments {
		if !isDefaultKeywordExpr(a.Value) {
			continue
		}
		sc, ok := rowSchemaColumnByName(schema, a.Column)
		if !ok || sc.DefaultExpr == "" || sc.GeneratedExpr != "" {
			continue
		}
		expr, err := parseColumnDefaultExprCached(sc.DefaultExpr)
		if err == nil && columnDefaultUsesStatementClock(expr) {
			return true
		}
	}
	return false
}

func isNowOrCurrentTimestampExpr(expr Expr) bool {
	if isInsertCurrentTimestamp(expr) {
		return true
	}
	fn, ok := expr.(*FuncExpr)
	return ok && len(fn.Args) == 0 && (eqFoldASCII(fn.Name, "NOW") || eqFoldASCII(fn.Name, "CURRENT_TIMESTAMP"))
}

func resolveEffectiveDomainTemporalDeclaredType(ut *persistedUserType) string {
	for cur, depth := ut, 0; cur != nil && depth < maxDomainChainDepth; cur, depth = cur.resolvedParent, depth+1 {
		if cur.Kind != UserTypeDomain {
			return ""
		}
		if cur.resolvedParent != nil {
			continue
		}
		base, precSuffix := splitCastTargetTypeModifier(cur.BaseType)
		switch base {
		case "DATE":
			return "DATE"
		case "TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE":
			return "TIMESTAMP" + precSuffix
		case "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE":
			return "TIMESTAMPTZ" + precSuffix
		}
		st, stPrec := splitCastTargetTypeModifier(cur.StorageType)
		switch st {
		case "DATE":
			return "DATE"
		case "TIMESTAMP", "TIMESTAMP WITHOUT TIME ZONE":
			return "TIMESTAMP" + stPrec
		case "TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE":
			return "TIMESTAMPTZ" + stPrec
		}
		return ""
	}
	return ""
}

func resolveColumnDefaultDomainType(col collections.RowColumnDef, ut *persistedUserType) collections.RowColumnDef {
	if ut == nil || ut.Kind != UserTypeDomain || isTemporalDeclaredType(col) {
		return col
	}
	if decl := resolveEffectiveDomainTemporalDeclaredType(ut); decl != "" {
		col.DeclaredType = decl
	}
	return col
}

// collectDefaultCastTargetTypes returns the sorted, deduplicated canonical names
// of non-builtin cast target types referenced anywhere in defaultExpr.
func collectDefaultCastTargetTypes(defaultExpr string) ([]string, error) {
	if strings.TrimSpace(defaultExpr) == "" {
		return nil, nil
	}
	expr, err := parseColumnDefaultExprCached(defaultExpr)
	if err != nil {
		return nil, err
	}
	var seen map[string]struct{}
	var walk func(Expr)
	walk = func(e Expr) {
		if e == nil {
			return
		}
		switch n := e.(type) {
		case *CastExpr:
			if _, err := normalizeCastTargetType(n.TargetType); err != nil {
				if name := normalizeUserTypeName(n.TargetType); name != "" {
					if seen == nil {
						seen = make(map[string]struct{})
					}
					seen[name] = struct{}{}
				}
			}
			walk(n.Expr)
		case *BinaryExpr:
			walk(n.Left)
			walk(n.Right)
		case *UnaryExpr:
			walk(n.Child)
		case *InExpr:
			walk(n.Child)
			for _, item := range n.List {
				walk(item)
			}
		case *BetweenExpr:
			walk(n.Child)
			walk(n.Low)
			walk(n.High)
		case *LikeExpr:
			walk(n.Child)
			walk(n.Pattern)
		case *FuncExpr:
			for _, arg := range n.Args {
				walk(arg)
			}
		case *ArrayExpr:
			for _, el := range n.Elements {
				walk(el)
			}
		case *SubscriptExpr:
			walk(n.Target)
			walk(n.Index)
		case *CaseExpr:
			walk(n.Operand)
			for _, w := range n.Whens {
				walk(w.Cond)
				walk(w.Result)
			}
			walk(n.Else)
		}
	}
	walk(expr)
	if len(seen) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(seen))
	for name := range seen {
		out = append(out, name)
	}
	sort.Strings(out)
	return out, nil
}

func isCurrentDateExpr(expr Expr) bool {
	id, ok := expr.(*IdentExpr)
	return ok && len(id.Parts) == 1 && (len(id.quotedParts) == 0 || !id.quotedParts[0]) && eqFoldASCII(id.Parts[0], "CURRENT_DATE")
}
