package sql

import (
	"database/sql/driver"
	"strconv"
	"strings"
	"unsafe"

	"treedb.dev/query"
)

const (
	maxAutoParamSQLLen             = 4096
	maxAutoParamLiterals           = 16
	maxAutoParamStringLen          = 256
	autoParamStackTplSize          = 512
	ephemeralLargeLiteralSQLMinLen = 256
)

var autoParamPlaceholders = [maxAutoParamLiterals]string{
	"$1", "$2", "$3", "$4", "$5", "$6", "$7", "$8",
	"$9", "$10", "$11", "$12", "$13", "$14", "$15", "$16",
}

type autoParamStmtKind uint8

const (
	autoParamStmtNone autoParamStmtKind = iota
	autoParamStmtSelect
	autoParamStmtUpdate
	autoParamStmtInsert
	autoParamStmtDelete
)

type autoParamPrevTok uint8

const (
	autoParamPrevOther autoParamPrevTok = iota
	autoParamPrevAllowLiteral
	autoParamPrevValue
	autoParamPrevDot
	autoParamPrevUnaryMinus
)

func isASCIIWhitespace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v'
}

func isASCIIDigit(c byte) bool {
	return c >= '0' && c <= '9'
}

func isASCIIIdentStart(c byte) bool {
	return isASCIIAlpha(c) || c == '_'
}

func isASCIIIdentChar(c byte) bool {
	return isASCIIAlpha(c) || isASCIIDigit(c) || c == '_'
}

func nextNonWSIsLParen(s string, pos int) bool {
	for pos < len(s) && isASCIIWhitespace(s[pos]) {
		pos++
	}
	return pos < len(s) && s[pos] == '('
}

// eqUpperASCII reports whether s equals upper (which must be uppercase ASCII)
// under ASCII case-folding without allocating.
func eqUpperASCII(s, upper string) bool {
	if len(s) != len(upper) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		if c != upper[i] {
			return false
		}
	}
	return true
}

func isAutoParamBailoutKeyword(word string, stmtKind autoParamStmtKind) bool {
	switch len(word) {
	case 2:
		return eqUpperASCII(word, "AT")
	case 4:
		return eqUpperASCII(word, "CAST") ||
			eqUpperASCII(word, "ZONE") ||
			eqUpperASCII(word, "CASE") ||
			eqUpperASCII(word, "OVER") ||
			eqUpperASCII(word, "DROP") ||
			eqUpperASCII(word, "COPY") ||
			eqUpperASCII(word, "WITH") ||
			eqUpperASCII(word, "WAIT") ||
			eqUpperASCII(word, "SKIP") ||
			eqUpperASCII(word, "LIKE") ||
			eqUpperASCII(word, "NULL")
	case 5:
		return eqUpperASCII(word, "ORDER") ||
			eqUpperASCII(word, "GROUP") ||
			eqUpperASCII(word, "LIMIT") ||
			eqUpperASCII(word, "FETCH") ||
			eqUpperASCII(word, "ARRAY") ||
			eqUpperASCII(word, "ALTER") ||
			eqUpperASCII(word, "UNION") ||
			eqUpperASCII(word, "ILIKE") ||
			eqUpperASCII(word, "MATCH")
	case 6:
		if eqUpperASCII(word, "VALUES") {
			return stmtKind != autoParamStmtInsert
		}
		return eqUpperASCII(word, "HAVING") ||
			eqUpperASCII(word, "OFFSET") ||
			eqUpperASCII(word, "WINDOW") ||
			eqUpperASCII(word, "CREATE") ||
			eqUpperASCII(word, "EXCEPT") ||
			eqUpperASCII(word, "NOWAIT") ||
			eqUpperASCII(word, "ESCAPE") ||
			eqUpperASCII(word, "FILTER") ||
			eqUpperASCII(word, "SELECT")
	case 7:
		return eqUpperASCII(word, "EXTRACT") ||
			eqUpperASCII(word, "PREPARE") ||
			eqUpperASCII(word, "EXECUTE") ||
			eqUpperASCII(word, "EXPLAIN") ||
			eqUpperASCII(word, "SIMILAR") ||
			eqUpperASCII(word, "COLLATE") ||
			eqUpperASCII(word, "DEFAULT") ||
			eqUpperASCII(word, "LATERAL")
	case 8:
		return eqUpperASCII(word, "INTERVAL") ||
			eqUpperASCII(word, "DISTINCT")
	case 9:
		return eqUpperASCII(word, "INTERSECT") ||
			eqUpperASCII(word, "RETURNING")
	case 10:
		return eqUpperASCII(word, "JSON_QUERY") ||
			eqUpperASCII(word, "JSON_VALUE") ||
			eqUpperASCII(word, "JSON_TABLE")
	case 11:
		return eqUpperASCII(word, "JSON_EXISTS")
	case 15:
		return eqUpperASCII(word, "VECTOR_DISTANCE") ||
			eqUpperASCII(word, "ARRAY_TO_STRING")
	default:
		return false
	}
}

func isAutoParamAllowLiteralKeyword(word string) bool {
	switch len(word) {
	case 2:
		return eqUpperASCII(word, "OR") || eqUpperASCII(word, "IS") || eqUpperASCII(word, "IN")
	case 3:
		return eqUpperASCII(word, "AND") || eqUpperASCII(word, "NOT")
	case 4:
		return eqUpperASCII(word, "THEN") || eqUpperASCII(word, "ELSE") || eqUpperASCII(word, "WHEN")
	case 5:
		return eqUpperASCII(word, "WHERE")
	case 7:
		return eqUpperASCII(word, "BETWEEN")
	default:
		return false
	}
}

// scanFloatToken advances past an unsigned float literal starting at pos,
// returning the end index and whether it is a well-formed float token.
func scanFloatToken(s string, pos int) (int, bool) {
	n := len(s)
	i := pos
	hasDigits := false
	for i < n && isASCIIDigit(s[i]) {
		hasDigits = true
		i++
	}
	if i < n && s[i] == '.' {
		i++
		for i < n && isASCIIDigit(s[i]) {
			hasDigits = true
			i++
		}
	}
	if !hasDigits {
		return pos, false
	}
	if i < n && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < n && (s[i] == '+' || s[i] == '-') {
			i++
		}
		expDigits := false
		for i < n && isASCIIDigit(s[i]) {
			expDigits = true
			i++
		}
		if !expDigits {
			return pos, false
		}
	}
	if i < n && (s[i] == '.' || isASCIIIdentChar(s[i]) || s[i] == '$') {
		return pos, false
	}
	return i, true
}

// normalizeSimpleSQLTemplate is a general, conservative, fail-closed,
// quote-aware single-pass SQL literal normalizer. It replaces scalar integer
// and short string literals in position-scoped value clauses (SELECT WHERE,
// UPDATE SET/WHERE, INSERT VALUES, DELETE WHERE) with $1..$16 placeholders and
// extracts their typed ParamValues into paramsBuf.
//
// Whenever any unsupported syntax, ambiguity, overflow, escape sequence, or
// bailout keyword is encountered (or zero literals are extracted), it returns
// ok = false so the caller falls back to the exact SQL parser with identical
// semantics and error messages.
func normalizeSimpleSQLTemplate(sqlStr string, tplBuf []byte, paramsBuf []ParamValue) (tpl []byte, params []ParamValue, ok bool) {
	tpl, params, ok, _ = normalizeSimpleSQLTemplateInfo(sqlStr, tplBuf, paramsBuf)
	return tpl, params, ok
}

func normalizeSimpleSQLTemplateInfo(sqlStr string, tplBuf []byte, paramsBuf []ParamValue) (tpl []byte, params []ParamValue, ok bool, tooManyLiterals bool) {
	n := len(sqlStr)
	if n == 0 || n > maxAutoParamSQLLen || !isTriviallySingleStatement(sqlStr) {
		return tplBuf[:0], paramsBuf[:0], false, false
	}

	i := 0
	for i < n && isASCIIWhitespace(sqlStr[i]) {
		i++
	}
	if i >= n || !isASCIIIdentStart(sqlStr[i]) {
		return tplBuf[:0], paramsBuf[:0], false, false
	}
	kwStart := i
	for i < n && isASCIIIdentChar(sqlStr[i]) {
		i++
	}
	firstWord := sqlStr[kwStart:i]
	var stmtKind autoParamStmtKind
	switch len(firstWord) {
	case 6:
		switch {
		case eqUpperASCII(firstWord, "SELECT"):
			stmtKind = autoParamStmtSelect
		case eqUpperASCII(firstWord, "UPDATE"):
			stmtKind = autoParamStmtUpdate
		case eqUpperASCII(firstWord, "INSERT"):
			stmtKind = autoParamStmtInsert
		case eqUpperASCII(firstWord, "DELETE"):
			stmtKind = autoParamStmtDelete
		default:
			return tplBuf[:0], paramsBuf[:0], false, false
		}
	default:
		return tplBuf[:0], paramsBuf[:0], false, false
	}

	tpl = tplBuf[:0]
	params = paramsBuf[:0]
	copyFrom := 0
	parenDepth := 0
	seenFrom := false
	seenSet := false
	seenValues := false
	inParamZone := false
	prevTok := autoParamPrevOther

	for i < n {
		c := sqlStr[i]

		if isASCIIWhitespace(c) {
			i++
			continue
		}

		// Single-quoted string literal.
		if c == '\'' {
			// Bail out on prefixed string literals (E'...', B'...', X'...', U&'...', etc.).
			if i > 0 && (isASCIIIdentChar(sqlStr[i-1]) || sqlStr[i-1] == '&') {
				goto bail
			}
			strStart := i + 1
			j := strStart
			for j < n && sqlStr[j] != '\'' {
				j++
			}
			if j >= n {
				// Unterminated string literal.
				goto bail
			}
			// Deterministic v1 rule: bail out on '' escaped single quotes so
			// exact parser handles unescaping without extra allocations.
			// Note: empty string literal '' has sqlStr[j] == '\'' at j == strStart
			// and sqlStr[j+1] != '\'' (or j+1 == n), so empty string is handled cleanly.
			if j+1 < n && sqlStr[j+1] == '\'' {
				goto bail
			}
			litEnd := j + 1
			if inParamZone {
				// Only parameterize strings in unambiguous value positions
				// (prevents turning typed literals like DATE '2025-01-01' or
				// adjacent string concatenation 'a' 'b' into invalid $1).
				if prevTok != autoParamPrevAllowLiteral {
					goto bail
				}
				if litEnd < n && (isASCIIIdentChar(sqlStr[litEnd]) || sqlStr[litEnd] == '$') {
					goto bail
				}
				rawStr := sqlStr[strStart:j]
				if len(params) >= maxAutoParamLiterals {
					tooManyLiterals = true
					goto bail
				}
				if len(rawStr) > maxAutoParamStringLen {
					goto bail
				}
				tpl = append(tpl, sqlStr[copyFrom:i]...)
				tpl = append(tpl, autoParamPlaceholders[len(params)]...)
				// query.StringValue copies rawStr into a fresh []byte so
				// ephemeral Simple Query buffer bytes are never retained.
				params = append(params, ParamValue{Val: query.StringValue(rawStr)})
				copyFrom = litEnd
			}
			prevTok = autoParamPrevValue
			i = litEnd
			continue
		}

		// Double-quoted identifier (copied verbatim, never treated as keyword).
		if c == '"' {
			j := i + 1
			for j < n {
				if sqlStr[j] == '"' {
					if j+1 < n && sqlStr[j+1] == '"' {
						j += 2
						continue
					}
					break
				}
				j++
			}
			if j >= n {
				goto bail
			}
			// Bail out on quoted function calls inside parameterized value clauses
			// (e.g., `"ov"(1)`) so overload resolution and literal-only function
			// arguments always see the exact original AST.
			if inParamZone && nextNonWSIsLParen(sqlStr, j+1) {
				goto bail
			}
			prevTok = autoParamPrevValue
			i = j + 1
			continue
		}

		// Unquoted identifier or keyword.
		if isASCIIIdentStart(c) {
			wordStart := i
			i++
			for i < n && isASCIIIdentChar(sqlStr[i]) {
				i++
			}
			word := sqlStr[wordStart:i]

			if isAutoParamBailoutKeyword(word, stmtKind) {
				goto bail
			}

			enteredParamZone := false
			if parenDepth == 0 && prevTok != autoParamPrevDot {
				switch stmtKind {
				case autoParamStmtSelect:
					switch len(word) {
					case 3:
						if eqUpperASCII(word, "FOR") {
							inParamZone = false
						}
					case 4:
						if eqUpperASCII(word, "FROM") {
							seenFrom = true
						}
					case 5:
						if seenFrom && eqUpperASCII(word, "WHERE") {
							inParamZone = true
							enteredParamZone = true
						}
					}
				case autoParamStmtUpdate:
					switch len(word) {
					case 3:
						if !seenSet && eqUpperASCII(word, "SET") {
							seenSet = true
							inParamZone = true
							enteredParamZone = true
						}
					case 4:
						if eqUpperASCII(word, "FROM") {
							inParamZone = false
						}
					case 5:
						if eqUpperASCII(word, "WHERE") {
							inParamZone = true
							enteredParamZone = true
						}
					}
				case autoParamStmtInsert:
					switch len(word) {
					case 2:
						if eqUpperASCII(word, "ON") {
							inParamZone = false
						}
					case 6:
						if !seenValues && eqUpperASCII(word, "VALUES") {
							seenValues = true
							inParamZone = true
							enteredParamZone = true
						}
					}
				case autoParamStmtDelete:
					if len(word) == 5 && eqUpperASCII(word, "WHERE") {
						inParamZone = true
						enteredParamZone = true
					}
				}
			}

			isAllowLitKw := enteredParamZone || (prevTok != autoParamPrevDot && isAutoParamAllowLiteralKeyword(word))
			// Bail out on any function call inside parameterized value clauses
			// (e.g., `ov(1)`, `public.ov(1)`, or unreserved-keyword functions
			// like `set(1)` / `values(1)` outside their clause-entry position)
			// while keeping reserved SQL keywords and clause-entry keywords
			// that legitimately precede '(' (`IN (1, 2)`, `AND (...)`,
			// `VALUES (1, 2)`, `SET (...)`, `WHERE (...)`, `NOT (...)`).
			if inParamZone && !isAllowLitKw && nextNonWSIsLParen(sqlStr, i) {
				goto bail
			}
			if isAllowLitKw {
				prevTok = autoParamPrevAllowLiteral
			} else {
				prevTok = autoParamPrevValue
			}
			continue
		}

		// Unsigned numeric literal.
		if isASCIIDigit(c) {
			dStart := i
			dEnd := i + 1
			for dEnd < n && isASCIIDigit(sqlStr[dEnd]) {
				dEnd++
			}
			if dEnd < n && (sqlStr[dEnd] == '.' || sqlStr[dEnd] == 'e' || sqlStr[dEnd] == 'E') {
				fEnd, valid := scanFloatToken(sqlStr, dStart)
				if !valid {
					goto bail
				}
				prevTok = autoParamPrevValue
				i = fEnd
				continue
			}
			if dEnd < n && (isASCIIIdentChar(sqlStr[dEnd]) || sqlStr[dEnd] == '$') {
				goto bail
			}
			if inParamZone {
				// Require unambiguous value position (also bails on unary `- 5`
				// with whitespace between '-' and digits so we never emit `- $1`).
				if prevTok != autoParamPrevAllowLiteral {
					goto bail
				}
				val, err := strconv.ParseInt(sqlStr[dStart:dEnd], 10, 64)
				if err != nil {
					goto bail
				}
				if len(params) >= maxAutoParamLiterals {
					tooManyLiterals = true
					goto bail
				}
				tpl = append(tpl, sqlStr[copyFrom:dStart]...)
				tpl = append(tpl, autoParamPlaceholders[len(params)]...)
				params = append(params, ParamValue{Val: query.Int64Value(val)})
				copyFrom = dEnd
			}
			prevTok = autoParamPrevValue
			i = dEnd
			continue
		}

		// Operators, punctuation, comments, and bailout tokens.
		switch c {
		case '(':
			parenDepth++
			prevTok = autoParamPrevAllowLiteral
			i++
		case ')':
			parenDepth--
			if parenDepth < 0 {
				goto bail
			}
			prevTok = autoParamPrevValue
			i++
		case '-':
			if i+1 < n {
				next := sqlStr[i+1]
				if next == '-' || next == '>' {
					// Line comment `--` or JSON path operator `->` / `->>`.
					goto bail
				}
				if inParamZone && prevTok == autoParamPrevAllowLiteral && isASCIIDigit(next) {
					// Unary minus immediately preceding a numeric literal.
					dStart := i + 1
					dEnd := dStart + 1
					for dEnd < n && isASCIIDigit(sqlStr[dEnd]) {
						dEnd++
					}
					if dEnd < n && (sqlStr[dEnd] == '.' || sqlStr[dEnd] == 'e' || sqlStr[dEnd] == 'E') {
						fEnd, valid := scanFloatToken(sqlStr, dStart)
						if !valid {
							goto bail
						}
						prevTok = autoParamPrevValue
						i = fEnd
						continue
					}
					if dEnd < n && (isASCIIIdentChar(sqlStr[dEnd]) || sqlStr[dEnd] == '$') {
						goto bail
					}
					// Fold -N into negative int64 ParamValue so PK fast paths
					// see bare *ParamExpr rather than UnaryExpr{OpNeg, ParamExpr}.
					// Overflow (including math.MinInt64 magnitude 9223372036854775808)
					// bails out cleanly to exact parser.
					val, err := strconv.ParseInt(sqlStr[dStart:dEnd], 10, 64)
					if err != nil {
						goto bail
					}
					if len(params) >= maxAutoParamLiterals {
						tooManyLiterals = true
						goto bail
					}
					tpl = append(tpl, sqlStr[copyFrom:i]...)
					tpl = append(tpl, autoParamPlaceholders[len(params)]...)
					params = append(params, ParamValue{Val: query.Int64Value(-val)})
					copyFrom = dEnd
					prevTok = autoParamPrevValue
					i = dEnd
					continue
				}
			}
			if prevTok == autoParamPrevUnaryMinus {
				goto bail
			}
			if prevTok == autoParamPrevAllowLiteral {
				prevTok = autoParamPrevUnaryMinus
			} else {
				// Binary subtraction (e.g., `balance - 17`).
				prevTok = autoParamPrevAllowLiteral
			}
			i++
		case '/':
			if i+1 < n && sqlStr[i+1] == '*' {
				// Block comment `/*`.
				goto bail
			}
			prevTok = autoParamPrevAllowLiteral
			i++
		case '#':
			if i+1 < n && (sqlStr[i+1] == '>' || sqlStr[i+1] == '-') {
				// JSON path / delete-path operators `#>`, `#>>`, `#-`.
				goto bail
			}
			prevTok = autoParamPrevAllowLiteral
			i++
		case '+':
			if prevTok == autoParamPrevUnaryMinus {
				goto bail
			}
			prevTok = autoParamPrevAllowLiteral
			i++
		case ',', '=', '<', '>', '!', '*', '%', '^', '&', '|', '~':
			prevTok = autoParamPrevAllowLiteral
			i++
		case '.':
			if i+1 < n && isASCIIDigit(sqlStr[i+1]) {
				fEnd, valid := scanFloatToken(sqlStr, i)
				if !valid {
					goto bail
				}
				prevTok = autoParamPrevValue
				i = fEnd
				continue
			}
			prevTok = autoParamPrevDot
			i++
		case ';':
			prevTok = autoParamPrevOther
			i++
		default:
			// Includes '$', '?', ':', '\\', '[', ']', non-ASCII bytes, etc.
			goto bail
		}
	}

	if parenDepth != 0 || len(params) == 0 {
		goto bail
	}
	if copyFrom < n {
		tpl = append(tpl, sqlStr[copyFrom:]...)
	}
	return tpl, params, true, false

bail:
	if len(params) > 0 {
		clear(params)
	}
	return tplBuf[:0], params[:0], false, tooManyLiterals
}

// parseAutoParameterizedWithCache attempts to normalize scalar literals in
// ephemeral into a parameterized template and look up / populate cache.
// On hit with integer parameters, this performs 0 heap allocations.
// On bailout or template parse error, it returns ok = false (clearing any
// temporary params written into paramsBuf) so the caller falls back to
// parseEphemeralWithCache with exact original semantics and error messages.
func parseAutoParameterizedWithCache(
	cache *ParseCache,
	ephemeral string,
	tplBuf []byte,
	paramsBuf []ParamValue,
) (Stmt, []ParamValue, bool) {
	stmt, params, ok, _ := parseAutoParameterizedWithCacheInfo(cache, ephemeral, tplBuf, paramsBuf)
	return stmt, params, ok
}

func parseAutoParameterizedWithCacheInfo(
	cache *ParseCache,
	ephemeral string,
	tplBuf []byte,
	paramsBuf []ParamValue,
) (Stmt, []ParamValue, bool, bool) {
	if cache == nil {
		cache = defaultParseCache
	}
	var stackTpl [autoParamStackTplSize]byte
	if cap(tplBuf) < len(ephemeral)+32 && len(ephemeral)+32 <= len(stackTpl) {
		tplBuf = stackTpl[:0]
	}
	tpl, params, ok, tooManyLiterals := normalizeSimpleSQLTemplateInfo(ephemeral, tplBuf, paramsBuf)
	if !ok || len(tpl) == 0 {
		clear(params)
		return nil, params[:0], false, tooManyLiterals
	}
	tplStr := unsafe.String(unsafe.SliceData(tpl), len(tpl))
	if stmt, hit := cache.Get(tplStr); hit {
		return stmt, params, true, false
	}
	ownedTpl := string(tpl)
	stmt, err := parseSQL(ownedTpl, true)
	if err != nil || stmtNumParams(stmt) != len(params) {
		clear(params)
		return nil, params[:0], false, false
	}
	cache.putOwned(ownedTpl, stmt)
	return stmt, params, true, false
}

// EphemeralParseLease holds a single-use parserLitArena attached to an
// ephemeral parsed Stmt returned by ParseEphemeralAutoParamWithArena.
// Callers must check Active() and defer Release() on an active lease so any
// SelectStmt.ephemeralArena pointer is cleared and the arena is returned to
// the freelist.
type EphemeralParseLease struct {
	sel   *SelectStmt
	arena *parserLitArena
}

// Active reports whether the lease holds an active parserLitArena.
func (l EphemeralParseLease) Active() bool { return l.arena != nil }

// Release detaches any SelectStmt.ephemeralArena pointer and returns the
// leased parserLitArena to the freelist. Release is idempotent and safe on a
// nil or inactive lease.
func (l *EphemeralParseLease) Release() {
	if l == nil || l.arena == nil {
		return
	}
	if l.sel != nil {
		l.sel.ephemeralArena = nil
		l.sel = nil
	}
	arena := l.arena
	l.arena = nil
	arena.release()
}

// ParseEphemeralAutoParamWithArena parses an ephemeral SQL string using this
// Connector's ParseCache with general literal auto-parameterization. On
// auto-parameterization bailout for large or many-literal SQL, it parses into
// a pooled parserLitArena and returns an active EphemeralParseLease (attaching
// sel.ephemeralArena for *SelectStmt) instead of polluting ParseCache.
// Callers must release an active lease once execution of the returned Stmt
// completes.
func (c *Connector) ParseEphemeralAutoParamWithArena(
	ephemeral string,
	tplBuf []byte,
	paramsBuf []ParamValue,
) (Stmt, []ParamValue, EphemeralParseLease, error) {
	cache := defaultParseCache
	if c != nil && c.cfg.parseCache != nil {
		cache = c.cfg.parseCache
	}
	stmt, params, ok, tooManyLiterals := parseAutoParameterizedWithCacheInfo(cache, ephemeral, tplBuf, paramsBuf)
	if ok {
		return stmt, params, EphemeralParseLease{}, nil
	}
	if cached, hit := cache.Get(ephemeral); hit {
		return cached, nil, EphemeralParseLease{}, nil
	}
	if len(ephemeral) > maxAutoParamSQLLen || (tooManyLiterals && len(ephemeral) >= ephemeralLargeLiteralSQLMinLen) {
		cloned := strings.Clone(ephemeral)
		arena := acquireParserLitArena()
		stmt, err := parseSQLWithLitArena(cloned, true, arena)
		if err != nil {
			arena.release()
			return nil, nil, EphemeralParseLease{}, err
		}
		switch s := stmt.(type) {
		case *SelectStmt:
			s.ephemeralArena = arena
			return stmt, nil, EphemeralParseLease{sel: s, arena: arena}, nil
		case *InsertStmt, *UpdateStmt, *DeleteStmt:
			return stmt, nil, EphemeralParseLease{arena: arena}, nil
		default:
			// Non-SELECT/non-DML statements (e.g. PREPARE, CREATE VIEW) may
			// retain AST nodes beyond this call, so leave the arena unpooled
			// for GC.
			return stmt, nil, EphemeralParseLease{}, nil
		}
	}
	cloned := strings.Clone(ephemeral)
	stmt, err := parseSQL(cloned, true)
	if err != nil {
		return nil, nil, EphemeralParseLease{}, err
	}
	cache.putOwned(cloned, stmt)
	return stmt, nil, EphemeralParseLease{}, nil
}

// ParseEphemeralAutoParam parses an ephemeral SQL string using this Connector's
// ParseCache with general literal auto-parameterization. When auto-parameterization
// applies, it returns the cached parameterized Stmt and extracted ParamValues
// written into paramsBuf (0 heap allocations on cache hit for integer literals).
// When auto-parameterization bails out, it falls back to ParseEphemeral and
// returns params = nil with exact original AST and error semantics.
func (c *Connector) ParseEphemeralAutoParam(
	ephemeral string,
	tplBuf []byte,
	paramsBuf []ParamValue,
) (Stmt, []ParamValue, error) {
	cache := defaultParseCache
	if c != nil && c.cfg.parseCache != nil {
		cache = c.cfg.parseCache
	}
	if stmt, params, ok := parseAutoParameterizedWithCache(cache, ephemeral, tplBuf, paramsBuf); ok {
		return stmt, params, nil
	}
	stmt, err := parseEphemeralWithCache(cache, ephemeral)
	return stmt, nil, err
}

func paramValuesToNamedValues(params []ParamValue) []driver.NamedValue {
	if len(params) == 0 {
		return nil
	}
	args := make([]driver.NamedValue, len(params))
	for i, p := range params {
		nv := driver.NamedValue{Ordinal: i + 1}
		if p.IsVec {
			nv.Value = p.Vec
		} else {
			switch p.Val.Kind {
			case query.KindNull, query.KindMissing:
				nv.Value = nil
			case query.KindBool:
				nv.Value = p.Val.Bool
			case query.KindInt64:
				nv.Value = p.Val.I64
			case query.KindUint64:
				nv.Value = p.Val.U64
			case query.KindFloat64:
				nv.Value = p.Val.F64
			case query.KindString:
				nv.Value = p.Val.AsString()
			case query.KindBytes:
				nv.Value = p.Val.Bytes
			default:
				nv.Value = p.Val.AsString()
			}
		}
		args[i] = nv
	}
	return args
}
