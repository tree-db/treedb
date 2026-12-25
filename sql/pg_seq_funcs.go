package sql

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"strings"
	"sync"

	"treedb.dev/collections"
	"treedb.dev/query"
)

// PostgreSQL sequence functions (nextval/setval/currval/lastval), random() and
// getdatabaseencoding().
//
// Sequence state is persisted in the reserved _treedb_sql_sequences collection
// (shared with SERIAL high-water marks, under a reserved pseudo-table key).
// The lowered expressions need the owning connection's CollectionManager and
// per-session "last value" state, but expression lowering has no connection
// handle; the connection-scoped session lookup callback is already threaded to
// every lowering site, so sequence operations are routed through it using a
// reserved key prefix (see seqSession.wrap). Values come back encoded as
// "v:<int64>" or "e:<message>".

const (
	seqLookupPrefix = "\x00pgseq\x00"
	// seqPseudoTable namespaces sequence records away from real table SERIAL rows.
	seqPseudoTable = "\x00pgseq"
)

// seqSession holds per-connection sequence state (currval/lastval).
type seqSession struct {
	mu      sync.Mutex
	mgr     *collections.CollectionManager
	last    map[string]int64
	lastSeq string
	hasLast bool
	base    func(string) (string, bool)
}

func newSeqSession(mgr *collections.CollectionManager) *seqSession {
	s := &seqSession{mgr: mgr, last: make(map[string]int64)}
	s.base = s.wrap(nil)
	return s
}

// ensureSeqSession lazily initializes c.seqSess for sequence functions.
func (c *sqlConn) ensureSeqSession() *seqSession {
	if c.seqSess == nil {
		var mgr *collections.CollectionManager
		if c.connector != nil {
			mgr = c.connector.mgr
		}
		c.seqSess = newSeqSession(mgr)
	}
	return c.seqSess
}

// withSeqSession attaches the connection's sequence-aware lookup to ctx.
func (c *sqlConn) withSeqSession(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	s := c.ensureSeqSession()
	prev := SessionParamLookupFromContext(ctx)
	lookup := s.base
	if prev != nil {
		lookup = s.wrap(prev)
	}
	return &catalogContext{Context: ctx, conn: c, lookup: lookup}
}

func (s *seqSession) wrap(prev func(string) (string, bool)) func(string) (string, bool) {
	return func(key string) (string, bool) {
		if !strings.HasPrefix(key, seqLookupPrefix) {
			if prev != nil {
				return prev(key)
			}
			return "", false
		}
		parts := strings.SplitN(key[len(seqLookupPrefix):], "\x00", 3)
		for len(parts) < 3 {
			parts = append(parts, "")
		}
		v, err := s.op(parts[0], parts[1], parts[2])
		if err != nil {
			return "e:" + err.Error(), true
		}
		return "v:" + strconv.FormatInt(v, 10), true
	}
}

// parseSeqName parses a (possibly schema-qualified, possibly quoted) sequence
// name. Unquoted parts fold to lower case; only the public schema is accepted.
func parseSeqName(v query.Value) (string, error) {
	if v.Kind != query.KindString {
		return "", fmt.Errorf("sequence name must be text, got %s", v.Kind)
	}
	raw := strings.TrimSpace(v.AsString())
	if raw == "" || strings.ContainsRune(raw, 0) {
		return "", fmt.Errorf("invalid sequence name %q", raw)
	}
	var parts []string
	for raw != "" {
		var part string
		if raw[0] == '"' {
			end := strings.IndexByte(raw[1:], '"')
			if end < 0 {
				return "", fmt.Errorf("invalid sequence name %q", v.AsString())
			}
			part, raw = raw[1:1+end], raw[2+end:]
		} else {
			end := strings.IndexByte(raw, '.')
			if end < 0 {
				end = len(raw)
			}
			part, raw = strings.ToLower(strings.TrimSpace(raw[:end])), raw[end:]
		}
		parts = append(parts, part)
		if raw == "" {
			break
		}
		if raw[0] != '.' || len(raw) == 1 {
			return "", fmt.Errorf("invalid sequence name %q", v.AsString())
		}
		raw = raw[1:]
	}
	if len(parts) > 2 || (len(parts) == 2 && parts[0] != "public") || parts[len(parts)-1] == "" {
		return "", fmt.Errorf("invalid sequence name %q", v.AsString())
	}
	return parts[len(parts)-1], nil
}

// op executes one sequence operation. arg carries "val" or "val\x00is_called"
// for setval.
//
// Named SQL sequences (nextval/setval) retain exact per-call persistence so
// TestPGSeq_PersistsAcrossReopen holds unchanged. Locking is sharded per
// (dbID, seqPseudoTable, name) via lockSerialSeqEntry so disk I/O never holds
// the package-global serialSeqMu shared with table SERIAL allocation.
func (s *seqSession) op(op, name, arg string) (int64, error) {
	switch op {
	case "lastval":
		s.mu.Lock()
		defer s.mu.Unlock()
		if !s.hasLast {
			return 0, fmt.Errorf("lastval is not yet defined in this session")
		}
		return s.last[s.lastSeq], nil
	case "currval":
		s.mu.Lock()
		defer s.mu.Unlock()
		v, ok := s.last[name]
		if !ok {
			return 0, fmt.Errorf("currval of sequence %q is not yet defined in this session", name)
		}
		return v, nil
	case "nextval":
		var dbID any
		if s.mgr != nil {
			dbID = s.mgr.BackendIdentity()
		}
		entry := lockSerialSeqEntry(serialSeqKey{dbID: dbID, table: seqPseudoTable, column: name})
		defer entry.mu.Unlock()
		cur, _, err := loadPersistedSerialValue(s.mgr, seqPseudoTable, name)
		if err != nil {
			return 0, err
		}
		if cur == math.MaxInt64 {
			return 0, fmt.Errorf("nextval: reached maximum value of sequence %q (%d)", name, int64(math.MaxInt64))
		}
		next := cur + 1
		if err := savePersistedSerialValue(s.mgr, seqPseudoTable, name, next); err != nil {
			return 0, err
		}
		s.mu.Lock()
		s.last[name], s.lastSeq, s.hasLast = next, name, true
		s.mu.Unlock()
		return next, nil
	case "setval":
		valStr, calledStr, _ := strings.Cut(arg, "\x00")
		val, err := strconv.ParseInt(valStr, 10, 64)
		if err != nil {
			return 0, err
		}
		called := calledStr != "f"
		stored := val
		if !called {
			if val == math.MinInt64 {
				return 0, fmt.Errorf("setval: value %d is out of bounds when is_called is false", val)
			}
			// Next nextval must return val itself; the record holds the last issued value.
			stored = val - 1
		}
		var dbID any
		if s.mgr != nil {
			dbID = s.mgr.BackendIdentity()
		}
		entry := lockSerialSeqEntry(serialSeqKey{dbID: dbID, table: seqPseudoTable, column: name})
		defer entry.mu.Unlock()
		if err := savePersistedSerialValue(s.mgr, seqPseudoTable, name, stored); err != nil {
			return 0, err
		}
		if called {
			s.mu.Lock()
			s.last[name] = val
			s.mu.Unlock()
		}
		return val, nil
	}
	return 0, fmt.Errorf("unknown sequence operation %q", op)
}

// lowerPGSeqFunc lowers sequence functions, random() and getdatabaseencoding().
func lowerPGSeqFunc(upper string, args []*query.Expr, lookup func(string) (string, bool)) (*query.Expr, bool, error) {
	need := func(lo, hi int) error {
		if len(args) < lo || len(args) > hi {
			return fmt.Errorf("%w: %s called with wrong number of arguments (%d)", ErrSyntax, upper, len(args))
		}
		return nil
	}
	switch upper {
	case "RANDOM":
		if err := need(0, 0); err != nil {
			return nil, true, err
		}
		return query.CallCustom(upper, func([]query.Value) (query.Value, error) {
			return query.Float64Value(rand.Float64()), nil
		}), true, nil
	case "GETDATABASEENCODING":
		if err := need(0, 0); err != nil {
			return nil, true, err
		}
		return query.CallCustom(upper, func([]query.Value) (query.Value, error) {
			return query.StringValue("UTF8"), nil
		}, args...), true, nil
	case "LASTVAL":
		if err := need(0, 0); err != nil {
			return nil, true, err
		}
		return query.CallCustom(upper, func([]query.Value) (query.Value, error) {
			return seqCall(lookup, "lastval", "", "")
		}), true, nil
	case "NEXTVAL", "CURRVAL":
		if err := need(1, 1); err != nil {
			return nil, true, err
		}
		op := strings.ToLower(upper)
		return query.CallCustom(upper, func(a []query.Value) (query.Value, error) {
			if a[0].IsNullOrMissing() {
				return query.NullValue(), nil
			}
			name, err := parseSeqName(a[0])
			if err != nil {
				return query.Value{}, err
			}
			return seqCall(lookup, op, name, "")
		}, args...), true, nil
	case "SETVAL":
		if err := need(2, 3); err != nil {
			return nil, true, err
		}
		return query.CallCustom(upper, func(a []query.Value) (query.Value, error) {
			for _, v := range a {
				if v.IsNullOrMissing() {
					return query.NullValue(), nil
				}
			}
			name, err := parseSeqName(a[0])
			if err != nil {
				return query.Value{}, err
			}
			val, err := pgCatalogArgAsInt64(a[1], "bigint")
			if err != nil {
				return query.Value{}, err
			}
			called := true
			if len(a) == 3 {
				if called, err = pgCatalogArgAsBool(a[2]); err != nil {
					return query.Value{}, err
				}
			}
			flag := "t"
			if !called {
				flag = "f"
			}
			return seqCall(lookup, "setval", name, strconv.FormatInt(val, 10)+"\x00"+flag)
		}, args...), true, nil
	}
	return nil, false, nil
}

func seqCall(lookup func(string) (string, bool), op, name, arg string) (query.Value, error) {
	if lookup == nil {
		return query.Value{}, fmt.Errorf("%s: sequences are unavailable in this context", op)
	}
	res, ok := lookup(seqLookupPrefix + op + "\x00" + name + "\x00" + arg)
	if !ok || len(res) < 2 {
		return query.Value{}, fmt.Errorf("%s: sequences are unavailable in this context", op)
	}
	if res[0] == 'e' {
		return query.Value{}, fmt.Errorf("%s", res[2:])
	}
	n, err := strconv.ParseInt(res[2:], 10, 64)
	if err != nil {
		return query.Value{}, err
	}
	return query.Int64Value(n), nil
}

// These expressions need the live connection. Catalog lookups can also
// re-enter a transaction, so they must run outside its locked Scan callback.
func exprCallsSeqFunc(e Expr) bool { return exprNeedsSession(false, e) }

func exprNeedsSession(includeCatalog bool, e Expr) bool {
	switch n := e.(type) {
	case nil:
		return false
	case *FuncExpr:
		upper := strings.ToUpper(n.Name)
		if includeCatalog && isPGAdvisoryLockFuncName(upper) {
			return true
		}
		switch upper {
		case "NEXTVAL", "CURRVAL", "LASTVAL", "SETVAL":
			return true
		case "PG_GET_VIEWDEF", "PG_CATALOG.PG_GET_VIEWDEF",
			"PG_GET_INDEXDEF", "PG_CATALOG.PG_GET_INDEXDEF",
			"TO_REGROLE", "PG_CATALOG.TO_REGROLE",
			"TO_REGCLASS", "PG_CATALOG.TO_REGCLASS",
			"TO_REGNAMESPACE", "PG_CATALOG.TO_REGNAMESPACE",
			"SET_CONFIG", "PG_CATALOG.SET_CONFIG":
			if includeCatalog {
				return true
			}
		}
		for _, a := range n.Args {
			if exprNeedsSession(includeCatalog, a) {
				return true
			}
		}
	case *BinaryExpr:
		return exprNeedsSession(includeCatalog, n.Left) || exprNeedsSession(includeCatalog, n.Right)
	case *UnaryExpr:
		return exprNeedsSession(includeCatalog, n.Child)
	case *BetweenExpr:
		return exprNeedsSession(includeCatalog, n.Child) || exprNeedsSession(includeCatalog, n.Low) || exprNeedsSession(includeCatalog, n.High)
	case *InExpr:
		if exprNeedsSession(includeCatalog, n.Child) {
			return true
		}
		for _, a := range n.List {
			if exprNeedsSession(includeCatalog, a) {
				return true
			}
		}
	case *LikeExpr:
		return exprNeedsSession(includeCatalog, n.Child) || exprNeedsSession(includeCatalog, n.Pattern)
	case *JSONPathExpr:
		return exprNeedsSession(includeCatalog, n.Target)
	case *CastExpr:
		return exprNeedsSession(includeCatalog, n.Expr)
	case *ArrayExpr:
		for _, a := range n.Elements {
			if exprNeedsSession(includeCatalog, a) {
				return true
			}
		}
	case *SubscriptExpr:
		return exprNeedsSession(includeCatalog, n.Target) || exprNeedsSession(includeCatalog, n.Index)
	case *CaseExpr:
		if exprNeedsSession(includeCatalog, n.Operand) || exprNeedsSession(includeCatalog, n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprNeedsSession(includeCatalog, w.Cond) || exprNeedsSession(includeCatalog, w.Result) {
				return true
			}
		}
	}
	return false
}

func selectNeedsSession(sel *SelectStmt) bool {
	for _, it := range sel.Select {
		if exprNeedsSession(true, it.Expr) {
			return true
		}
	}
	if exprNeedsSession(true, sel.Where) || exprNeedsSession(true, sel.Having) {
		return true
	}
	for _, g := range sel.GroupBy {
		if exprNeedsSession(true, g) {
			return true
		}
	}
	for _, o := range sel.OrderBy {
		if exprNeedsSession(true, o.Expr) {
			return true
		}
	}
	return false
}

func domainHasSessionCheck(ut *persistedUserType, lookup func(string) (*persistedUserType, bool), depth int) bool {
	if ut == nil || ut.Kind != UserTypeDomain || depth >= maxDomainChainDepth {
		return false
	}
	for _, chk := range ut.DomainChecks {
		if expr, err := parseDomainCheckExprCached(chk.ExprSQL); err == nil && exprNeedsSession(true, expr) {
			return true
		}
	}
	parent := ut.resolvedParent
	if parent == nil && lookup != nil {
		parent, _ = lookup(ut.BaseType)
	}
	return domainHasSessionCheck(parent, lookup, depth+1)
}

func exprHasSessionDomainCast(lookup func(string) (string, bool), e Expr) bool {
	if lookup == nil || e == nil {
		return false
	}
	switch n := e.(type) {
	case *CastExpr:
		if _, err := normalizeCastTargetType(n.TargetType); err != nil {
			if ut, ok := lookupUserTypeFromSession(lookup, n.TargetType); ok && domainHasSessionCheck(ut, func(name string) (*persistedUserType, bool) {
				return lookupUserTypeFromSession(lookup, name)
			}, 0) {
				return true
			}
		}
		return exprHasSessionDomainCast(lookup, n.Expr)
	case *FuncExpr:
		for _, a := range n.Args {
			if exprHasSessionDomainCast(lookup, a) {
				return true
			}
		}
		return false
	case *BinaryExpr:
		return exprHasSessionDomainCast(lookup, n.Left) || exprHasSessionDomainCast(lookup, n.Right)
	case *UnaryExpr:
		return exprHasSessionDomainCast(lookup, n.Child)
	case *BetweenExpr:
		return exprHasSessionDomainCast(lookup, n.Child) || exprHasSessionDomainCast(lookup, n.Low) || exprHasSessionDomainCast(lookup, n.High)
	case *InExpr:
		if exprHasSessionDomainCast(lookup, n.Child) {
			return true
		}
		for _, a := range n.List {
			if exprHasSessionDomainCast(lookup, a) {
				return true
			}
		}
		return false
	case *LikeExpr:
		return exprHasSessionDomainCast(lookup, n.Child) || exprHasSessionDomainCast(lookup, n.Pattern)
	case *JSONPathExpr:
		return exprHasSessionDomainCast(lookup, n.Target)
	case *ArrayExpr:
		for _, a := range n.Elements {
			if exprHasSessionDomainCast(lookup, a) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprHasSessionDomainCast(lookup, n.Target) || exprHasSessionDomainCast(lookup, n.Index)
	case *CaseExpr:
		if exprHasSessionDomainCast(lookup, n.Operand) || exprHasSessionDomainCast(lookup, n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprHasSessionDomainCast(lookup, w.Cond) || exprHasSessionDomainCast(lookup, w.Result) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func selectHasSessionDomainCast(lookup func(string) (string, bool), sel *SelectStmt) bool {
	if lookup == nil || sel == nil {
		return false
	}
	for _, it := range sel.Select {
		if exprHasSessionDomainCast(lookup, it.Expr) {
			return true
		}
	}
	if exprHasSessionDomainCast(lookup, sel.Where) || exprHasSessionDomainCast(lookup, sel.Having) {
		return true
	}
	for _, g := range sel.GroupBy {
		if exprHasSessionDomainCast(lookup, g) {
			return true
		}
	}
	for _, o := range sel.OrderBy {
		if exprHasSessionDomainCast(lookup, o.Expr) {
			return true
		}
	}
	return false
}
