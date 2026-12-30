package pgwire

import (
	"context"
	"strings"
	"sync/atomic"

	tdbsql "treedb.dev/sql"
)

// queryAdmissionGate limits concurrently executing heavy queries in FIFO order
// while letting trivial healthcheck/session/transaction probes bypass the gate.
type queryAdmissionGate struct {
	sem chan struct{}
}

func newQueryAdmissionGate(limit int) *queryAdmissionGate {
	if limit <= 0 {
		return nil
	}
	return &queryAdmissionGate{
		sem: make(chan struct{}, limit),
	}
}

func (g *queryAdmissionGate) makeRelease() func() {
	var released atomic.Bool
	return func() {
		if released.CompareAndSwap(false, true) {
			<-g.sem
		}
	}
}

// tryAcquire attempts to acquire an admission permit without blocking.
// It returns (release, nil, true) on immediate acquisition, (nil, ctx.Err(), false)
// if ctx is already canceled, or (nil, nil, false) if all permits are busy.
func (g *queryAdmissionGate) tryAcquire(ctx context.Context) (func(), error, bool) {
	if g == nil {
		return nil, nil, true
	}
	if ctx != nil {
		select {
		case <-ctx.Done():
			return nil, ctx.Err(), false
		default:
		}
	}
	select {
	case g.sem <- struct{}{}:
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				<-g.sem
				return nil, err, false
			}
		}
		return g.makeRelease(), nil, true
	default:
		return nil, nil, false
	}
}

func (g *queryAdmissionGate) acquireBlocking(ctx context.Context) (func(), error) {
	var done <-chan struct{}
	if ctx != nil {
		done = ctx.Done()
		select {
		case <-done:
			return nil, ctx.Err()
		default:
		}
	}
	select {
	case g.sem <- struct{}{}:
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				<-g.sem
				return nil, err
			}
		}
		return g.makeRelease(), nil
	case <-done:
		return nil, ctx.Err()
	}
}

func (g *queryAdmissionGate) acquire(ctx context.Context, sql string) (func(), error) {
	if g == nil || isLightweightAdmissionBypassSQL(sql) {
		return nil, nil
	}
	if rel, err, ok := g.tryAcquire(ctx); ok || err != nil {
		return rel, err
	}
	return g.acquireBlocking(ctx)
}

// isLightweightAdmissionBypassSQL conservatively reports whether sql is a
// trivial healthcheck, empty/comment-only, transaction-control, or session
// management statement that cannot perform table scans or heavy allocations and
// therefore must bypass the query concurrency admission gate.
func isLightweightAdmissionBypassSQL(sql string) bool {
	lex := tdbsql.NewLexer(sql)
	var tok tdbsql.Token
	for {
		tok = lex.Next()
		if tok.Kind == tdbsql.TokSemicolon {
			continue
		}
		break
	}
	if tok.Kind == tdbsql.TokEOF {
		return true
	}
	if tok.Kind == tdbsql.TokError || tok.Kind == tdbsql.TokQuotedIdent {
		return false
	}

	switch tok.Kind {
	case tdbsql.TokBegin,
		tdbsql.TokCommit,
		tdbsql.TokEnd,
		tdbsql.TokRollback,
		tdbsql.TokSet,
		tdbsql.TokShow:
		return isSingleStatementTail(&lex)

	case tdbsql.TokSelect:
		for {
			t := lex.Next()
			switch t.Kind {
			case tdbsql.TokEOF:
				return true
			case tdbsql.TokError:
				return false
			case tdbsql.TokSemicolon:
				return isTrailingSemicolonsOnly(&lex)
			case tdbsql.TokFrom,
				tdbsql.TokWith,
				tdbsql.TokSelect,
				tdbsql.TokValues,
				tdbsql.TokInto,
				tdbsql.TokUnnest:
				return false
			case tdbsql.TokIdent:
				if strings.EqualFold(t.Raw, "UNION") ||
					strings.EqualFold(t.Raw, "INTERSECT") ||
					strings.EqualFold(t.Raw, "EXCEPT") ||
					strings.EqualFold(t.Raw, "TABLE") ||
					strings.EqualFold(t.Raw, "GENERATE_SERIES") ||
					strings.EqualFold(t.Raw, "PG_SLEEP") {
					return false
				}
			}
		}

	case tdbsql.TokIdent:
		switch {
		case strings.EqualFold(tok.Raw, "ABORT"),
			strings.EqualFold(tok.Raw, "SAVEPOINT"),
			strings.EqualFold(tok.Raw, "RELEASE"),
			strings.EqualFold(tok.Raw, "RESET"),
			strings.EqualFold(tok.Raw, "DEALLOCATE"),
			strings.EqualFold(tok.Raw, "CLOSE"),
			strings.EqualFold(tok.Raw, "DISCARD"),
			strings.EqualFold(tok.Raw, "LISTEN"),
			strings.EqualFold(tok.Raw, "UNLISTEN"),
			strings.EqualFold(tok.Raw, "NOTIFY"):
			return isSingleStatementTail(&lex)
		case strings.EqualFold(tok.Raw, "START"):
			next := lex.Next()
			if next.Kind != tdbsql.TokIdent || !strings.EqualFold(next.Raw, "TRANSACTION") {
				return false
			}
			return isSingleStatementTail(&lex)
		}
	}
	return false
}

func isSingleStatementTail(lex *tdbsql.Lexer) bool {
	for {
		t := lex.Next()
		switch t.Kind {
		case tdbsql.TokEOF:
			return true
		case tdbsql.TokError:
			return false
		case tdbsql.TokSemicolon:
			return isTrailingSemicolonsOnly(lex)
		}
	}
}

func isTrailingSemicolonsOnly(lex *tdbsql.Lexer) bool {
	for {
		t := lex.Next()
		if t.Kind == tdbsql.TokSemicolon {
			continue
		}
		return t.Kind == tdbsql.TokEOF
	}
}
