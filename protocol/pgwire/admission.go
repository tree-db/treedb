package pgwire

import (
	"context"
	"math"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	tdbsql "treedb.dev/sql"
)

const (
	// smallHostPressureReclaimMaxGoMemLimitBytes gates post-query synchronous
	// GC + OS page scavenging strictly to servers with an explicit GOMEMLIMIT
	// <= 5 GiB (matching <= 10 GiB hosts at 50% auto-limit, as well as
	// explicitly low-capped instances). Servers with > 5 GiB GOMEMLIMIT or
	// unlimited GOMEMLIMIT never pay synchronous FreeOSMemory latency.
	smallHostPressureReclaimMaxGoMemLimitBytes int64 = 5 << 30
	// smallHostPressureReclaimHighWaterPct matches collections' 65%
	// GOMEMLIMIT pressure threshold for shedding cold cache entries.
	smallHostPressureReclaimHighWaterPct int64 = 65
	// smallHostPressureReclaimMinInterval throttles consecutive FreeOSMemory
	// calls so bursts of fast queries cannot thrash GC when resident memory
	// stays near the high-water mark.
	smallHostPressureReclaimMinInterval = 250 * time.Millisecond
)

// smallHostPressureReclaimer runs synchronous GC + OS page scavenging
// (debug.FreeOSMemory) on memory-constrained hosts after a heavy admitted
// query finishes and cold block-cache entries have been unlinked, before the
// admission slot wakes the next queued heavy query.
type smallHostPressureReclaimer struct {
	mu            sync.Mutex
	samples       [2]metrics.Sample
	hasReclaimed  bool
	lastReclaimAt time.Time
	minInterval   time.Duration

	memLimitFn    func() int64
	runtimeUsedFn func() (int64, bool)
	reclaimFn     func()
	nowFn         func() time.Time
}

func newSmallHostPressureReclaimer() *smallHostPressureReclaimer {
	return &smallHostPressureReclaimer{
		samples: [2]metrics.Sample{
			{Name: "/memory/classes/total:bytes"},
			{Name: "/memory/classes/heap/released:bytes"},
		},
		minInterval: smallHostPressureReclaimMinInterval,
	}
}

func (r *smallHostPressureReclaimer) currentMemLimit() int64 {
	if r.memLimitFn != nil {
		return r.memLimitFn()
	}
	return debug.SetMemoryLimit(-1)
}

func (r *smallHostPressureReclaimer) readRuntimeMemUsageLocked() (int64, bool) {
	if r.runtimeUsedFn != nil {
		return r.runtimeUsedFn()
	}
	metrics.Read(r.samples[:])
	if r.samples[0].Value.Kind() != metrics.KindUint64 ||
		r.samples[1].Value.Kind() != metrics.KindUint64 {
		return 0, false
	}
	total := r.samples[0].Value.Uint64()
	released := r.samples[1].Value.Uint64()
	var used uint64
	if total > released {
		used = total - released
	}
	if used > math.MaxInt64 {
		used = math.MaxInt64
	}
	return int64(used), true
}

func (r *smallHostPressureReclaimer) now() time.Time {
	if r.nowFn != nil {
		return r.nowFn()
	}
	return time.Now()
}

// maybeReclaim checks whether an explicit small-host GOMEMLIMIT (<= 5 GiB) is
// active and Go's runtime memory footprint exceeds 65% of that limit; if so
// (and outside the cooldown window), it runs runtime.GC() followed by
// debug.FreeOSMemory() so dead query heap, freshly evicted block-cache
// entries, and two-generation sync.Pool victim caches are all collected and
// returned to the OS before the next queued query starts.
func (r *smallHostPressureReclaimer) maybeReclaim() bool {
	if r == nil {
		return false
	}
	limit := r.currentMemLimit()
	if limit <= 0 || limit == math.MaxInt64 || limit > smallHostPressureReclaimMaxGoMemLimitBytes {
		return false
	}
	highWater := (limit/100)*smallHostPressureReclaimHighWaterPct +
		((limit%100)*smallHostPressureReclaimHighWaterPct)/100

	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.now()
	if r.hasReclaimed && r.minInterval > 0 && now.Sub(r.lastReclaimAt) < r.minInterval {
		return false
	}
	used, ok := r.readRuntimeMemUsageLocked()
	if !ok || used <= highWater {
		return false
	}
	if r.reclaimFn != nil {
		r.reclaimFn()
	} else {
		// Go's sync.Pool retains freshly Put entries in a victim cache across
		// one GC cycle; running runtime.GC() before debug.FreeOSMemory() (which
		// runs a second GC + scavenges spans) ensures freshly pooled query
		// scratch slabs are actually dropped and returned to the OS.
		runtime.GC()
		debug.FreeOSMemory()
	}
	r.lastReclaimAt = r.now()
	r.hasReclaimed = true
	return true
}

// queryAdmissionGate limits concurrently executing heavy queries in FIFO order
// while letting trivial healthcheck/session/transaction probes bypass the gate.
type queryAdmissionGate struct {
	sem               chan struct{}
	pressureReclaimer *smallHostPressureReclaimer
}

func newQueryAdmissionGate(limit int) *queryAdmissionGate {
	if limit <= 0 {
		return nil
	}
	g := &queryAdmissionGate{
		sem: make(chan struct{}, limit),
	}
	if limit <= 2 {
		g.pressureReclaimer = newSmallHostPressureReclaimer()
	}
	return g
}

func (g *queryAdmissionGate) reclaimSmallHostPressure() bool {
	if g == nil || g.pressureReclaimer == nil {
		return false
	}
	return g.pressureReclaimer.maybeReclaim()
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
