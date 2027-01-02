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
	// smallHostPressureReclaimMaxGoMemLimitBytes marks small-host explicit
	// GOMEMLIMIT bounds (<= 5 GiB, matching <= 10 GiB hosts at 50% auto-limit)
	// that trigger synchronous GC + OS page scavenging at > 65% of GOMEMLIMIT.
	smallHostPressureReclaimMaxGoMemLimitBytes int64 = 5 << 30
	// smallHostPressureReclaimHighWaterPct matches collections' 65%
	// GOMEMLIMIT pressure threshold for shedding cold cache entries.
	smallHostPressureReclaimHighWaterPct int64 = 65
	// largeHostPressureReclaimHighWaterPct gates synchronous GC + OS page
	// scavenging on > 5 GiB hosts so normal hot-cache operation between 65% and
	// 75% only sheds cold block-cache entries without paying FreeOSMemory latency.
	largeHostPressureReclaimHighWaterPct int64 = 75
	// smallHostLiveHeapBackpressurePct / largeHostLiveHeapBackpressurePct pause
	// admitting additional concurrent heavy queries (while len(sem) > 0) when
	// live HeapInuse+StackInuse crosses the high-water fraction of GOMEMLIMIT.
	smallHostLiveHeapBackpressurePct int64 = 75
	largeHostLiveHeapBackpressurePct int64 = 80
	// largeHostHeapIdleReclaimPct triggers debug.FreeOSMemory() post-query on
	// > 5 GiB hosts when unscavenged HeapIdle-HeapReleased stays >= 25% of
	// GOMEMLIMIT even if total active memory dropped below 75%.
	largeHostHeapIdleReclaimPct int64 = 25
	// liveHeapBackpressureRecheckInterval bounds wait time while actively
	// parked on live-heap backpressure if GC frees memory mid-flight.
	liveHeapBackpressureRecheckInterval = 50 * time.Millisecond
	// liveHeapBackpressureReclaimBackoff avoids forcing synchronous
	// runtime.GC() + debug.FreeOSMemory() every 250ms while an active query
	// legitimately holds live heap above the high-water mark.
	liveHeapBackpressureReclaimBackoff = time.Second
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
	liveSamplesMu sync.Mutex
	samples       [2]metrics.Sample
	idleSample    [1]metrics.Sample
	liveSamples   [3]metrics.Sample
	hasReclaimed  bool
	lastReclaimAt time.Time
	minInterval   time.Duration

	memLimitFn    func() int64
	runtimeUsedFn func() (int64, bool)
	heapIdleFn    func() (int64, bool)
	liveHeapFn    func() (int64, bool)
	reclaimFn     func()
	freeOSOnlyFn  func()
	nowFn         func() time.Time
}

func newSmallHostPressureReclaimer() *smallHostPressureReclaimer {
	return &smallHostPressureReclaimer{
		samples: [2]metrics.Sample{
			{Name: "/memory/classes/total:bytes"},
			{Name: "/memory/classes/heap/released:bytes"},
		},
		idleSample: [1]metrics.Sample{
			{Name: "/memory/classes/heap/free:bytes"},
		},
		liveSamples: [3]metrics.Sample{
			{Name: "/memory/classes/heap/objects:bytes"},
			{Name: "/memory/classes/heap/unused:bytes"},
			{Name: "/memory/classes/heap/stacks:bytes"},
		},
		minInterval: smallHostPressureReclaimMinInterval,
	}
}

func (r *smallHostPressureReclaimer) readHeapIdleUnscavengedLocked() (int64, bool) {
	if r.heapIdleFn != nil {
		return r.heapIdleFn()
	}
	if r.runtimeUsedFn != nil {
		// Keep mocked runtimeUsedFn tests deterministic unless heapIdleFn is set.
		return 0, false
	}
	metrics.Read(r.idleSample[:])
	if r.idleSample[0].Value.Kind() != metrics.KindUint64 {
		return 0, false
	}
	v := r.idleSample[0].Value.Uint64()
	if v > math.MaxInt64 {
		v = math.MaxInt64
	}
	return int64(v), true
}

func (r *smallHostPressureReclaimer) readLiveHeapInuse() (int64, bool) {
	if r.liveHeapFn != nil {
		return r.liveHeapFn()
	}
	// Separate lock from r.mu so live-heap checks never stall behind a
	// synchronous runtime.GC() + debug.FreeOSMemory() cycle.
	r.liveSamplesMu.Lock()
	metrics.Read(r.liveSamples[:])
	ok := r.liveSamples[0].Value.Kind() == metrics.KindUint64 &&
		r.liveSamples[1].Value.Kind() == metrics.KindUint64 &&
		r.liveSamples[2].Value.Kind() == metrics.KindUint64
	var sum uint64
	if ok {
		sum = r.liveSamples[0].Value.Uint64() +
			r.liveSamples[1].Value.Uint64() +
			r.liveSamples[2].Value.Uint64()
	}
	r.liveSamplesMu.Unlock()
	if !ok {
		return 0, false
	}
	if sum > math.MaxInt64 {
		sum = math.MaxInt64
	}
	return int64(sum), true
}

func (r *smallHostPressureReclaimer) tryReadLiveHeapInuse() (int64, bool, bool) {
	if r.liveHeapFn != nil {
		v, ok := r.liveHeapFn()
		return v, ok, false
	}
	if !r.liveSamplesMu.TryLock() {
		return 0, false, true
	}
	metrics.Read(r.liveSamples[:])
	ok := r.liveSamples[0].Value.Kind() == metrics.KindUint64 &&
		r.liveSamples[1].Value.Kind() == metrics.KindUint64 &&
		r.liveSamples[2].Value.Kind() == metrics.KindUint64
	var sum uint64
	if ok {
		sum = r.liveSamples[0].Value.Uint64() +
			r.liveSamples[1].Value.Uint64() +
			r.liveSamples[2].Value.Uint64()
	}
	r.liveSamplesMu.Unlock()
	if !ok {
		return 0, false, false
	}
	if sum > math.MaxInt64 {
		sum = math.MaxInt64
	}
	return int64(sum), true, false
}

func liveHeapBackpressureHighWater(limit int64) int64 {
	pct := largeHostLiveHeapBackpressurePct
	if limit <= smallHostPressureReclaimMaxGoMemLimitBytes {
		pct = smallHostLiveHeapBackpressurePct
	}
	return (limit/100)*pct + ((limit%100)*pct)/100
}

func (r *smallHostPressureReclaimer) isLiveHeapPressured() bool {
	if r == nil {
		return false
	}
	limit := r.currentMemLimit()
	if limit <= 0 || limit == math.MaxInt64 {
		return false
	}
	live, ok := r.readLiveHeapInuse()
	if !ok {
		return false
	}
	return live >= liveHeapBackpressureHighWater(limit)
}

func (r *smallHostPressureReclaimer) tryIsLiveHeapPressured() bool {
	if r == nil {
		return false
	}
	limit := r.currentMemLimit()
	if limit <= 0 || limit == math.MaxInt64 {
		return false
	}
	live, ok, busy := r.tryReadLiveHeapInuse()
	if busy {
		return true
	}
	if !ok {
		return false
	}
	return live >= liveHeapBackpressureHighWater(limit)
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

// maybeReclaim checks whether an explicit finite GOMEMLIMIT is active and Go's
// runtime memory footprint exceeds the host high-water threshold (> 65% on
// <= 5 GiB hosts, >= 75% on > 5 GiB hosts). If so (and outside the cooldown
// window), it runs runtime.GC() followed by debug.FreeOSMemory() so dead query
// heap, freshly evicted block-cache entries, and two-generation sync.Pool
// victim caches are collected and returned to the OS before the next queued
// query starts.
func (r *smallHostPressureReclaimer) maybeReclaim() bool {
	return r.maybeReclaimWithForce(false)
}

// maybeReclaimWithForce runs the same guarded GC + OS page scavenge cycle as
// maybeReclaim, and when force is true (e.g. after ErrMemoryLimitExceeded)
// bypasses the memory-percentage threshold while still requiring a finite
// GOMEMLIMIT and honoring the cooldown interval.
func (r *smallHostPressureReclaimer) maybeReclaimWithForce(force bool) bool {
	if r == nil {
		return false
	}
	limit := r.currentMemLimit()
	if limit <= 0 || limit == math.MaxInt64 {
		return false
	}
	isSmallHost := limit <= smallHostPressureReclaimMaxGoMemLimitBytes
	highWaterPct := largeHostPressureReclaimHighWaterPct
	if isSmallHost {
		highWaterPct = smallHostPressureReclaimHighWaterPct
	}
	highWater := (limit/100)*highWaterPct + ((limit%100)*highWaterPct)/100

	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.now()
	if r.hasReclaimed && r.minInterval > 0 && now.Sub(r.lastReclaimAt) < r.minInterval {
		return false
	}
	idleOnly := false
	if !force {
		used, ok := r.readRuntimeMemUsageLocked()
		if !ok {
			return false
		}
		overUsed := (isSmallHost && used > highWater) || (!isSmallHost && used >= highWater)
		if !overUsed {
			if isSmallHost {
				return false
			}
			idle, idleOK := r.readHeapIdleUnscavengedLocked()
			idleHighWater := (limit/100)*largeHostHeapIdleReclaimPct + ((limit%100)*largeHostHeapIdleReclaimPct)/100
			if !idleOK || idle < idleHighWater {
				return false
			}
			idleOnly = true
		}
	}
	if idleOnly {
		if r.freeOSOnlyFn != nil {
			r.freeOSOnlyFn()
		} else if r.reclaimFn != nil {
			r.reclaimFn()
		} else {
			debug.FreeOSMemory()
		}
	} else if r.reclaimFn != nil {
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
	sem                    chan struct{}
	sharedPoolBytes        int64
	activeAdmitted         atomic.Int64
	poolMu                 sync.Mutex
	reservedBytes          int64
	reservedCount          int64
	poolNotify             chan struct{}
	pressureReclaimer      *smallHostPressureReclaimer
	oomPressureSeq         atomic.Uint64
	oomHandledSeq          atomic.Uint64
	pressureMu             sync.Mutex
	pressureNotify         chan struct{}
	admissionReclaimMu     sync.Mutex
	hasAdmissionReclaim    bool
	lastAdmissionReclaimAt time.Time
}

func (g *queryAdmissionGate) maybeReclaimForAdmissionWait() bool {
	if g == nil || g.pressureReclaimer == nil {
		return false
	}
	now := g.pressureReclaimer.now()
	g.admissionReclaimMu.Lock()
	if g.hasAdmissionReclaim && now.Sub(g.lastAdmissionReclaimAt) < liveHeapBackpressureReclaimBackoff {
		g.admissionReclaimMu.Unlock()
		return false
	}
	g.hasAdmissionReclaim = true
	g.lastAdmissionReclaimAt = now
	g.admissionReclaimMu.Unlock()
	return g.reclaimPressure(false)
}

func newQueryAdmissionGate(limit int) *queryAdmissionGate {
	return newQueryAdmissionGateWithPool(limit, 0)
}

func newQueryAdmissionGateWithPool(limit int, sharedPoolBytes int64) *queryAdmissionGate {
	if limit <= 0 {
		return nil
	}
	if sharedPoolBytes < 0 {
		sharedPoolBytes = 0
	}
	return &queryAdmissionGate{
		sem:               make(chan struct{}, limit),
		sharedPoolBytes:   sharedPoolBytes,
		poolNotify:        make(chan struct{}),
		pressureReclaimer: newSmallHostPressureReclaimer(),
		pressureNotify:    make(chan struct{}),
	}
}

// tryReserveQueryBudget reserves a per-query memory budget from sharedPoolBytes
// under poolMu so the sum of ALL concurrently admitted queries' granted budgets
// stays <= sharedPoolBytes even under staggered or racing arrivals. A solo
// admitted query (reservedCount == 0) keeps min(baseMaxMem, sharedPoolBytes).
// Returns (0, 0, true) when no shared pool scaling applies, and (0, 0, false)
// when the shared pool is currently exhausted so the caller waits instead of
// running with an unsatisfiable 1-byte budget.
func (g *queryAdmissionGate) tryReserveQueryBudget(baseMaxMem int64) (grant int64, charged int64, ok bool) {
	if g == nil || g.sharedPoolBytes <= 0 || baseMaxMem <= 0 {
		return 0, 0, true
	}
	g.poolMu.Lock()
	defer g.poolMu.Unlock()
	if g.reservedCount == 0 && g.reservedBytes == 0 {
		grant = baseMaxMem
		if grant > g.sharedPoolBytes {
			grant = g.sharedPoolBytes
		}
		g.reservedBytes = grant
		g.reservedCount = 1
		return grant, grant, true
	}
	remaining := g.sharedPoolBytes - g.reservedBytes
	if remaining <= 0 {
		return 0, 0, false
	}
	remainingSlots := int64(cap(g.sem)) - g.reservedCount
	if remainingSlots < 1 {
		remainingSlots = 1
	}
	fair := remaining / remainingSlots
	if fair < 1 {
		return 0, 0, false
	}
	grant = fair
	if baseMaxMem < grant {
		grant = baseMaxMem
	}
	g.reservedBytes += grant
	g.reservedCount++
	return grant, grant, true
}

func (g *queryAdmissionGate) releaseQueryBudget(charged int64) {
	if g == nil {
		return
	}
	g.poolMu.Lock()
	if g.reservedCount > 0 {
		g.reservedCount--
	}
	if charged > 0 {
		if charged >= g.reservedBytes {
			g.reservedBytes = 0
		} else {
			g.reservedBytes -= charged
		}
	}
	if g.reservedCount == 0 {
		g.reservedBytes = 0
	}
	ch := g.poolNotify
	g.poolNotify = make(chan struct{})
	g.poolMu.Unlock()
	if ch != nil {
		close(ch)
	}
}

func (g *queryAdmissionGate) poolWaitCh() <-chan struct{} {
	g.poolMu.Lock()
	ch := g.poolNotify
	if ch == nil {
		ch = make(chan struct{})
		g.poolNotify = ch
	}
	g.poolMu.Unlock()
	return ch
}

// effectiveMaxMemoryBytes reports the budget a newly admitted query would
// receive from sharedPoolBytes without reserving it (returns baseMaxMem when
// no shared pool is configured).
func (g *queryAdmissionGate) effectiveMaxMemoryBytes(baseMaxMem int64) int64 {
	if g == nil || g.sharedPoolBytes <= 0 || baseMaxMem <= 0 {
		return baseMaxMem
	}
	g.poolMu.Lock()
	defer g.poolMu.Unlock()
	if g.reservedCount == 0 && g.reservedBytes == 0 {
		if g.sharedPoolBytes < baseMaxMem {
			return g.sharedPoolBytes
		}
		return baseMaxMem
	}
	remaining := g.sharedPoolBytes - g.reservedBytes
	if remaining <= 0 {
		return 1
	}
	remainingSlots := int64(cap(g.sem)) - g.reservedCount
	if remainingSlots < 1 {
		remainingSlots = 1
	}
	fair := remaining / remainingSlots
	if fair < 1 {
		fair = 1
	}
	if baseMaxMem < fair {
		return baseMaxMem
	}
	return fair
}

func (g *queryAdmissionGate) notifyPressureChange() {
	if g == nil {
		return
	}
	g.pressureMu.Lock()
	if g.pressureNotify != nil {
		close(g.pressureNotify)
		g.pressureNotify = make(chan struct{})
	}
	g.pressureMu.Unlock()
}

func (g *queryAdmissionGate) pressureWaitCh() <-chan struct{} {
	g.pressureMu.Lock()
	ch := g.pressureNotify
	if ch == nil {
		ch = make(chan struct{})
		g.pressureNotify = ch
	}
	g.pressureMu.Unlock()
	return ch
}

// isLiveHeapBackpressured reports whether admitting an additional heavy query
// should pause because at least one query is already active and live
// HeapInuse+StackInuse has crossed the GOMEMLIMIT high-water mark.
func (g *queryAdmissionGate) isLiveHeapBackpressured() bool {
	if g == nil || g.pressureReclaimer == nil || len(g.sem) == 0 {
		return false
	}
	return g.pressureReclaimer.isLiveHeapPressured()
}

func (g *queryAdmissionGate) reclaimSmallHostPressure() bool {
	return g.reclaimPressure(false)
}

func (g *queryAdmissionGate) reclaimPressure(force bool) bool {
	if g == nil || g.pressureReclaimer == nil {
		return false
	}
	reclaimed := g.pressureReclaimer.maybeReclaimWithForce(force)
	if reclaimed {
		g.notifyPressureChange()
	}
	return reclaimed
}

func (g *queryAdmissionGate) markOOMPressure() {
	if g == nil {
		return
	}
	g.oomPressureSeq.Add(1)
}

// hasPendingOOM reports whether an OOM notification has not yet been handled
// by a completed forced reclaim.
func (g *queryAdmissionGate) hasPendingOOM() bool {
	if g == nil {
		return false
	}
	return g.oomPressureSeq.Load() > g.oomHandledSeq.Load()
}

// reclaimPendingOrPressure triggers reclaim if either an unhandled OOM
// notification is pending (force=true) or runtime memory exceeds the host
// high-water threshold. A pending OOM is marked handled only if reclaim
// actually runs, and only up to the sequence observed before reclaim started
// so newer OOM notifications posted concurrently are never lost.
func (g *queryAdmissionGate) reclaimPendingOrPressure() bool {
	if g == nil || g.pressureReclaimer == nil {
		return false
	}
	seq := g.oomPressureSeq.Load()
	force := seq > g.oomHandledSeq.Load()
	reclaimed := g.pressureReclaimer.maybeReclaimWithForce(force)
	if force && reclaimed {
		for {
			cur := g.oomHandledSeq.Load()
			if cur >= seq {
				break
			}
			if g.oomHandledSeq.CompareAndSwap(cur, seq) {
				break
			}
		}
	}
	if reclaimed {
		g.notifyPressureChange()
	}
	return reclaimed
}

func (g *queryAdmissionGate) makeRelease() func() {
	var released atomic.Bool
	return func() {
		if released.CompareAndSwap(false, true) {
			g.activeAdmitted.Add(-1)
			<-g.sem
			g.notifyPressureChange()
		}
	}
}

// tryAcquire attempts to acquire an admission permit without blocking.
// It returns (release, nil, true) on immediate acquisition, (nil, ctx.Err(), false)
// if ctx is already canceled, or (nil, nil, false) if all permits are busy or
// live-heap backpressure is active with another query already running.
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
	if len(g.sem) > 0 && g.pressureReclaimer != nil && g.pressureReclaimer.tryIsLiveHeapPressured() {
		return nil, nil, false
	}
	select {
	case g.sem <- struct{}{}:
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				<-g.sem
				g.notifyPressureChange()
				return nil, err, false
			}
		}
		if len(g.sem) > 1 && g.pressureReclaimer != nil && g.pressureReclaimer.tryIsLiveHeapPressured() {
			<-g.sem
			g.notifyPressureChange()
			return nil, nil, false
		}
		g.activeAdmitted.Add(1)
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
	for {
		if g.isLiveHeapBackpressured() {
			g.maybeReclaimForAdmissionWait()
			// Register wait channel BEFORE re-checking pressure so a concurrent
			// slot release or reclaim notification cannot be missed.
			waitCh := g.pressureWaitCh()
			if g.isLiveHeapBackpressured() {
				timer := time.NewTimer(liveHeapBackpressureRecheckInterval)
				select {
				case <-waitCh:
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					continue
				case <-timer.C:
					continue
				case <-done:
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					return nil, ctx.Err()
				}
			}
		}
		select {
		case g.sem <- struct{}{}:
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					<-g.sem
					g.notifyPressureChange()
					return nil, err
				}
			}
			if len(g.sem) > 1 && g.pressureReclaimer != nil && g.pressureReclaimer.isLiveHeapPressured() {
				<-g.sem
				g.notifyPressureChange()
				continue
			}
			g.activeAdmitted.Add(1)
			return g.makeRelease(), nil
		case <-done:
			return nil, ctx.Err()
		}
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
