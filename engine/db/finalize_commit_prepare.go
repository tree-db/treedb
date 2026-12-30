package db

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	"treedb.dev/internal/durabilitycut"
)

// publishPrepareGate prevents value-log GC from scanning reachability and
// deleting freshly flushed publish output before the referencing root is
// installed or abandoned.
//
// Top-level callers acquire RLock (writer-preferring so GC is not starved by
// unserialized writes). Callers that already hold writeMu or durablePublishMu
// acquire RLockNested, which blocks only while an exclusive Lock is active and
// never behind a waiting writer. Because exclusive Lock holders never block on
// writeMu or durablePublishMu (using TryLock on durablePublishMu), RLockNested
// breaks every 3-way AB-BA cycle between a waiting GC writer, an optimistic
// reader waiting on writeMu/durablePublishMu, and a serialized/grouped writer
// holding writeMu/durablePublishMu.
type publishPrepareGate struct {
	mu            sync.Mutex
	cond          *sync.Cond
	readers       int
	writerActive  bool
	writerWaiting int
	nestedWaiters int
	yieldWaiters  int
}

func (g *publishPrepareGate) waitLocked() {
	if g.cond == nil {
		g.cond = sync.NewCond(&g.mu)
	}
	g.cond.Wait()
}

func (g *publishPrepareGate) RLock() {
	g.mu.Lock()
	for g.writerActive || g.writerWaiting > 0 {
		g.waitLocked()
	}
	g.readers++
	g.mu.Unlock()
}

func (g *publishPrepareGate) RLockNested() {
	g.mu.Lock()
	for g.writerActive {
		g.nestedWaiters++
		g.waitLocked()
		g.nestedWaiters--
	}
	g.readers++
	g.mu.Unlock()
}

func (g *publishPrepareGate) RLockNestedContext(ctx context.Context) error {
	if ctx == nil || ctx.Done() == nil {
		g.RLockNested()
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	g.mu.Lock()
	if !g.writerActive {
		if err := ctx.Err(); err != nil {
			g.mu.Unlock()
			return err
		}
		g.readers++
		g.mu.Unlock()
		return nil
	}
	if g.cond == nil {
		g.cond = sync.NewCond(&g.mu)
	}
	stopCancel := context.AfterFunc(ctx, func() {
		g.mu.Lock()
		g.cond.Broadcast()
		g.mu.Unlock()
	})
	defer stopCancel()
	for g.writerActive {
		if err := ctx.Err(); err != nil {
			g.mu.Unlock()
			return err
		}
		g.nestedWaiters++
		g.cond.Wait()
		g.nestedWaiters--
	}
	if err := ctx.Err(); err != nil {
		g.mu.Unlock()
		return err
	}
	g.readers++
	g.mu.Unlock()
	return nil
}

// WaitWhileWriterWaiting yields to a queued exclusive writer (such as
// valueLogGC) before a fresh publisher acquires writeMu or durablePublishMu,
// preventing sustained nested-read traffic from starving GC without ever
// blocking while holding publication locks. When no writer is waiting (even if
// a writer is already active), it returns immediately so callers that enter
// while GC holds the gate preserve TryLock deferral behavior.
func (g *publishPrepareGate) WaitWhileWriterWaiting() {
	_ = g.WaitWhileWriterWaitingContext(context.Background())
}

// WaitWhileWriterWaitingContext behaves like WaitWhileWriterWaiting while
// honoring ctx cancellation and deadlines without disturbing queued writers.
func (g *publishPrepareGate) WaitWhileWriterWaitingContext(ctx context.Context) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	g.mu.Lock()
	if g.writerWaiting == 0 {
		g.mu.Unlock()
		return nil
	}
	if g.cond == nil {
		g.cond = sync.NewCond(&g.mu)
	}
	var stopCancel func() bool
	if ctx != nil && ctx.Done() != nil {
		stopCancel = context.AfterFunc(ctx, func() {
			g.mu.Lock()
			g.cond.Broadcast()
			g.mu.Unlock()
		})
		defer stopCancel()
	}
	for g.writerWaiting > 0 || g.writerActive {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				g.mu.Unlock()
				return err
			}
		}
		g.yieldWaiters++
		g.cond.Wait()
		g.yieldWaiters--
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			g.mu.Unlock()
			return err
		}
	}
	g.mu.Unlock()
	return nil
}

func (g *publishPrepareGate) RUnlock() {
	g.mu.Lock()
	if g.readers <= 0 {
		g.mu.Unlock()
		panic("treedb: RUnlock of unlocked publishPrepareGate")
	}
	g.readers--
	if g.readers == 0 && g.writerWaiting > 0 && g.cond != nil {
		g.cond.Broadcast()
	}
	g.mu.Unlock()
}

func (g *publishPrepareGate) Lock() {
	g.mu.Lock()
	g.writerWaiting++
	for g.writerActive || g.readers > 0 {
		g.waitLocked()
	}
	g.writerWaiting--
	g.writerActive = true
	g.mu.Unlock()
}

// LockContext acquires exclusive gate ownership while preserving writer
// preference, removing the queued writer and returning ctx.Err() if ctx is
// cancelled before active readers drain.
func (g *publishPrepareGate) LockContext(ctx context.Context) error {
	if ctx == nil || ctx.Done() == nil {
		g.Lock()
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	g.mu.Lock()
	if !g.writerActive && g.readers == 0 {
		if err := ctx.Err(); err != nil {
			g.mu.Unlock()
			return err
		}
		g.writerActive = true
		g.mu.Unlock()
		return nil
	}
	g.writerWaiting++
	if g.cond == nil {
		g.cond = sync.NewCond(&g.mu)
	}
	stopCancel := context.AfterFunc(ctx, func() {
		g.mu.Lock()
		g.cond.Broadcast()
		g.mu.Unlock()
	})
	defer stopCancel()
	for g.writerActive || g.readers > 0 {
		if err := ctx.Err(); err != nil {
			g.writerWaiting--
			if g.writerWaiting == 0 && !g.writerActive {
				g.cond.Broadcast()
			}
			g.mu.Unlock()
			return err
		}
		g.cond.Wait()
	}
	if err := ctx.Err(); err != nil {
		g.writerWaiting--
		if g.writerWaiting == 0 && !g.writerActive {
			g.cond.Broadcast()
		}
		g.mu.Unlock()
		return err
	}
	g.writerWaiting--
	g.writerActive = true
	g.mu.Unlock()
	return nil
}

func (g *publishPrepareGate) TryLock() bool {
	g.mu.Lock()
	if g.writerActive || g.readers > 0 {
		g.mu.Unlock()
		return false
	}
	g.writerActive = true
	g.mu.Unlock()
	return true
}

func (g *publishPrepareGate) Unlock() {
	g.mu.Lock()
	if !g.writerActive {
		g.mu.Unlock()
		panic("treedb: Unlock of unlocked publishPrepareGate")
	}
	g.writerActive = false
	if g.cond != nil {
		g.cond.Broadcast()
	}
	g.mu.Unlock()
}

// UnlockToWriterReservation atomically releases exclusive ownership while
// keeping a pending writerWaiting claim so fresh top-level RLock callers cannot
// barge in while GC waits for durablePublishMu, whereas existing publishers
// calling RLockNested continue to drain freely without deadlock.
func (g *publishPrepareGate) UnlockToWriterReservation() {
	g.mu.Lock()
	if !g.writerActive {
		g.mu.Unlock()
		panic("treedb: UnlockToWriterReservation of unlocked publishPrepareGate")
	}
	g.writerActive = false
	g.writerWaiting++
	if g.cond != nil {
		g.cond.Broadcast()
	}
	g.mu.Unlock()
}

// TryLockFromWriterReservation upgrades a held writerWaiting reservation into
// exclusive ownership without blocking if no readers or writers are active.
// On false, the reservation remains held.
func (g *publishPrepareGate) TryLockFromWriterReservation() bool {
	g.mu.Lock()
	if g.writerActive || g.readers > 0 {
		g.mu.Unlock()
		return false
	}
	g.writerWaiting--
	g.writerActive = true
	g.mu.Unlock()
	return true
}

// LockContextFromWriterReservation upgrades a held writerWaiting reservation
// into exclusive ownership, releasing the reservation on cancellation.
func (g *publishPrepareGate) LockContextFromWriterReservation(ctx context.Context) error {
	g.mu.Lock()
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			g.writerWaiting--
			if g.writerWaiting == 0 && !g.writerActive && g.cond != nil {
				g.cond.Broadcast()
			}
			g.mu.Unlock()
			return err
		}
	}
	if !g.writerActive && g.readers == 0 {
		g.writerWaiting--
		g.writerActive = true
		g.mu.Unlock()
		return nil
	}
	if g.cond == nil {
		g.cond = sync.NewCond(&g.mu)
	}
	var stopCancel func() bool
	if ctx != nil && ctx.Done() != nil {
		stopCancel = context.AfterFunc(ctx, func() {
			g.mu.Lock()
			g.cond.Broadcast()
			g.mu.Unlock()
		})
	}
	if stopCancel != nil {
		defer stopCancel()
	}
	for g.writerActive || g.readers > 0 {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				g.writerWaiting--
				if g.writerWaiting == 0 && !g.writerActive {
					g.cond.Broadcast()
				}
				g.mu.Unlock()
				return err
			}
		}
		g.cond.Wait()
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			g.writerWaiting--
			if g.writerWaiting == 0 && !g.writerActive {
				g.cond.Broadcast()
			}
			g.mu.Unlock()
			return err
		}
	}
	g.writerWaiting--
	g.writerActive = true
	g.mu.Unlock()
	return nil
}

// EndWriterReservation releases a pending writerWaiting reservation acquired
// via UnlockToWriterReservation without acquiring exclusive ownership.
func (g *publishPrepareGate) EndWriterReservation() {
	g.mu.Lock()
	g.writerWaiting--
	if g.writerWaiting == 0 && !g.writerActive && g.cond != nil {
		g.cond.Broadcast()
	}
	g.mu.Unlock()
}

type durablePublishWaiter struct {
	ready               chan struct{}
	done                bool
	granted             bool
	privateBuild        bool
	deferOnPrivateBuild bool
}

// durablePublishGate serializes durable root publication with strict FIFO
// waiter handoff so queued waiters cannot be starved by continuous publishers,
// while supporting context-cancellable acquisition (LockContext) and
// private-build-deferring acquisition (LockContextDeferOnPrivateBuild) that
// removes cancelled or deferred waiters directly from the queue without leaving
// background goroutines behind.
type durablePublishGate struct {
	mu               sync.Mutex
	locked           bool
	privateBuildHeld bool
	waiters          []*durablePublishWaiter
}

func (g *durablePublishGate) abortDeferredWaitersLocked() {
	dst := g.waiters[:0]
	for _, w := range g.waiters {
		if w.deferOnPrivateBuild {
			w.done = true
			w.granted = false
			close(w.ready)
			continue
		}
		dst = append(dst, w)
	}
	for i := len(dst); i < len(g.waiters); i++ {
		g.waiters[i] = nil
	}
	g.waiters = dst
}

func (g *durablePublishGate) Lock() {
	g.mu.Lock()
	if !g.locked && len(g.waiters) == 0 {
		g.locked = true
		g.mu.Unlock()
		return
	}
	w := &durablePublishWaiter{ready: make(chan struct{})}
	g.waiters = append(g.waiters, w)
	g.mu.Unlock()
	<-w.ready
}

// LockForPrivateBuild acquires the durable publish gate on behalf of a
// long-lived private publication build group, immediately waking and deferring
// any queued LockContextDeferOnPrivateBuild waiters as soon as ownership
// transfers to this group.
func (g *durablePublishGate) LockForPrivateBuild() {
	g.mu.Lock()
	if !g.locked && len(g.waiters) == 0 {
		g.locked = true
		g.privateBuildHeld = true
		g.mu.Unlock()
		return
	}
	w := &durablePublishWaiter{
		ready:        make(chan struct{}),
		privateBuild: true,
	}
	g.waiters = append(g.waiters, w)
	g.mu.Unlock()
	<-w.ready
}

func (g *durablePublishGate) TryLock() bool {
	g.mu.Lock()
	if g.locked || len(g.waiters) > 0 {
		g.mu.Unlock()
		return false
	}
	g.locked = true
	g.mu.Unlock()
	return true
}

func (g *durablePublishGate) Unlock() {
	g.mu.Lock()
	if !g.locked {
		g.mu.Unlock()
		panic("treedb: Unlock of unlocked durablePublishGate")
	}
	g.privateBuildHeld = false
	if len(g.waiters) > 0 {
		w := g.waiters[0]
		copy(g.waiters, g.waiters[1:])
		g.waiters[len(g.waiters)-1] = nil
		g.waiters = g.waiters[:len(g.waiters)-1]
		w.done = true
		w.granted = true
		if w.privateBuild {
			g.privateBuildHeld = true
			g.abortDeferredWaitersLocked()
		}
		close(w.ready)
		g.mu.Unlock()
		return
	}
	g.locked = false
	g.mu.Unlock()
}

func (g *durablePublishGate) LockContext(ctx context.Context) bool {
	return g.lockContext(ctx, false)
}

// LockContextDeferOnPrivateBuild acquires the durable publish gate in strict
// FIFO order behind ordinary publishers, but returns false immediately if a
// private build group currently owns the gate or takes ownership ahead of this
// waiter.
func (g *durablePublishGate) LockContextDeferOnPrivateBuild(ctx context.Context) bool {
	return g.lockContext(ctx, true)
}

func (g *durablePublishGate) lockContext(ctx context.Context, deferOnPrivateBuild bool) bool {
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	g.mu.Lock()
	if deferOnPrivateBuild && g.privateBuildHeld {
		g.mu.Unlock()
		return false
	}
	if !g.locked && len(g.waiters) == 0 {
		if ctx != nil && ctx.Err() != nil {
			g.mu.Unlock()
			return false
		}
		g.locked = true
		g.mu.Unlock()
		return true
	}
	w := &durablePublishWaiter{
		ready:               make(chan struct{}),
		deferOnPrivateBuild: deferOnPrivateBuild,
	}
	g.waiters = append(g.waiters, w)
	g.mu.Unlock()

	if ctx == nil || ctx.Done() == nil {
		<-w.ready
		return w.granted
	}
	select {
	case <-w.ready:
		if !w.granted {
			return false
		}
		if ctx.Err() != nil {
			g.Unlock()
			return false
		}
		return true
	case <-ctx.Done():
		g.mu.Lock()
		if !w.done {
			for i, cand := range g.waiters {
				if cand == w {
					copy(g.waiters[i:], g.waiters[i+1:])
					g.waiters[len(g.waiters)-1] = nil
					g.waiters = g.waiters[:len(g.waiters)-1]
					break
				}
			}
			w.done = true
			g.mu.Unlock()
			return false
		}
		granted := w.granted
		g.mu.Unlock()
		if granted {
			// Unlock already handed ownership to w before cancellation locked g.mu.
			g.Unlock()
		}
		return false
	}
}

// finalizeCommitPrepareGuard keeps value-log GC from scanning reachability and
// deleting freshly flushed publish output before the root that references it is
// either installed or abandoned.
type finalizeCommitPrepareGuard struct {
	db *DB
}

func (g *finalizeCommitPrepareGuard) Release() {
	if g == nil || g.db == nil {
		return
	}
	g.db.publishPrepareMu.RUnlock()
	g.db = nil
}

func (db *DB) flushFinalizeCommitDurability(idx *indexGen, valueLogAppender ValueLogAppender, sync bool) error {
	if idx == nil {
		return errors.New("missing index")
	}
	var dependencyEvent durabilitycut.Event
	var hasDependencyEvent bool
	if sync && durabilitycut.Enabled() {
		var err error
		dependencyEvent, hasDependencyEvent, err = db.finalizeDependencySyncEvent(valueLogAppender)
		if err != nil {
			return err
		}
	}
	if !sync {
		if err := durabilitycut.EmitBasic(durabilitycut.BeforeUserspaceFlush, "", db.dir); err != nil {
			return err
		}
	} else if hasDependencyEvent {
		dependencyEvent.Point = durabilitycut.BeforeDependencyFileSync
		if err := durabilitycut.Emit(dependencyEvent); err != nil {
			return err
		}
	}
	// Ensure value-log-backed leaf pages are flushed before we publish an index
	// commit that references them. Per-root storage policies can use the leaf
	// page log even when the DB-level default stores outer leaves in index pages.
	if db.leafPageLog != nil {
		if sync {
			if err := db.leafPageLog.Sync(); err != nil {
				return err
			}
		} else {
			if err := db.leafPageLog.Flush(); err != nil {
				return err
			}
		}
	}
	if valueLogAppender != nil {
		if sync {
			if err := valueLogAppender.Sync(); err != nil {
				return err
			}
		} else {
			if err := valueLogAppender.Flush(); err != nil {
				return err
			}
		}
	}
	if !sync {
		if err := durabilitycut.EmitBasic(durabilitycut.AfterUserspaceFlush, "", db.dir); err != nil {
			return err
		}
	} else if hasDependencyEvent {
		dependencyEvent.Point = durabilitycut.AfterDependencyFileSync
		if err := durabilitycut.Emit(dependencyEvent); err != nil {
			return err
		}
	}
	// Index stability belongs exclusively to executeDurableRootCandidateV1.
	// Keeping the legacy pre-publication pager sync here would issue two index
	// barriers for one commit and, more importantly, place the first barrier
	// outside the immutable candidate's ordered data-before-meta transaction.
	return nil
}

func (db *DB) finalizeDependencySyncEvent(valueLogAppender ValueLogAppender) (durabilitycut.Event, bool, error) {
	eventsByPath := make(map[string]durabilitycut.Event)
	if db.leafPageLog != nil {
		segments, err := leafPageLogCurrentSegments(db.leafPageLog)
		if err != nil {
			return durabilitycut.Event{}, false, fmt.Errorf("durability cut: list leaf-page dependency paths: %w", err)
		}
		for _, segment := range segments {
			if segment.Path != "" {
				eventsByPath[segment.Path] = durabilitycut.Event{Resource: durabilitycut.ResourceOuterLeaf, Root: db.dir, Path: segment.Path}
			}
		}
	}
	if valueLogAppender != nil {
		segments, err := valueLogAppenderCurrentSegments(valueLogAppender)
		if err != nil {
			return durabilitycut.Event{}, false, fmt.Errorf("durability cut: list value-log dependency paths: %w", err)
		}
		for _, segment := range segments {
			if segment.Path != "" {
				eventsByPath[segment.Path] = durabilitycut.Event{Resource: durabilitycut.ResourceValueLog, Root: db.dir, Path: segment.Path}
			}
		}
	}
	paths := make([]string, 0, len(eventsByPath))
	for path := range eventsByPath {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	if len(paths) == 0 {
		return durabilitycut.Event{}, false, nil
	}
	event := durabilitycut.Event{Root: db.dir, Paths: paths}
	if len(paths) == 1 {
		event.Resource = eventsByPath[paths[0]].Resource
	}
	return event, true, nil
}

func (db *DB) acquireFinalizeCommitPrepareGuard() (*finalizeCommitPrepareGuard, error) {
	return db.acquireFinalizeCommitPrepareGuardMode(false)
}

func (db *DB) acquireFinalizeCommitPrepareGuardNested() (*finalizeCommitPrepareGuard, error) {
	return db.acquireFinalizeCommitPrepareGuardMode(true)
}

func (db *DB) acquireFinalizeCommitPrepareGuardNestedContext(ctx context.Context) (*finalizeCommitPrepareGuard, error) {
	if db == nil {
		return nil, ErrClosed
	}
	if db.readOnly {
		return nil, ErrReadOnly
	}
	if err := db.commandWALPoisonedError(); err != nil {
		return nil, err
	}
	if db.idx.Load() == nil {
		return nil, errors.New("missing index")
	}
	if err := db.publishPrepareMu.RLockNestedContext(ctx); err != nil {
		return nil, err
	}
	return &finalizeCommitPrepareGuard{db: db}, nil
}

func (db *DB) acquireFinalizeCommitPrepareGuardMode(nested bool) (*finalizeCommitPrepareGuard, error) {
	if db == nil {
		return nil, ErrClosed
	}
	if db.readOnly {
		return nil, ErrReadOnly
	}
	if err := db.commandWALPoisonedError(); err != nil {
		return nil, err
	}
	if db.idx.Load() == nil {
		return nil, errors.New("missing index")
	}
	if nested {
		db.publishPrepareMu.RLockNested()
	} else {
		db.publishPrepareMu.RLock()
	}
	return &finalizeCommitPrepareGuard{db: db}, nil
}

func (db *DB) flushFinalizeCommitPrepareGuard(guard *finalizeCommitPrepareGuard, sync bool) error {
	if db == nil || guard == nil || guard.db != db {
		return errors.New("missing finalize commit prepare guard")
	}
	if err := db.commandWALPoisonedError(); err != nil {
		return err
	}
	idx := db.idx.Load()
	if idx == nil {
		return errors.New("missing index")
	}
	valueLogAppender := db.currentValueLogAppender()
	dependencySync := sync
	if db.rootPublication != nil {
		// Queued publication captures exact stable handles and owns the only
		// dependency/index/meta sync transaction. Producer preparation exposes
		// userspace buffers only; doing a stable sync here would run under caller
		// serialization and duplicate the publisher barrier.
		dependencySync = false
	}
	if err := db.flushFinalizeCommitDurability(idx, valueLogAppender, dependencySync); err != nil {
		return wrapFinalizeCommitError(err, true)
	}
	return nil
}

func (db *DB) prepareFinalizeCommitDurability(sync bool) (*finalizeCommitPrepareGuard, error) {
	guard, err := db.acquireFinalizeCommitPrepareGuard()
	if err != nil {
		return nil, err
	}
	if err := db.flushFinalizeCommitPrepareGuard(guard, sync); err != nil {
		guard.Release()
		return nil, err
	}
	return guard, nil
}

func (db *DB) prepareFinalizeCommitDurabilityNested(sync bool) (*finalizeCommitPrepareGuard, error) {
	guard, err := db.acquireFinalizeCommitPrepareGuardNested()
	if err != nil {
		return nil, err
	}
	if err := db.flushFinalizeCommitPrepareGuard(guard, sync); err != nil {
		guard.Release()
		return nil, err
	}
	return guard, nil
}
