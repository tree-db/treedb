package sql

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"treedb.dev/collections"
	"treedb.dev/query"
)

var (
	sharedAdvisoryMu     sync.Mutex
	sharedAdvisoryTables = make(map[any]*advisoryLockTable)
)

type advisoryDisconnectCtxKey struct{}

// WithAdvisoryDisconnectCheck attaches a non-blocking peer disconnect probe to
// ctx. Blocking advisory lock waits poll it periodically so a disconnected wire
// client aborts its wait and releases any other locks it holds promptly.
func WithAdvisoryDisconnectCheck(ctx context.Context, fn func() bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, advisoryDisconnectCtxKey{}, fn)
}

// AdvisoryDisconnectCheckFromContext returns the disconnect probe attached via
// WithAdvisoryDisconnectCheck, or nil if unset.
func AdvisoryDisconnectCheckFromContext(ctx context.Context) func() bool {
	if ctx == nil {
		return nil
	}
	fn, _ := ctx.Value(advisoryDisconnectCtxKey{}).(func() bool)
	return fn
}

// advisoryLockKey uniquely identifies a PostgreSQL advisory lock.
// Single-argument (bigint) locks and two-argument (int4, int4) locks occupy
// distinct namespaces, matching PostgreSQL's objsubid = 1 vs objsubid = 2.
type advisoryLockKey struct {
	key int64
	two bool
}

type advisoryHoldKey struct {
	lock   advisoryLockKey
	shared bool
}

type advisoryLockEntry struct {
	exclOwner   *sqlConn
	exclCount   int
	exclWaiters int
	sharedCnt   map[*sqlConn]int
	sharedTot   int
	waiters     []chan struct{}
}

type advisoryWait struct {
	key    advisoryLockKey
	shared bool
}

type advisoryWaitNode struct {
	requester *sqlConn
	key       advisoryLockKey
	shared    bool
}

// advisoryLockTable coordinates PostgreSQL advisory locks across all
// connections created by a single Connector.
//
// Lock ordering invariant:
//
//	owner.advisoryMu -> t.mu
//	owner.advisoryMu -> connector.advisoryMu
//
// Both t.mu and connector.advisoryMu are leaf locks; neither ever acquires
// another mutex while held. Holding owner.advisoryMu across both the table
// mutation and per-connection hold tracking eliminates any race window
// between acquire and concurrent Close(), ResetSession(), unlockOne(), or
// clearActiveTx().
type advisoryLockTable struct {
	mu      sync.Mutex
	entries map[advisoryLockKey]*advisoryLockEntry
	waiting map[*sqlConn]advisoryWait
	dbID    any
	refs    int
}

func newAdvisoryLockTable() *advisoryLockTable {
	return &advisoryLockTable{
		entries: make(map[advisoryLockKey]*advisoryLockEntry),
		waiting: make(map[*sqlConn]advisoryWait),
	}
}

func acquireSharedAdvisoryLockTable(mgr *collections.CollectionManager) (*advisoryLockTable, bool) {
	if mgr == nil {
		return newAdvisoryLockTable(), false
	}
	id := mgr.BackendIdentity()
	sharedAdvisoryMu.Lock()
	t := sharedAdvisoryTables[id]
	if t == nil {
		t = newAdvisoryLockTable()
		t.dbID = id
		sharedAdvisoryTables[id] = t
	}
	t.refs++
	sharedAdvisoryMu.Unlock()
	return t, true
}

func releaseSharedAdvisoryTableRef(t *advisoryLockTable) {
	if t == nil {
		return
	}
	sharedAdvisoryMu.Lock()
	t.refs--
	if t.refs <= 0 && sharedAdvisoryTables[t.dbID] == t {
		delete(sharedAdvisoryTables, t.dbID)
	}
	sharedAdvisoryMu.Unlock()
}

func (c *Connector) clearAdvisoryLockTableCache() {
	if c == nil {
		return
	}
	c.advisoryMu.Lock()
	c.advisoryLocks = nil
	c.advisoryMu.Unlock()
}

// wouldDeadlockLocked reports whether having owner wait on (k, shared) would
// close a cycle in the wait-for graph among incompatible lock holders.
func (t *advisoryLockTable) wouldDeadlockLocked(owner *sqlConn, k advisoryLockKey, shared bool) bool {
	if len(t.waiting) == 0 {
		return false
	}
	visited := make(map[*sqlConn]struct{})
	stack := []advisoryWaitNode{{requester: owner, key: k, shared: shared}}
	enqueue := func(h *sqlConn) bool {
		if h == nil {
			return false
		}
		if h == owner {
			return true
		}
		if _, seen := visited[h]; !seen {
			visited[h] = struct{}{}
			if w, ok := t.waiting[h]; ok {
				stack = append(stack, advisoryWaitNode{requester: h, key: w.key, shared: w.shared})
			}
		}
		return false
	}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		e := t.entries[cur.key]
		if e == nil {
			continue
		}
		if e.exclCount > 0 && e.exclOwner != nil && e.exclOwner != cur.requester {
			if enqueue(e.exclOwner) {
				return true
			}
		}
		if !cur.shared && e.sharedCnt != nil {
			for h, cnt := range e.sharedCnt {
				if cnt <= 0 || h == nil || h == cur.requester {
					continue
				}
				if enqueue(h) {
					return true
				}
			}
		}
		if cur.shared && e.exclWaiters > 0 {
			holdsKey := e.exclOwner == cur.requester || (e.sharedCnt != nil && e.sharedCnt[cur.requester] > 0)
			if !holdsKey {
				for wOwner, w := range t.waiting {
					if !w.shared && w.key == cur.key && wOwner != cur.requester {
						if enqueue(wOwner) {
							return true
						}
					}
				}
			}
		}
	}
	return false
}

func (t *advisoryLockTable) getOrCreateLocked(k advisoryLockKey) *advisoryLockEntry {
	e, ok := t.entries[k]
	if !ok {
		e = &advisoryLockEntry{}
		t.entries[k] = e
	}
	return e
}

func (t *advisoryLockTable) notifyWaitersLocked(e *advisoryLockEntry) {
	for _, ch := range e.waiters {
		close(ch)
	}
	e.waiters = nil
}

func (t *advisoryLockTable) removeWaiterLocked(e *advisoryLockEntry, ch chan struct{}) {
	for i, w := range e.waiters {
		if w == ch {
			last := len(e.waiters) - 1
			e.waiters[i] = e.waiters[last]
			e.waiters[last] = nil
			e.waiters = e.waiters[:last]
			return
		}
	}
}

func (t *advisoryLockTable) cleanupIfEmptyLocked(k advisoryLockKey, e *advisoryLockEntry) {
	if e.exclCount == 0 && e.sharedTot == 0 && e.exclWaiters == 0 && len(e.waiters) == 0 && t.entries[k] == e {
		delete(t.entries, k)
	}
}

func (t *advisoryLockTable) canAcquireLocked(e *advisoryLockEntry, owner *sqlConn, shared bool) bool {
	if shared {
		if e.exclCount > 0 && e.exclOwner != owner {
			return false
		}
		if e.exclWaiters > 0 {
			// Prevent new shared requests from starving queued exclusive waiters;
			// allow re-entrant shared acquisitions by existing holders.
			if e.exclOwner == owner {
				return true
			}
			if e.sharedCnt != nil && e.sharedCnt[owner] > 0 {
				return true
			}
			return false
		}
		return true
	}
	if e.exclCount > 0 && e.exclOwner != owner {
		return false
	}
	if e.sharedTot > 0 {
		// Re-entrant upgrade is permitted only if this session is the sole shared holder.
		ownShared := 0
		if e.sharedCnt != nil {
			ownShared = e.sharedCnt[owner]
		}
		if e.sharedTot != ownShared {
			return false
		}
	}
	return true
}

func (t *advisoryLockTable) recordAcquireLocked(e *advisoryLockEntry, owner *sqlConn, shared bool) {
	if shared {
		if e.sharedCnt == nil {
			e.sharedCnt = make(map[*sqlConn]int)
		}
		e.sharedCnt[owner]++
		e.sharedTot++
		return
	}
	e.exclOwner = owner
	e.exclCount++
}

func (t *advisoryLockTable) releaseCountLocked(owner *sqlConn, k advisoryLockKey, shared bool, count int) {
	if count <= 0 {
		return
	}
	e, ok := t.entries[k]
	if !ok {
		return
	}
	dropped := false
	if shared {
		if e.sharedCnt != nil {
			cur := e.sharedCnt[owner]
			drop := min(cur, count)
			if drop > 0 {
				e.sharedTot -= drop
				if cur-drop == 0 {
					delete(e.sharedCnt, owner)
				} else {
					e.sharedCnt[owner] = cur - drop
				}
				dropped = true
			}
		}
	} else if e.exclOwner == owner {
		drop := min(e.exclCount, count)
		if drop > 0 {
			e.exclCount -= drop
			if e.exclCount == 0 {
				e.exclOwner = nil
			}
			dropped = true
		}
	}
	if dropped {
		t.notifyWaitersLocked(e)
	}
	t.cleanupIfEmptyLocked(k, e)
}

func (t *advisoryLockTable) tryLock(owner *sqlConn, k advisoryLockKey, shared, xact bool) (bool, error) {
	owner.advisoryMu.Lock()
	if owner.advClosed {
		owner.advisoryMu.Unlock()
		return false, fmt.Errorf("%w: connection is closed", driver.ErrBadConn)
	}
	t.mu.Lock()
	e := t.getOrCreateLocked(k)
	if !t.canAcquireLocked(e, owner, shared) {
		t.cleanupIfEmptyLocked(k, e)
		t.mu.Unlock()
		owner.advisoryMu.Unlock()
		return false, nil
	}
	if owner.advTable == nil {
		owner.advTable = t
	}
	t.recordAcquireLocked(e, owner, shared)
	owner.trackAdvisoryLockLocked(k, shared, xact)
	t.mu.Unlock()
	owner.advisoryMu.Unlock()
	return true, nil
}

func (t *advisoryLockTable) lock(ctx context.Context, owner *sqlConn, k advisoryLockKey, shared, xact bool) error {
	var (
		ticker          *time.Ticker
		tickCh          <-chan time.Time
		checkDisconnect = AdvisoryDisconnectCheckFromContext(ctx)
		inExclWait      bool
		waitEntry       *advisoryLockEntry
	)
	clearWaitLocked := func(notify bool) {
		delete(t.waiting, owner)
		if inExclWait && waitEntry != nil {
			waitEntry.exclWaiters--
			inExclWait = false
			if notify && waitEntry.exclWaiters == 0 {
				t.notifyWaitersLocked(waitEntry)
			}
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			t.mu.Lock()
			if waitEntry != nil {
				clearWaitLocked(true)
				t.cleanupIfEmptyLocked(k, waitEntry)
			} else {
				clearWaitLocked(true)
			}
			t.mu.Unlock()
			return err
		}
		if checkDisconnect != nil && checkDisconnect() {
			t.mu.Lock()
			if waitEntry != nil {
				clearWaitLocked(true)
				t.cleanupIfEmptyLocked(k, waitEntry)
			} else {
				clearWaitLocked(true)
			}
			t.mu.Unlock()
			return context.Canceled
		}
		owner.advisoryMu.Lock()
		if owner.advClosed {
			t.mu.Lock()
			if waitEntry != nil {
				clearWaitLocked(true)
				t.cleanupIfEmptyLocked(k, waitEntry)
			} else {
				clearWaitLocked(true)
			}
			t.mu.Unlock()
			owner.advisoryMu.Unlock()
			return fmt.Errorf("%w: connection is closed", driver.ErrBadConn)
		}
		t.mu.Lock()
		e := t.getOrCreateLocked(k)
		if t.canAcquireLocked(e, owner, shared) {
			clearWaitLocked(false)
			if owner.advTable == nil {
				owner.advTable = t
			}
			t.recordAcquireLocked(e, owner, shared)
			owner.trackAdvisoryLockLocked(k, shared, xact)
			t.mu.Unlock()
			owner.advisoryMu.Unlock()
			return nil
		}
		if owner.txDDLUnlock != nil {
			clearWaitLocked(true)
			t.cleanupIfEmptyLocked(k, e)
			t.mu.Unlock()
			owner.advisoryMu.Unlock()
			return schemaErr("0A000", "cannot wait on advisory lock while holding transaction DDL barrier")
		}
		if owner.activeTx != nil && owner.activeTx.HasRowLocks() {
			clearWaitLocked(true)
			t.cleanupIfEmptyLocked(k, e)
			t.mu.Unlock()
			owner.advisoryMu.Unlock()
			return schemaErr("0A000", "cannot wait on advisory lock while holding row locks")
		}
		if t.wouldDeadlockLocked(owner, k, shared) {
			clearWaitLocked(true)
			t.cleanupIfEmptyLocked(k, e)
			t.mu.Unlock()
			owner.advisoryMu.Unlock()
			if owner.activeTx != nil && owner.advAutoXactDepth == 0 {
				owner.markTxAbortedByDeadlock()
			}
			return schemaErr("40P01", "deadlock detected")
		}
		if t.waiting == nil {
			t.waiting = make(map[*sqlConn]advisoryWait)
		}
		t.waiting[owner] = advisoryWait{key: k, shared: shared}
		if !shared && !inExclWait {
			e.exclWaiters++
			waitEntry = e
			inExclWait = true
		}
		waitCh := make(chan struct{})
		e.waiters = append(e.waiters, waitCh)
		t.mu.Unlock()
		owner.advisoryMu.Unlock()

		if err := collections.NotifyBeforeLockWait(ctx); err != nil {
			t.mu.Lock()
			clearWaitLocked(true)
			t.removeWaiterLocked(e, waitCh)
			t.cleanupIfEmptyLocked(k, e)
			t.mu.Unlock()
			return err
		}
		if checkDisconnect != nil && ticker == nil {
			ticker = time.NewTicker(25 * time.Millisecond)
			defer ticker.Stop()
			tickCh = ticker.C
		}
	waitLoop:
		for {
			select {
			case <-waitCh:
				break waitLoop
			case <-tickCh:
				if checkDisconnect() {
					t.mu.Lock()
					clearWaitLocked(true)
					t.removeWaiterLocked(e, waitCh)
					t.cleanupIfEmptyLocked(k, e)
					t.mu.Unlock()
					return context.Canceled
				}
			case <-ctx.Done():
				t.mu.Lock()
				clearWaitLocked(true)
				t.removeWaiterLocked(e, waitCh)
				t.cleanupIfEmptyLocked(k, e)
				t.mu.Unlock()
				return ctx.Err()
			}
		}
	}
}

func (t *advisoryLockTable) unlockOne(owner *sqlConn, k advisoryLockKey, shared bool) bool {
	owner.advisoryMu.Lock()
	if !owner.untrackAdvisoryLockLocked(k, shared, false) {
		owner.advisoryMu.Unlock()
		return false
	}
	t.mu.Lock()
	t.releaseCountLocked(owner, k, shared, 1)
	t.mu.Unlock()
	owner.advisoryMu.Unlock()
	return true
}

func (c *sqlConn) advisoryLockTable() *advisoryLockTable {
	if c == nil || c.connector == nil {
		return nil
	}
	c.advisoryMu.Lock()
	t := c.advTable
	c.advisoryMu.Unlock()
	if t != nil {
		return t
	}
	var shared bool
	if c.connector.mgr == nil {
		c.connector.advisoryMu.Lock()
		if c.connector.advisoryLocks == nil {
			c.connector.advisoryLocks = newAdvisoryLockTable()
		}
		t = c.connector.advisoryLocks
		c.connector.advisoryMu.Unlock()
	} else {
		t, shared = acquireSharedAdvisoryLockTable(c.connector.mgr)
		c.connector.advisoryMu.Lock()
		c.connector.advisoryLocks = t
		c.connector.advisoryMu.Unlock()
	}
	c.advisoryMu.Lock()
	if c.advClosed {
		c.advisoryMu.Unlock()
		if shared {
			releaseSharedAdvisoryTableRef(t)
		}
		return nil
	}
	if c.advTable == nil {
		c.advTable = t
		c.advTableShared = shared
	} else {
		if shared {
			releaseSharedAdvisoryTableRef(t)
		}
		t = c.advTable
	}
	c.advisoryMu.Unlock()
	return t
}

func (c *sqlConn) existingAdvisoryLockTableLocked() *advisoryLockTable {
	return c.advTable
}

func (c *sqlConn) trackAdvisoryLockLocked(k advisoryLockKey, shared, xact bool) {
	hk := advisoryHoldKey{lock: k, shared: shared}
	if xact {
		if c.xactAdvLocks == nil {
			c.xactAdvLocks = make(map[advisoryHoldKey]int)
		}
		c.xactAdvLocks[hk]++
		return
	}
	if c.sessAdvLocks == nil {
		c.sessAdvLocks = make(map[advisoryHoldKey]int)
	}
	c.sessAdvLocks[hk]++
}

func (c *sqlConn) untrackAdvisoryLockLocked(k advisoryLockKey, shared, xact bool) bool {
	hk := advisoryHoldKey{lock: k, shared: shared}
	m := c.sessAdvLocks
	if xact {
		m = c.xactAdvLocks
	}
	n := m[hk]
	if n <= 0 {
		return false
	}
	if n == 1 {
		delete(m, hk)
	} else {
		m[hk] = n - 1
	}
	return true
}

// ReleaseSessionAdvisoryLocks releases all session-level advisory locks held
// by this connection. Wire servers call this before returning a pooled
// *database/sql.Conn on client disconnect so waiting clients unblock
// immediately rather than waiting for ResetSession on pool reuse.
func (c *sqlConn) ReleaseSessionAdvisoryLocks() {
	c.releaseAllSessionAdvisoryLocks()
}

type advisoryTableLockCtxKey struct{}

func withTableLockHeld(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, advisoryTableLockCtxKey{}, true)
}

func tableLockHeldFromContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(advisoryTableLockCtxKey{}).(bool)
	return v
}

// ReleaseXactAdvisoryLocks releases all transaction-level advisory locks held
// by this connection while preserving session-level advisory locks.
func (c *sqlConn) ReleaseXactAdvisoryLocks() {
	c.releaseAllXactAdvisoryLocks()
}

// markTxAbortedByDeadlock aborts the victim's active explicit transaction,
// releasing all transaction-level advisory locks and rejecting subsequent
// statements, savepoint rollbacks, and Commit() with SQLSTATE 25P02.
func (c *sqlConn) markTxAbortedByDeadlock() {
	managed := c.txManagedByDriver
	_ = c.abortActiveTx()
	if managed {
		c.txManagedByDriver = true
	}
	c.txAbortedByDeadlock = true
}

// HasXactAdvisoryLocks reports whether this connection currently holds any
// transaction-level advisory locks.
func (c *sqlConn) HasXactAdvisoryLocks() bool {
	if c == nil {
		return false
	}
	c.advisoryMu.Lock()
	n := len(c.xactAdvLocks)
	c.advisoryMu.Unlock()
	return n > 0
}

// HasSessionAdvisoryLocks reports whether this connection currently holds any
// session-level advisory locks.
func (c *sqlConn) HasSessionAdvisoryLocks() bool {
	if c == nil {
		return false
	}
	c.advisoryMu.Lock()
	n := len(c.sessAdvLocks)
	c.advisoryMu.Unlock()
	return n > 0
}

// RollbackXactAdvisoryLocksToTopSavepoint releases transaction-level advisory
// locks acquired after the most recent savepoint while preserving pre-savepoint
// transaction holds and all session-level holds.
func (c *sqlConn) RollbackXactAdvisoryLocksToTopSavepoint() {
	if c == nil || len(c.savepoints) == 0 {
		c.releaseAllXactAdvisoryLocks()
		return
	}
	c.rollbackXactAdvisoryLocksTo(c.savepoints[len(c.savepoints)-1].xactAdvLocks)
}

// EnterImplicitXact begins an implicit transaction scope for transaction-level
// advisory locks across multiple statements (e.g. a pgwire simple Query).
// The returned function releases xact advisory locks when the scope ends unless
// an explicit transaction is active.
func (c *sqlConn) EnterImplicitXact() func() {
	if c == nil || c.activeTx != nil {
		return func() {}
	}
	c.advAutoXactDepth++
	var once sync.Once
	return func() {
		once.Do(func() {
			c.advAutoXactDepth--
			if c.activeTx == nil {
				c.releaseAllXactAdvisoryLocks()
			}
		})
	}
}

func (c *sqlConn) snapshotXactAdvisoryLocks() map[advisoryHoldKey]int {
	if c == nil {
		return nil
	}
	c.advisoryMu.Lock()
	defer c.advisoryMu.Unlock()
	if len(c.xactAdvLocks) == 0 {
		return nil
	}
	snap := make(map[advisoryHoldKey]int, len(c.xactAdvLocks))
	for k, v := range c.xactAdvLocks {
		snap[k] = v
	}
	return snap
}

// rollbackXactAdvisoryLocksTo releases transaction-level advisory lock holds
// acquired after snapshot while preserving pre-savepoint holds and all
// session-level advisory locks.
func (c *sqlConn) rollbackXactAdvisoryLocksTo(snapshot map[advisoryHoldKey]int) {
	if c == nil {
		return
	}
	c.advisoryMu.Lock()
	if len(c.xactAdvLocks) == 0 {
		c.advisoryMu.Unlock()
		return
	}
	var toRelease map[advisoryHoldKey]int
	for hk, cur := range c.xactAdvLocks {
		base := 0
		if snapshot != nil {
			base = snapshot[hk]
		}
		if cur > base {
			if toRelease == nil {
				toRelease = make(map[advisoryHoldKey]int)
			}
			toRelease[hk] = cur - base
			if base == 0 {
				delete(c.xactAdvLocks, hk)
			} else {
				c.xactAdvLocks[hk] = base
			}
		}
	}
	if len(toRelease) > 0 {
		if t := c.existingAdvisoryLockTableLocked(); t != nil {
			t.mu.Lock()
			for hk, count := range toRelease {
				t.releaseCountLocked(c, hk.lock, hk.shared, count)
			}
			t.mu.Unlock()
		}
	}
	c.advisoryMu.Unlock()
}

func (c *sqlConn) releaseAllSessionAdvisoryLocks() {
	if c == nil {
		return
	}
	c.advisoryMu.Lock()
	held := c.sessAdvLocks
	c.sessAdvLocks = nil
	if len(held) > 0 {
		if t := c.existingAdvisoryLockTableLocked(); t != nil {
			t.mu.Lock()
			for hk, count := range held {
				t.releaseCountLocked(c, hk.lock, hk.shared, count)
			}
			t.mu.Unlock()
		}
	}
	c.advisoryMu.Unlock()
}

func (c *sqlConn) releaseAllXactAdvisoryLocks() {
	if c == nil {
		return
	}
	c.advisoryMu.Lock()
	held := c.xactAdvLocks
	c.xactAdvLocks = nil
	if len(held) > 0 {
		if t := c.existingAdvisoryLockTableLocked(); t != nil {
			t.mu.Lock()
			for hk, count := range held {
				t.releaseCountLocked(c, hk.lock, hk.shared, count)
			}
			t.mu.Unlock()
		}
	}
	c.advisoryMu.Unlock()
}

func (c *sqlConn) releaseAllAdvisoryLocks(markClosed bool) {
	if c == nil {
		return
	}
	c.advisoryMu.Lock()
	if markClosed {
		c.advClosed = true
	}
	sess := c.sessAdvLocks
	xact := c.xactAdvLocks
	c.sessAdvLocks = nil
	c.xactAdvLocks = nil
	if len(sess) > 0 || len(xact) > 0 {
		if t := c.existingAdvisoryLockTableLocked(); t != nil {
			t.mu.Lock()
			for hk, count := range sess {
				t.releaseCountLocked(c, hk.lock, hk.shared, count)
			}
			for hk, count := range xact {
				t.releaseCountLocked(c, hk.lock, hk.shared, count)
			}
			t.mu.Unlock()
		}
	}
	if markClosed && c.advTable != nil {
		t := c.advTable
		shared := c.advTableShared
		c.advTable = nil
		c.advTableShared = false
		if shared {
			releaseSharedAdvisoryTableRef(t)
		}
	}
	c.advisoryMu.Unlock()
}

func parseAdvisoryArgInt64(v query.Value, typeName string) (int64, error) {
	switch v.Kind {
	case query.KindInt64:
		return v.I64, nil
	case query.KindUint64:
		if v.U64 > math.MaxInt64 {
			return 0, schemaErr("22003", "value %d is out of range for type %s", v.U64, typeName)
		}
		return int64(v.U64), nil
	case query.KindString:
		s := strings.TrimSpace(v.AsString())
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			var numErr *strconv.NumError
			if errors.As(err, &numErr) && errors.Is(numErr.Err, strconv.ErrRange) {
				return 0, schemaErr("22003", "value %q is out of range for type %s", v.AsString(), typeName)
			}
			return 0, schemaErr("22P02", "invalid input syntax for type %s: %q", typeName, v.AsString())
		}
		return n, nil
	default:
		return 0, schemaErr("22P02", "invalid input syntax for type %s: got %s", typeName, v.Kind)
	}
}

func parseAdvisoryArgInt32(v query.Value) (int32, error) {
	n, err := parseAdvisoryArgInt64(v, "integer")
	if err != nil {
		return 0, err
	}
	if n < math.MinInt32 || n > math.MaxInt32 {
		return 0, schemaErr("22003", "value %d is out of range for type integer", n)
	}
	return int32(n), nil
}

func parseAdvisoryLockKey(args []query.Value) (advisoryLockKey, bool, error) {
	switch len(args) {
	case 1:
		if args[0].IsNullOrMissing() {
			return advisoryLockKey{}, false, nil
		}
		k, err := parseAdvisoryArgInt64(args[0], "bigint")
		if err != nil {
			return advisoryLockKey{}, false, err
		}
		return advisoryLockKey{key: k, two: false}, true, nil
	case 2:
		if args[0].IsNullOrMissing() || args[1].IsNullOrMissing() {
			return advisoryLockKey{}, false, nil
		}
		k1, err := parseAdvisoryArgInt32(args[0])
		if err != nil {
			return advisoryLockKey{}, false, err
		}
		k2, err := parseAdvisoryArgInt32(args[1])
		if err != nil {
			return advisoryLockKey{}, false, err
		}
		combined := (int64(uint32(k1)) << 32) | int64(uint32(k2))
		return advisoryLockKey{key: combined, two: true}, true, nil
	default:
		return advisoryLockKey{}, false, fmt.Errorf("%w: advisory lock requires 1 or 2 arguments", ErrSyntax)
	}
}

// isPGAdvisoryLockFuncName reports whether upper (optionally PG_CATALOG.-qualified)
// names one of the PostgreSQL advisory lock functions.
func isPGAdvisoryLockFuncName(upper string) bool {
	upper = strings.TrimPrefix(upper, "PG_CATALOG.")
	switch upper {
	case "PG_ADVISORY_LOCK",
		"PG_ADVISORY_LOCK_SHARED",
		"PG_TRY_ADVISORY_LOCK",
		"PG_TRY_ADVISORY_LOCK_SHARED",
		"PG_ADVISORY_UNLOCK",
		"PG_ADVISORY_UNLOCK_SHARED",
		"PG_ADVISORY_UNLOCK_ALL",
		"PG_ADVISORY_XACT_LOCK",
		"PG_ADVISORY_XACT_LOCK_SHARED",
		"PG_TRY_ADVISORY_XACT_LOCK",
		"PG_TRY_ADVISORY_XACT_LOCK_SHARED":
		return true
	default:
		return false
	}
}

// isBlockingPGAdvisoryLockFuncName reports whether upper (optionally
// PG_CATALOG.-qualified) names a blocking PostgreSQL advisory lock function.
func isBlockingPGAdvisoryLockFuncName(upper string) bool {
	upper = strings.TrimPrefix(upper, "PG_CATALOG.")
	switch upper {
	case "PG_ADVISORY_LOCK",
		"PG_ADVISORY_LOCK_SHARED",
		"PG_ADVISORY_XACT_LOCK",
		"PG_ADVISORY_XACT_LOCK_SHARED":
		return true
	default:
		return false
	}
}

func exprHasBlockingAdvisoryLock(e Expr) bool {
	found := false
	_, _, _ = transformExpr(e, func(cur Expr) (Expr, bool, bool, error) {
		if found {
			return cur, false, false, nil
		}
		if fn, ok := cur.(*FuncExpr); ok && isBlockingPGAdvisoryLockFuncName(strings.ToUpper(fn.Name)) {
			found = true
			return cur, false, false, nil
		}
		return cur, false, true, nil
	})
	return found
}

func exprHasAdvisoryLockFunc(e Expr) bool {
	found := false
	_, _, _ = transformExpr(e, func(cur Expr) (Expr, bool, bool, error) {
		if found {
			return cur, false, false, nil
		}
		if fn, ok := cur.(*FuncExpr); ok && isPGAdvisoryLockFuncName(strings.ToUpper(fn.Name)) {
			found = true
			return cur, false, false, nil
		}
		return cur, false, true, nil
	})
	return found
}

func exprHasSubquery(e Expr) bool {
	found := false
	_, _, _ = transformExpr(e, func(cur Expr) (Expr, bool, bool, error) {
		if found {
			return cur, false, false, nil
		}
		switch cur.(type) {
		case *SubqueryExpr, *ExistsExpr:
			found = true
			return cur, false, false, nil
		}
		return cur, false, true, nil
	})
	return found
}

func lowerPGAdvisoryLockFunc(upper string, args []*query.Expr, ctx context.Context) (*query.Expr, bool, error) {
	var (
		shared bool
		tryOp  bool
		unlock bool
		xact   bool
	)
	switch upper {
	case "PG_ADVISORY_LOCK":
	case "PG_ADVISORY_LOCK_SHARED":
		shared = true
	case "PG_TRY_ADVISORY_LOCK":
		tryOp = true
	case "PG_TRY_ADVISORY_LOCK_SHARED":
		shared, tryOp = true, true
	case "PG_ADVISORY_UNLOCK":
		unlock = true
	case "PG_ADVISORY_UNLOCK_SHARED":
		shared, unlock = true, true
	case "PG_ADVISORY_UNLOCK_ALL":
		if len(args) != 0 {
			return nil, true, fmt.Errorf("%w: PG_ADVISORY_UNLOCK_ALL takes no arguments", ErrSyntax)
		}
		return query.CallCustom(upper, func([]query.Value) (query.Value, error) {
			c := catalogConn(ctx)
			if c == nil {
				return query.Value{}, schemaErr("0A000", "advisory locks require an active connection")
			}
			c.releaseAllSessionAdvisoryLocks()
			return query.StringValue(""), nil
		}), true, nil
	case "PG_ADVISORY_XACT_LOCK":
		xact = true
	case "PG_ADVISORY_XACT_LOCK_SHARED":
		shared, xact = true, true
	case "PG_TRY_ADVISORY_XACT_LOCK":
		tryOp, xact = true, true
	case "PG_TRY_ADVISORY_XACT_LOCK_SHARED":
		shared, tryOp, xact = true, true, true
	default:
		return nil, false, nil
	}

	if len(args) < 1 || len(args) > 2 {
		return nil, true, fmt.Errorf("%w: %s requires 1 or 2 arguments", ErrSyntax, upper)
	}
	if !tryOp && !unlock && tableLockHeldFromContext(ctx) {
		return nil, true, schemaErr("0A000", "blocking advisory locks are not supported while holding a table lock")
	}

	return query.CallCustom(upper, func(evalArgs []query.Value) (query.Value, error) {
		k, ok, err := parseAdvisoryLockKey(evalArgs)
		if err != nil {
			return query.Value{}, err
		}
		if !ok {
			return query.NullValue(), nil
		}
		c := catalogConn(ctx)
		if c == nil {
			return query.Value{}, schemaErr("0A000", "advisory locks require an active connection")
		}
		t := c.advisoryLockTable()
		if t == nil {
			return query.Value{}, schemaErr("0A000", "advisory locks require an active connection")
		}
		if unlock {
			return query.BoolValue(t.unlockOne(c, k, shared)), nil
		}
		// Track both explicit-tx and autocommit xact locks in xactAdvLocks.
		// Autocommit holds are released by the enclosing statement's defer in
		// execQueryAST / execDMLAST; explicit-tx holds are released after
		// commit/abort finishes (or on ROLLBACK TO SAVEPOINT for post-savepoint holds).
		if tryOp {
			acquired, err := t.tryLock(c, k, shared, xact)
			if err != nil {
				return query.Value{}, err
			}
			return query.BoolValue(acquired), nil
		}
		if err := t.lock(ctx, c, k, shared, xact); err != nil {
			return query.Value{}, err
		}
		return query.StringValue(""), nil
	}, args...), true, nil
}
