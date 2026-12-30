package caching

import (
	"context"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/rootpublication"
)

const semanticCleanupDrainBatch = 32

// Queue metadata is part of the original admitted cowCache control. Only the
// dedicated semanticCleanupLoop consumes it. The same latch serializes enqueue,
// active-cut withdrawal and the cleanup-only worker's terminal decision.
func (c *cowCache) enqueueSemanticLocked(record *rootpublication.SemanticCleanup) {
	if record == nil {
		return
	}
	if !record.EnqueueOnce() {
		panic("semantic cleanup record transferred twice")
	}
	if c.semanticEnqueued == ^uint64(0) {
		panic("semantic cleanup frontier exhausted")
	}
	c.semanticEnqueued++
	record.Next = nil
	if c.semanticTail == nil {
		c.semanticHead = record
	} else {
		c.semanticTail.Next = record
	}
	c.semanticTail = record
}
func (c *cowCache) wakeSemanticCleanup() {
	if c == nil || c.flushWake == nil {
		return
	}
	if c.semanticWakePending.Load() {
		return
	}
	if c.semanticWakePending.Swap(true) {
		return
	}
	wakeSemanticCleanup(c.flushWake)
}

func wakeSemanticCleanup(wake chan struct{}) {
	if wake != nil {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}

func (cut *cowReadCut) detachSemanticState() (c *cowCache, semantic, frozen, projection *rootpublication.SemanticCleanup) {
	c = cut.cache
	cut.cache = nil
	// Native Release only detaches one original record. It cannot traverse
	// catalogs, invoke destructors, block, or allocate.
	// No capture remains at last-cut retirement, so no initializer can hold
	// this slot. Detach before Release; enqueue on the original cleanup owner.
	if cut.catalogProjection.state != nil {
		state := cut.catalogProjection.state
		cut.catalogProjection.state = nil
		projection = state.Release()
	}
	if cut.semanticRootSet != nil {
		semantic = cut.semanticRootSet.Release()
		cut.semanticRootSet = nil
	}
	if cut.frozenSemanticRootSet != nil {
		frozen = cut.frozenSemanticRootSet.Release()
		cut.frozenSemanticRootSet = nil
	}
	return c, semantic, frozen, projection
}

func (c *cowCache) finishSemanticStateRelease(semantic, frozen, projection *rootpublication.SemanticCleanup) {
	var refund *memtable.COWExternalLease
	c.semanticMu.Lock()
	c.enqueueSemanticLocked(semantic)
	c.enqueueSemanticLocked(frozen)
	c.enqueueSemanticLocked(projection)
	// Enqueue MUST precede the last cut leaving the terminal predicate.
	remaining := c.activeCuts.Add(-1)
	if c.flushWake == nil && c.closeCleanupDone && c.readClosed.Load() && c.activeCuts.Load() == 0 && c.semanticHead == nil && c.semanticFailed == nil && c.semanticTerminalErr == nil && !c.semanticRunning && (c.prefix == nil || !c.prefix.AcceptedCleanupFailed()) {
		refund = c.lease
		c.lease = nil
	}
	// Raw publications and retained semantic edges need no worker turn. The
	// final closed cut must still wake the cleanup-only worker even without a
	// record, so it can make the serialized terminal decision.
	needWake := semantic != nil || frozen != nil || projection != nil || (remaining == 0 && c.readClosed.Load())
	c.semanticMu.Unlock()
	if needWake {
		c.wakeSemanticCleanup()
	}
	if refund != nil {
		c.closePhysicalReader()
		c.clearRecycledCut()
	}
	refund.Close()
}

func (cut *cowReadCut) releaseSemanticState() {
	c, semantic, frozen, projection := cut.detachSemanticState()
	if c != nil {
		c.finishSemanticStateRelease(semantic, frozen, projection)
	}
}

func retainCOWSemanticState(cut *cowReadCut) {
	if cut.semanticRootSet != nil {
		cut.semanticRootSet.Retain()
	}
	if cut.frozenSemanticRootSet != nil {
		cut.frozenSemanticRootSet.Retain()
	}
}

func (db *DB) drainSemanticCleanup() {
	db.drainSemanticCleanupWithGID(0)
}

func (db *DB) drainSemanticCleanupWithGID(workerGID uint64) {
	c := db.cow
	if c == nil {
		return
	}
	// One synchronous drain keeps the same caller identity. Scope the original
	// marker to this invocation, including completion refunds, never the worker
	// loop: the same worker may publish again after this function returns.
	guard := db.ownedCloseGuard
	entered := false
	claimedRunning := false
	defer func() {
		if entered {
			entered = false
			guard.LeaveCleanup()
		}
		if claimedRunning {
			c.semanticMu.Lock()
			c.semanticRunning = false
			claimedRunning = false
			if c.semanticHead == nil {
				c.semanticWakePending.Store(false)
			}
			wake := c.flushWake
			needWake := c.semanticHead != nil && wake != nil
			if c.semanticWaiters > 0 {
				c.semanticCond.Broadcast()
			}
			c.semanticMu.Unlock()
			if needWake {
				wakeSemanticCleanup(wake)
			}
		}
	}()
	c.semanticMu.Lock()
	// Only probe guard.CheckClose() when semanticRunning is actually true so
	// uncontended workerGID == 0 drains never pay a duplicate runtime.Stack.
	if c.semanticRunning {
		reentrant := workerGID == 0 && guard != nil && guard.CheckClose() != nil
		if !reentrant {
			c.semanticWaiters++
			c.semanticWaitersAtomic.Add(1)
			for c.semanticRunning {
				c.semanticCond.Wait()
			}
			c.semanticWaitersAtomic.Add(-1)
			c.semanticWaiters--
		}
	}
	if c.semanticHead == nil {
		if !c.semanticRunning {
			c.semanticWakePending.Store(false)
		}
		c.semanticMu.Unlock()
		return
	}
	claimedRunning = !c.semanticRunning
	if claimedRunning {
		c.semanticRunning = true
	}
	head := popSemanticBatchLocked(c, semanticCleanupDrainBatch)
	c.semanticMu.Unlock()
	for {
		db.finishSemanticCleanupBatch(guard, workerGID, &entered, head)
		c.semanticMu.Lock()
		if c.semanticHead == nil {
			if claimedRunning {
				// Release the cleanup guard lane strictly BEFORE clearing
				// semanticRunning and broadcasting so woken waiters/worker
				// never observe g.cleanup != 0 (ErrDurableRootOwnership).
				if entered {
					entered = false
					guard.LeaveCleanup()
				}
				c.semanticRunning = false
				claimedRunning = false
			}
			c.semanticWakePending.Store(false)
			if c.semanticWaiters > 0 {
				c.semanticCond.Broadcast()
			}
			c.semanticMu.Unlock()
			return
		}
		if c.semanticWaiters > 0 {
			c.semanticCond.Broadcast()
		}
		head = popSemanticBatchLocked(c, semanticCleanupDrainBatch)
		c.semanticMu.Unlock()
	}
}

// popSemanticBatchLocked splits up to max records off the intrusive semantic
// cleanup FIFO under c.semanticMu without allocating or copying into a slice.
func popSemanticBatchLocked(c *cowCache, max int) *rootpublication.SemanticCleanup {
	head := c.semanticHead
	if head == nil || max <= 0 {
		return nil
	}
	tail := head
	for i := 1; i < max && tail.Next != nil; i++ {
		tail = tail.Next
	}
	c.semanticHead = tail.Next
	if c.semanticHead == nil {
		c.semanticTail = nil
	}
	tail.Next = nil
	return head
}

func (db *DB) finishSemanticCleanupBatch(guard *backenddb.OwnedCallbackCloseGuard, workerGID uint64, entered *bool, head *rootpublication.SemanticCleanup) {
	c := db.cow
	var cur, next *rootpublication.SemanticCleanup
	curParked := false
	curCounted := false
	completing := false
	batchDone := false
	defer func() {
		if batchDone {
			return
		}
		// Unwind safety: park the interrupted record (if not already parked
		// or completed) so its destructor is never replayed, or record a
		// terminal error without incrementing semanticCompleted if the final
		// refund completion itself unwound, and restore the untouched FIFO
		// suffix back to the front of c.semanticHead.
		var unwindErr error
		c.semanticMu.Lock()
		if cur != nil && !curParked {
			if cur.Err == nil {
				cur.Err = rootpublication.ErrDurableRootOwnership
			}
			unwindErr = cur.Err
			cur.Next = c.semanticFailed
			c.semanticFailed = cur
			if c.prefix != nil {
				c.prefix.PoisonAccepted(unwindErr)
			}
			curParked = true
			if !curCounted {
				c.semanticCompleted.Add(1)
				curCounted = true
			}
		} else if completing && !curCounted && !curParked {
			if c.semanticTerminalErr == nil {
				c.semanticTerminalErr = rootpublication.ErrDurableRootOwnership
			}
			unwindErr = c.semanticTerminalErr
			if c.prefix != nil {
				c.prefix.PoisonAccepted(unwindErr)
			}
		} else if !curCounted {
			c.semanticCompleted.Add(1)
			curCounted = true
		}
		if next != nil {
			tail := next
			for tail.Next != nil {
				tail = tail.Next
			}
			tail.Next = c.semanticHead
			c.semanticHead = next
			if c.semanticTail == nil {
				c.semanticTail = tail
			}
			next = nil
		}
		if c.semanticWaiters > 0 {
			c.semanticCond.Broadcast()
		}
		c.semanticMu.Unlock()
		if unwindErr != nil {
			db.retainOriginalCleanupError(unwindErr)
		}
	}()
	for record := head; record != nil; {
		cur = record
		next = cur.Next
		cur.Next = nil
		curParked = false
		curCounted = false
		completing = false
		// Guard actual destruction AND the synchronous NotifyError callback. Close
		// from this caller must refuse before public/cache waits on this worker.
		var completion rootpublication.SemanticCleanupCompletion
		var err error
		if !*entered {
			err = guard.EnterCleanupWithGoroutineID(workerGID)
			if err == nil {
				*entered = true
			}
		}
		if err == nil {
			completion, err = cur.Finish()
			if err != nil {
				c.semanticMu.Lock()
				if cur.Err == nil {
					cur.Err = err
				}
				cur.Next = c.semanticFailed
				c.semanticFailed = cur
				curParked = true
				if c.prefix != nil {
					c.prefix.PoisonAccepted(err)
				}
				if c.semanticWaiters > 0 {
					c.semanticCond.Broadcast()
				}
				c.semanticMu.Unlock()
				db.retainOriginalCleanupError(err)
				if db.notifyError != nil {
					db.notifyError(err)
				}
			}
		} else {
			// No protected callback scope exists on this protocol failure. Publish the
			// terminal error and wake prefix waiters without recursively notifying.
			c.semanticMu.Lock()
			if cur.Err == nil {
				cur.Err = err
			}
			cur.Next = c.semanticFailed
			c.semanticFailed = cur
			curParked = true
			if c.prefix != nil {
				c.prefix.PoisonAccepted(err)
			}
			if c.semanticWaiters > 0 {
				c.semanticCond.Broadcast()
			}
			c.semanticMu.Unlock()
			db.retainOriginalCleanupError(err)
		}
		// The record can be embedded in the refunded EngineVersion. No record
		// or Work access may follow completion of the independent receipt.
		cur = nil
		completing = true
		completion.Complete()
		completing = false
		// Seq-cst publish of completion BEFORE checking semanticWaitersAtomic
		// pairs with waiter Add(+1) BEFORE checking semanticCompleted.Load(),
		// giving zero missed wakeups and zero per-record mutex locks when no
		// waiter is registered.
		c.semanticCompleted.Add(1)
		curCounted = true
		if next != nil && c.semanticWaitersAtomic.Load() > 0 {
			c.semanticMu.Lock()
			if c.semanticWaiters > 0 {
				c.semanticCond.Broadcast()
			}
			c.semanticMu.Unlock()
		}
		record = next
	}
	batchDone = true
}

// Join only work already transferred after the producer's checkpoint. The
// dedicated FIFO semanticCleanupLoop remains the sole destructor; retained cuts
// and cleanup queued by later producers are outside this fixed frontier.
func (c *cowCache) hasPendingSemanticCleanup() bool {
	if c == nil {
		return false
	}
	c.semanticMu.Lock()
	pending := c.semanticCompleted.Load() < c.semanticEnqueued || c.semanticFailed != nil || c.semanticTerminalErr != nil
	c.semanticMu.Unlock()
	return pending
}

func (db *DB) joinSemanticCleanupFrontier() error {
	return db.joinSemanticCleanupFrontierContext(context.Background())
}

// joinSemanticCleanupTarget waits until semanticCleanupLoop has finished
// through target (never extending the wait to later unrelated enqueues).
func (db *DB) joinSemanticCleanupTarget(target uint64) error {
	c := db.cow
	if c == nil || target == 0 {
		return nil
	}
	if db.ownedCloseGuard != nil && db.ownedCloseGuard.CheckClose() != nil {
		return nil
	}
	c.semanticMu.Lock()
	c.semanticWaiters++
	c.semanticWaitersAtomic.Add(1)
	wakeSemanticCleanup(c.flushWake)
	defer func() {
		c.semanticWaitersAtomic.Add(-1)
		c.semanticWaiters--
		c.semanticMu.Unlock()
	}()
	for {
		if c.semanticFailed != nil {
			return c.semanticFailed.Err
		}
		if c.semanticTerminalErr != nil {
			return c.semanticTerminalErr
		}
		if c.semanticCompleted.Load() >= target {
			return nil
		}
		if c.semanticStopped {
			return memtable.ErrCOWClosed
		}
		c.semanticCond.Wait()
	}
}

func (db *DB) joinSemanticCleanupFrontierContext(ctx context.Context) error {
	c := db.cow
	if ctx != nil && ctx.Done() != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		stop := context.AfterFunc(ctx, func() {
			c.semanticMu.Lock()
			c.semanticCond.Broadcast()
			c.semanticMu.Unlock()
		})
		defer stop()
	}
	c.semanticMu.Lock()
	target := c.semanticEnqueued
	c.semanticWaiters++
	c.semanticWaitersAtomic.Add(1)
	wakeSemanticCleanup(c.flushWake)
	defer func() {
		c.semanticWaitersAtomic.Add(-1)
		c.semanticWaiters--
		c.semanticMu.Unlock()
	}()
	for {
		if c.semanticFailed != nil {
			return c.semanticFailed.Err
		}
		if c.semanticTerminalErr != nil {
			return c.semanticTerminalErr
		}
		if c.semanticCompleted.Load() >= target {
			return nil
		}
		if c.semanticStopped {
			return memtable.ErrCOWClosed
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		c.semanticCond.Wait()
	}
}

func (db *DB) semanticCleanupTerminal() bool {
	terminal, _ := db.semanticCleanupTerminalState()
	return terminal
}

func (db *DB) semanticCleanupTerminalState() (terminal, closeReady bool) {
	c := db.cow
	if c == nil {
		return true, true
	}
	c.semanticMu.Lock()
	closeReady = c.readClosed.Load() && c.closeCleanupDone
	if !closeReady || c.activeCuts.Load() != 0 || c.semanticHead != nil || c.semanticRunning {
		c.semanticMu.Unlock()
		return false, closeReady
	}
	c.semanticStopped = true
	c.semanticCond.Broadcast()
	var refund *memtable.COWExternalLease
	// Failed original work remains in terminal custody and keeps its charge.
	if c.semanticFailed == nil && c.semanticTerminalErr == nil && (c.prefix == nil || !c.prefix.AcceptedCleanupFailed()) {
		refund = c.lease
		c.lease = nil
	}
	c.semanticMu.Unlock()
	if refund != nil {
		c.closePhysicalReader()
		c.clearRecycledCut()
	}
	refund.Close()
	return true, true
}

// A private successor has no activeCuts edge. Its opening retained cut remains
// alive until cancellation has released/enqueued these private semantic edges.
func (c *cowCache) releasePrivateSemanticState(cut *cowReadCut) {
	_ = c.releasePrivateSemanticStateWithSeq(cut)
}

func (c *cowCache) releasePrivateSemanticStateWithSeq(cut *cowReadCut) uint64 {
	var semantic, frozen *rootpublication.SemanticCleanup
	if cut.semanticRootSet != nil {
		semantic = cut.semanticRootSet.Release()
		cut.semanticRootSet = nil
	}
	if cut.frozenSemanticRootSet != nil {
		frozen = cut.frozenSemanticRootSet.Release()
		cut.frozenSemanticRootSet = nil
	}
	var seq uint64
	c.semanticMu.Lock()
	c.enqueueSemanticLocked(semantic)
	c.enqueueSemanticLocked(frozen)
	if semantic != nil || frozen != nil {
		seq = c.semanticEnqueued
	}
	c.semanticMu.Unlock()
	c.wakeSemanticCleanup()
	return seq
}
