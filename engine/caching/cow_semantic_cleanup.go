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
	if c.flushWake == nil && c.closeCleanupDone && c.readClosed.Load() && c.activeCuts.Load() == 0 && c.semanticHead == nil && c.semanticFailed == nil && !c.semanticRunning && (c.prefix == nil || !c.prefix.AcceptedCleanupFailed()) {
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
	// Dedicated semanticCleanupLoop passes its non-zero workerGID and never
	// invokes drainSemanticCleanupWithGID reentrantly from inside a callback.
	// External callers pass workerGID == 0 and must distinguish callback
	// reentry (fail closed immediately) from concurrent drains (wait until
	// semanticRunning clears and LeaveCleanup has executed).
	reentrant := workerGID == 0 && guard != nil && guard.CheckClose() != nil
	entered := false
	defer func() {
		if entered {
			guard.LeaveCleanup()
		}
	}()
	c.semanticMu.Lock()
	if !reentrant && c.semanticRunning {
		c.semanticWaiters++
		for c.semanticRunning {
			c.semanticCond.Wait()
		}
		c.semanticWaiters--
	}
	if c.semanticHead == nil {
		if !c.semanticRunning {
			c.semanticWakePending.Store(false)
		}
		c.semanticMu.Unlock()
		return
	}
	claimedRunning := !c.semanticRunning
	if claimedRunning {
		c.semanticRunning = true
	}
	head := popSemanticBatchLocked(c, semanticCleanupDrainBatch)
	c.semanticMu.Unlock()
	for {
		_, entered = db.finishSemanticCleanupBatch(guard, workerGID, entered, head)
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
			}
			c.semanticWakePending.Store(false)
			if c.semanticWaiters > 0 {
				c.semanticCond.Broadcast()
			}
			c.semanticMu.Unlock()
			return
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

func (db *DB) finishSemanticCleanupBatch(guard *backenddb.OwnedCallbackCloseGuard, workerGID uint64, entered bool, head *rootpublication.SemanticCleanup) (succeeded uint64, enteredOut bool) {
	c := db.cow
	for record := head; record != nil; {
		next := record.Next
		record.Next = nil
		// Guard actual destruction AND the synchronous NotifyError callback. Close
		// from this caller must refuse before public/cache waits on this worker.
		var completion rootpublication.SemanticCleanupCompletion
		var err error
		if !entered {
			err = guard.EnterCleanupWithGoroutineID(workerGID)
			if err == nil {
				entered = true
			}
		}
		if err == nil {
			completion, err = record.Finish()
			if err != nil {
				c.semanticMu.Lock()
				if c.prefix != nil {
					c.prefix.PoisonAccepted(err)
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
			if c.prefix != nil {
				c.prefix.PoisonAccepted(err)
			}
			c.semanticMu.Unlock()
			db.retainOriginalCleanupError(err)
		}
		if err != nil {
			c.semanticMu.Lock()
			// Parking retains this SAME record, Work, failure and charge. Future
			// wakes drain eligible siblings; this record is never runnable again.
			if record.Err == nil {
				record.Err = err
			}
			record.Next = c.semanticFailed
			c.semanticFailed = record
			c.semanticMu.Unlock()
		} else {
			succeeded++
		}
		// The record can be embedded in the refunded EngineVersion. No record
		// or Work access may follow completion of the independent receipt.
		record = nil
		completion.Complete()
		// Publish FIFO progress right after each record completes so waiters
		// targeting an earlier frontier do not stall behind later slow records
		// in the same popped batch.
		c.semanticMu.Lock()
		c.semanticCompleted++
		if c.semanticWaiters > 0 {
			c.semanticCond.Broadcast()
		}
		c.semanticMu.Unlock()
		record = next
	}
	return succeeded, entered
}

// assistSemanticCleanupOnCapacity performs at most one bounded synchronous
// drain batch (or waits for one active drain batch to advance) when a writer
// observes ErrCOWCapacity and retired semantic cleanup records are queued or
// the last detached batch is still in flight. Callers must NOT hold writerMu,
// writeMu, or semanticMu. Returns true only when queued semantic cleanup work
// reclaimed capacity (or an active worker advanced while waiting).
func (db *DB) assistSemanticCleanupOnCapacity() bool {
	if db == nil || db.cow == nil {
		return false
	}
	c := db.cow
	// Never reenter cleanup from inside a cleanup/Finish callback.
	if err := db.ownedCloseGuard.CheckClose(); err != nil {
		return false
	}
	guard := db.ownedCloseGuard
	c.semanticMu.Lock()
	if c.semanticFailed != nil || c.semanticStopped {
		c.semanticMu.Unlock()
		return false
	}
	if c.semanticRunning {
		if c.flushWake == nil {
			c.semanticMu.Unlock()
			return false
		}
		startCompleted := c.semanticCompleted
		c.semanticWaiters++
		if c.semanticHead != nil {
			wakeSemanticCleanup(c.flushWake)
		}
		for c.semanticRunning && c.semanticCompleted == startCompleted && !c.semanticStopped && c.semanticFailed == nil {
			c.semanticCond.Wait()
		}
		c.semanticWaiters--
		progressed := c.semanticCompleted > startCompleted && c.semanticFailed == nil
		c.semanticMu.Unlock()
		return progressed
	}
	if c.semanticHead == nil {
		c.semanticMu.Unlock()
		return false
	}
	c.semanticRunning = true
	head := popSemanticBatchLocked(c, semanticCleanupDrainBatch)
	c.semanticMu.Unlock()

	entered := false
	defer func() {
		if entered {
			guard.LeaveCleanup()
		}
	}()
	var succeeded uint64
	succeeded, entered = db.finishSemanticCleanupBatch(guard, 0, entered, head)
	// Release the cleanup guard lane strictly BEFORE clearing semanticRunning
	// and broadcasting/waking so no waiter or semanticCleanupLoop observes
	// g.cleanup != 0 and fails with ErrDurableRootOwnership.
	if entered {
		entered = false
		guard.LeaveCleanup()
	}

	c.semanticMu.Lock()
	c.semanticRunning = false
	needWake := c.semanticHead != nil || c.readClosed.Load()
	if !needWake {
		c.semanticWakePending.Store(false)
	}
	wake := c.flushWake
	if c.semanticWaiters > 0 {
		c.semanticCond.Broadcast()
	}
	c.semanticMu.Unlock()
	if needWake && wake != nil {
		wakeSemanticCleanup(wake)
	}
	return succeeded > 0
}

// Join only work already transferred after the producer's checkpoint. The
// dedicated FIFO semanticCleanupLoop remains the sole destructor; retained cuts
// and cleanup queued by later producers are outside this fixed frontier.
func (c *cowCache) hasPendingSemanticCleanup() bool {
	if c == nil {
		return false
	}
	c.semanticMu.Lock()
	pending := c.semanticCompleted < c.semanticEnqueued || c.semanticFailed != nil
	c.semanticMu.Unlock()
	return pending
}

func (db *DB) joinSemanticCleanupFrontier() error {
	return db.joinSemanticCleanupFrontierContext(context.Background())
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
	wakeSemanticCleanup(c.flushWake)
	defer func() {
		c.semanticWaiters--
		c.semanticMu.Unlock()
	}()
	for {
		if c.semanticFailed != nil {
			return c.semanticFailed.Err
		}
		if c.semanticCompleted >= target {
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
	if c.semanticFailed == nil && (c.prefix == nil || !c.prefix.AcceptedCleanupFailed()) {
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
	var semantic, frozen *rootpublication.SemanticCleanup
	if cut.semanticRootSet != nil {
		semantic = cut.semanticRootSet.Release()
		cut.semanticRootSet = nil
	}
	if cut.frozenSemanticRootSet != nil {
		frozen = cut.frozenSemanticRootSet.Release()
		cut.frozenSemanticRootSet = nil
	}
	c.semanticMu.Lock()
	c.enqueueSemanticLocked(semantic)
	c.enqueueSemanticLocked(frozen)
	c.semanticMu.Unlock()
	c.wakeSemanticCleanup()
}
