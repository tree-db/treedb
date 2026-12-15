package kv

import (
	"errors"
	"sync"
	"sync/atomic"

	"treedb.dev/engine/caching"
	"treedb.dev/engine/db"
	"treedb.dev/internal/mvccadmission"
)

const (
	// cowPointCombinerMaxBatchOps caps how many concurrent point writes a
	// single flat-combining wave merges into one COW cut / WAL batch frame so
	// latency stays bounded under heavy concurrency.
	cowPointCombinerMaxBatchOps = 128

	// cowPointCombinerMaxBatchBytes caps the total raw key+value payload bytes
	// merged into a single combined wave (well below WAL segment frame caps).
	cowPointCombinerMaxBatchBytes = 256 << 10

	// cowPointCombinerMaxItemBytes keeps oversized point values off the shared
	// combiner so large-value allocations and errors remain isolated per caller.
	cowPointCombinerMaxItemBytes = 16 << 10
)

type cowPointReq struct {
	key              []byte
	val              []byte
	put              bool
	promoted         bool
	announcedDurable bool
	err              error
	wake             chan struct{}
	next             *cowPointReq
}

var cowPointReqPool = sync.Pool{
	New: func() any {
		return &cowPointReq{
			wake: make(chan struct{}, 1),
		}
	},
}

func acquireCOWPointReq(key, val []byte, put bool) *cowPointReq {
	req := cowPointReqPool.Get().(*cowPointReq)
	req.key = key
	req.val = val
	req.put = put
	req.promoted = false
	req.announcedDurable = false
	req.err = nil
	req.next = nil
	return req
}

func releaseCOWPointReq(req *cowPointReq) {
	req.key = nil
	req.val = nil
	req.put = false
	req.promoted = false
	req.announcedDurable = false
	req.err = nil
	req.next = nil
	cowPointReqPool.Put(req)
}

// cowPointCombinerLane implements zero-hop flat combining with direct
// leadership handoff for concurrent public COW point writes.
//
// Invariants:
//   - Solo writers (active == false) incur zero channel hops, zero pool
//     allocations, and zero extra batch overhead: they execute directly on
//     their own stack and clear active before returning.
//   - When concurrent writers arrive while a leader is active, they enqueue in
//     strict FIFO order and park on a pooled buffered channel without holding
//     db.lifecycleMu (preventing any deadlock with Close).
//   - When the leader finishes, if any waiters are queued it directly promotes
//     the FIFO head to be the next leader (direct leadership handoff) and
//     returns immediately to its caller.
//   - The promoted leader drains up to cowPointCombinerMaxBatchOps /
//     cowPointCombinerMaxBatchBytes FIFO requests, executes them as ONE
//     combined COW batch (and ONE combined RawKV Command WAL frame when WAL is
//     enabled), wakes all followers with the shared atomic outcome, and either
//     hands off to the next FIFO head or releases active.
//   - Separate async and sync lanes ensure volatile/relaxed point writes never
//     wait behind explicit SetSync/DeleteSync durability barriers.
type cowPointCombinerLane struct {
	mu     sync.Mutex
	active bool
	head   *cowPointReq
	tail   *cowPointReq
	queued int

	soloOps       atomic.Uint64
	combinedWaves atomic.Uint64
	combinedOps   atomic.Uint64
}

func (l *cowPointCombinerLane) releaseOrHandoffLocked() *cowPointReq {
	if l.head == nil {
		l.active = false
		return nil
	}
	nextLeader := l.head
	l.head = nextLeader.next
	if l.head == nil {
		l.tail = nil
	}
	nextLeader.next = nil
	l.queued--
	nextLeader.promoted = true
	return nextLeader
}

func (l *cowPointCombinerLane) releaseOrHandoff() {
	l.mu.Lock()
	nextLeader := l.releaseOrHandoffLocked()
	l.mu.Unlock()
	if nextLeader != nil {
		nextLeader.wake <- struct{}{}
	}
}

func (l *cowPointCombinerLane) popBatchLocked(leader *cowPointReq, dst []*cowPointReq, maxBytes int) []*cowPointReq {
	dst = append(dst[:0], leader)
	usedBytes := len(leader.key) + len(leader.val) + 32
	for len(dst) < cowPointCombinerMaxBatchOps && l.head != nil {
		next := l.head
		itemBytes := len(next.key) + len(next.val) + 32
		if usedBytes+itemBytes > maxBytes {
			break
		}
		l.head = next.next
		if l.head == nil {
			l.tail = nil
		}
		next.next = nil
		l.queued--
		dst = append(dst, next)
		usedBytes += itemBytes
	}
	return dst
}

// writeCOWPointCombinedAdmitted executes a public COW point Set/Delete/SetSync/
// DeleteSync through the appropriate zero-hop flat combiner lane. Caller holds
// db.lifecycleMu.RLock() on entry; this function always releases it.
func (tdb *DB) writeCOWPointCombinedAdmitted(key, value []byte, put, syncWrite bool) error {
	effectiveSync := syncWrite || (tdb.commandWALCached && tdb.commandWALOrdinaryWriteRequiresSync())
	lane := &tdb.cowPointAsync
	if effectiveSync {
		lane = &tdb.cowPointSync
	}

	// Fast uncontended check under lane.mu while deciding solo vs follower.
	// Release lifecycleMu BEFORE parking as a follower so Close() can never
	// deadlock waiting on lifecycleMu.Lock().
	lane.mu.Lock()
	if !lane.active {
		lane.active = true
		lane.mu.Unlock()
		lane.soloOps.Add(1)

		// Execute the solo op directly on the caller's stack with the exact
		// existing single-op fast path (e.g. WritePrivateCOWInlinePoint on
		// ProfileNoWALFast). For durable Command WAL writes, hand off lane
		// leadership right after submitCOWWrite so queued peers submit into the
		// same group-commit fsync round instead of waiting for our fsync!
		handedOff := false
		handoffOnce := func() {
			if !handedOff {
				handedOff = true
				lane.releaseOrHandoff()
			}
		}
		defer handoffOnce()
		var err error
		if effectiveSync && tdb.commandWALCached {
			err = tdb.writeCOWPointSingleCommandWALAdmitted(key, value, put, syncWrite, effectiveSync, handoffOnce)
		} else {
			err = tdb.writeCOWPointSingleAdmitted(key, value, put, syncWrite, mvccadmission.Input{})
		}
		handoffOnce()
		return err
	}

	// Another leader is active: release lifecycleMu BEFORE blocking so a
	// concurrent Close() can proceed cleanly without deadlocking.
	req := acquireCOWPointReq(key, value, put)
	if effectiveSync && tdb.commandWALCached {
		// Announce durable intent while queued in syncLane so the active
		// group-commit leader never falsely triggers solo-bypass fsync while
		// peer durable writes are already queued behind the combiner!
		tdb.commandWALGroupCommit.durableIntents.Add(1)
		req.announcedDurable = true
	}
	if lane.tail == nil {
		lane.head = req
		lane.tail = req
	} else {
		lane.tail.next = req
		lane.tail = req
	}
	lane.queued++
	lane.mu.Unlock()
	tdb.lifecycleMu.RUnlock()

	<-req.wake
	if !req.promoted {
		err := req.err
		releaseCOWPointReq(req)
		return err
	}

	// Promoted to active leader via direct handoff (lane.active is already true).
	maxBytes := cowPointCombinerMaxBatchBytes
	if tdb.commandWALCached && tdb.commandWALPointMaxPayloadBytes > 0 && tdb.commandWALPointMaxPayloadBytes < int64(maxBytes) {
		maxBytes = int(tdb.commandWALPointMaxPayloadBytes)
	}
	var stackBatch [cowPointCombinerMaxBatchOps]*cowPointReq
	lane.mu.Lock()
	wave := lane.popBatchLocked(req, stackBatch[:0], maxBytes)
	lane.mu.Unlock()

	announcedCount := 0
	for _, r := range wave {
		if r.announcedDurable {
			r.announcedDurable = false
			announcedCount++
		}
	}

	wokenFollowers := false
	handedOff := false
	releasedIntents := false
	releaseWaveIntentsOnce := func() {
		if releasedIntents || announcedCount == 0 {
			return
		}
		releasedIntents = true
		for i := 0; i < announcedCount; i++ {
			tdb.commandWALGroupCommit.releaseDurableIntent()
		}
	}
	handoffOnce := func() {
		releaseWaveIntentsOnce()
		if !handedOff {
			handedOff = true
			lane.releaseOrHandoff()
		}
	}
	defer func() {
		releaseWaveIntentsOnce()
		if !wokenFollowers {
			for _, f := range wave[1:] {
				f.err = db.ErrRecoveryRequired
				f.promoted = false
				f.wake <- struct{}{}
			}
		}
		handoffOnce()
		releaseCOWPointReq(req)
	}()

	var onSubmitted func()
	if effectiveSync && tdb.commandWALCached {
		onSubmitted = handoffOnce
	}
	var err error
	if len(wave) == 1 {
		lane.soloOps.Add(1)
		if admitErr := tdb.beginPublicOperation(); admitErr != nil {
			err = admitErr
		} else if onSubmitted != nil {
			err = tdb.writeCOWPointSingleCommandWALAdmitted(req.key, req.val, req.put, syncWrite, effectiveSync, onSubmitted)
		} else {
			err = tdb.writeCOWPointSingleAdmitted(req.key, req.val, req.put, syncWrite, mvccadmission.Input{})
		}
	} else {
		lane.combinedWaves.Add(1)
		lane.combinedOps.Add(uint64(len(wave)))
		err = tdb.executeCOWPointCombinedWave(wave, syncWrite, effectiveSync, onSubmitted)
	}

	if onSubmitted != nil {
		// Leadership was already handed off after submitCOWWrite (or on error).
		handoffOnce()
		for _, f := range wave[1:] {
			f.err = err
			f.promoted = false
			f.wake <- struct{}{}
		}
		wokenFollowers = true
		return err
	}

	// For non-sync lanes (fast/Set, relaxed/Set), wake completed followers
	// before releasing lane.active so returning workers can immediately enqueue
	// their next op into the following wave rather than alternating solo waves.
	for _, f := range wave[1:] {
		f.err = err
		f.promoted = false
		f.wake <- struct{}{}
	}
	wokenFollowers = true
	handoffOnce()
	return err
}

func (tdb *DB) writeCOWPointSingleCommandWALAdmitted(key, value []byte, put, explicitSync, commandSync bool, onSubmitted func()) error {
	inner := tdb.cached.NewBatchWithSize(1)
	pubBatch := newCommandWALPublicBatch(tdb, inner, 1)
	tdb.lifecycleMu.RUnlock()
	var err error
	if put {
		err = pubBatch.SetView(key, value)
	} else {
		err = pubBatch.DeleteView(key)
	}
	if err == nil {
		err = pubBatch.writeWithCOWOnSubmitted(explicitSync, commandSync, onSubmitted)
	}
	return errors.Join(err, pubBatch.Close())
}

// executeCOWPointCombinedWave applies a FIFO-ordered wave of >= 2 point ops
// inside ONE COW batch (and ONE RawKV Command WAL batch frame when WAL is
// enabled), preserving exact intra-wave last-writer-wins key order and atomic
// batch durability/visibility.
func (tdb *DB) executeCOWPointCombinedWave(wave []*cowPointReq, explicitSync, commandSync bool, onSubmitted func()) error {
	if err := tdb.beginPublicOperation(); err != nil {
		return err
	}
	if tdb.cached == nil || !tdb.cached.COWMode() {
		tdb.lifecycleMu.RUnlock()
		return caching.ErrCOWUnsupported
	}
	inner := tdb.cached.NewBatchWithSize(len(wave))
	var pubBatch *commandWALPublicBatch
	if tdb.commandWALCached {
		pubBatch = newCommandWALPublicBatch(tdb, inner, len(wave))
	}
	tdb.lifecycleMu.RUnlock()

	if pubBatch != nil {
		var err error
		for _, r := range wave {
			if r.put {
				err = pubBatch.SetView(r.key, r.val)
			} else {
				err = pubBatch.DeleteView(r.key)
			}
			if err != nil {
				break
			}
		}
		if err == nil {
			err = pubBatch.writeWithCOWOnSubmitted(explicitSync, commandSync, onSubmitted)
		}
		return errors.Join(err, pubBatch.Close())
	}

	// ProfileNoWALFast (no Command WAL): stage all ops into one COW batch and
	// publish a single cut under writerMu. Followers stay parked until Write
	// and Close finish, so SetViewValidated/DeleteViewValidated views are safe.
	var err error
	for _, r := range wave {
		if r.put {
			err = inner.SetViewValidated(r.key, r.val)
		} else {
			err = inner.DeleteViewValidated(r.key)
		}
		if err != nil {
			break
		}
	}
	if err == nil {
		if explicitSync {
			err = inner.WriteSync()
		} else {
			err = inner.Write()
		}
	}
	return errors.Join(err, inner.Close())
}
