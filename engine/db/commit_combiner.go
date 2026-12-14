package db

import (
	"errors"
	"sync"

	"treedb.dev/internal/mvccadmission"
)

const (
	commitCombineQueueCap = 4096
	commitCombineMaxBatch = 64
)

var errCommitCombinerClosed = errors.New("treedb: commit combiner closed")

type commitCombineReq struct {
	input   mvccadmission.Input
	key     []byte
	value   []byte
	del     bool
	sync    bool
	handoff bool
	result  chan error
}

var commitCombineReqPool = sync.Pool{
	New: func() any {
		return &commitCombineReq{
			result: make(chan error, 1),
		}
	},
}

func getCommitCombineReq() *commitCombineReq {
	return commitCombineReqPool.Get().(*commitCombineReq)
}

func putCommitCombineReq(req *commitCombineReq) {
	if req == nil {
		return
	}
	req.input = mvccadmission.Input{}
	req.key = nil
	req.value = nil
	req.del = false
	req.sync = false
	req.handoff = false
	commitCombineReqPool.Put(req)
}

func (db *DB) startCommitCombiner() {
	if db == nil || db.readOnly {
		return
	}
	db.combineMu.Lock()
	defer db.combineMu.Unlock()
	if db.combineActive || db.combineClosing {
		return
	}
	if db.combineCond == nil {
		db.combineCond = sync.NewCond(&db.combineMu)
	}
	db.combineActive = true
	db.combineClosing = false
	db.combineQueueCap = commitCombineQueueCap
	db.combineQueue = db.combineQueue[:0]
	db.combineQueueHead = 0
}

func (db *DB) stopCommitCombiner() {
	if db == nil {
		return
	}
	db.combineMu.Lock()
	if !db.combineActive && !db.combineClosing && !db.combineLeaderActive && db.combineQueueLenLocked() == 0 {
		db.combineMu.Unlock()
		return
	}
	if db.combineCond == nil {
		db.combineCond = sync.NewCond(&db.combineMu)
	}
	db.combineActive = false
	db.combineClosing = true
	if !db.combineLeaderActive {
		db.drainCombinedLocked(errCommitCombinerClosed)
	}
	for db.combineLeaderActive || db.combineQueueLenLocked() > 0 {
		db.combineCond.Wait()
	}
	db.combineClosing = false
	db.combineQueue = nil
	db.combineQueueHead = 0
	db.combineQueueCap = 0
	db.combineMu.Unlock()
}

func (db *DB) combineQueueLenLocked() int {
	return len(db.combineQueue) - db.combineQueueHead
}

func (db *DB) enqueueCombinedLocked(req *commitCombineReq) {
	if db.combineQueueLenLocked() == 0 {
		db.combineQueue = db.combineQueue[:0]
		db.combineQueueHead = 0
	} else if db.combineQueueHead > 0 && len(db.combineQueue) == cap(db.combineQueue) {
		n := copy(db.combineQueue, db.combineQueue[db.combineQueueHead:])
		clear(db.combineQueue[n:])
		db.combineQueue = db.combineQueue[:n]
		db.combineQueueHead = 0
	}
	db.combineQueue = append(db.combineQueue, req)
}

func (db *DB) writeViaCommitCombiner(key, value []byte, del, sync bool) (bool, error) {
	return db.writeViaCommitCombinerWithMVCCInput(key, value, del, sync, mvccadmission.Input{})
}

func (db *DB) writeViaCommitCombinerWithMVCCInput(key, value []byte, del, sync bool, input mvccadmission.Input) (bool, error) {
	if db == nil {
		return true, errors.New("missing db")
	}
	if db.readOnly {
		return true, ErrReadOnly
	}
	if err := db.publicationPoisonedError(); err != nil {
		return true, err
	}

	db.combineMu.Lock()
	if db.combineClosing {
		db.combineMu.Unlock()
		return true, errCommitCombinerClosed
	}
	if !db.combineActive {
		db.combineMu.Unlock()
		return false, nil
	}

	// Uncontended zero-hop leader fast path: execute inline on the caller's own
	// goroutine with zero request allocation, zero slice copies, and zero
	// channel hops, then hand off leadership to the next queued peer (if any)
	// so this caller returns immediately without starvation.
	if !db.combineLeaderActive && db.combineQueueLenLocked() == 0 {
		db.combineLeaderActive = true
		db.combineMu.Unlock()

		leaderFinished := false
		defer func() {
			if !leaderFinished {
				db.combineMu.Lock()
				db.drainCombinedLocked(errCommitCombinerClosed)
				db.combineLeaderActive = false
				if db.combineCond != nil {
					db.combineCond.Broadcast()
				}
				db.combineMu.Unlock()
			}
		}()

		err := db.writeSingleKVViewWithMVCCInput(key, value, del, sync, input)
		db.releaseOrHandoffCommitLeader()
		leaderFinished = true
		return true, err
	}

	// Queue saturation fallback: avoid pooling/queuing overhead when full and
	// let caller use the direct write path.
	if db.combineQueueCap <= 0 || db.combineQueueLenLocked() >= db.combineQueueCap {
		db.combineMu.Unlock()
		return false, nil
	}

	req := getCommitCombineReq()
	req.input = input
	req.key = key
	if !del {
		req.value = value
	} else {
		req.value = nil
	}
	req.del = del
	req.sync = sync
	req.handoff = false
	db.enqueueCombinedLocked(req)
	db.combineMu.Unlock()

	// Synchronous drain-before-return lifetime contract: every admitted waiter
	// blocks until either an active leader (or stopCommitCombiner) delivers its
	// completion result, or leadership is handed off to this goroutine to commit
	// a single bounded batch (including itself) and return immediately.
	err := <-req.result
	if req.handoff {
		err = db.runHandedOffCommitLeader(req)
	}
	putCommitCombineReq(req)
	return true, err
}

func (db *DB) popCombinedHeadLocked() *commitCombineReq {
	for db.combineQueueLenLocked() > 0 {
		req := db.combineQueue[db.combineQueueHead]
		db.combineQueue[db.combineQueueHead] = nil
		db.combineQueueHead++
		if db.combineQueueHead == len(db.combineQueue) {
			db.combineQueue = db.combineQueue[:0]
			db.combineQueueHead = 0
		}
		if req != nil {
			return req
		}
	}
	return nil
}

// releaseOrHandoffCommitLeader finishes a leader's turn. If peers are already
// queued and the combiner is not closing, leadership transfers directly to the
// head waiter so the current leader returns without starvation while the next
// leader harvests a bounded combined batch (itself plus queued peers).
func (db *DB) releaseOrHandoffCommitLeader() {
	db.combineMu.Lock()
	if db.combineClosing {
		db.drainCombinedLocked(errCommitCombinerClosed)
		db.combineLeaderActive = false
		if db.combineCond != nil {
			db.combineCond.Broadcast()
		}
		db.combineMu.Unlock()
		return
	}
	if next := db.popCombinedHeadLocked(); next != nil {
		// Ownership of combineLeaderActive transfers directly to next.
		next.handoff = true
		db.combineMu.Unlock()
		next.result <- nil
		return
	}
	db.combineLeaderActive = false
	if db.combineCond != nil {
		db.combineCond.Broadcast()
	}
	db.combineMu.Unlock()
}

func (db *DB) runHandedOffCommitLeader(self *commitCombineReq) error {
	leaderFinished := false
	var batch []*commitCombineReq
	defer func() {
		if !leaderFinished {
			// batch[0] is the leader's own request. Entries already notified are nil.
			if len(batch) > 1 {
				db.finishCombined(batch[1:], errCommitCombinerClosed)
			}
			db.combineMu.Lock()
			db.drainCombinedLocked(errCommitCombinerClosed)
			db.combineLeaderActive = false
			if db.combineCond != nil {
				db.combineCond.Broadcast()
			}
			db.combineMu.Unlock()
		}
	}()

	var scratch [commitCombineMaxBatch]*commitCombineReq
	db.combineMu.Lock()
	if db.combineClosing {
		db.drainCombinedLocked(errCommitCombinerClosed)
		db.combineLeaderActive = false
		if db.combineCond != nil {
			db.combineCond.Broadcast()
		}
		leaderFinished = true
		db.combineMu.Unlock()
		return errCommitCombinerClosed
	}
	scratch[0] = self
	batch = db.collectCombinedBatchLocked(scratch[:1])
	db.combineMu.Unlock()

	err := db.applyCombinedBatch(batch)
	if len(batch) > 1 {
		db.finishCombined(batch[1:], err)
	}
	batch[0] = nil

	db.releaseOrHandoffCommitLeader()
	leaderFinished = true
	return err
}

func (db *DB) runCommitCombinerLeaderDrain() {
	var scratch [commitCombineMaxBatch]*commitCombineReq
	var batch []*commitCombineReq
	leaderReleased := false
	defer func() {
		if !leaderReleased {
			if len(batch) > 0 {
				db.finishCombined(batch, errCommitCombinerClosed)
			}
			db.combineMu.Lock()
			db.drainCombinedLocked(errCommitCombinerClosed)
			db.combineLeaderActive = false
			if db.combineCond != nil {
				db.combineCond.Broadcast()
			}
			db.combineMu.Unlock()
		}
	}()

	for {
		db.combineMu.Lock()
		if db.combineClosing {
			db.drainCombinedLocked(errCommitCombinerClosed)
			db.combineLeaderActive = false
			if db.combineCond != nil {
				db.combineCond.Broadcast()
			}
			leaderReleased = true
			db.combineMu.Unlock()
			return
		}
		if db.combineQueueLenLocked() == 0 {
			db.combineLeaderActive = false
			if db.combineCond != nil {
				db.combineCond.Broadcast()
			}
			leaderReleased = true
			db.combineMu.Unlock()
			return
		}
		batch = db.collectCombinedBatchLocked(scratch[:0])
		db.combineMu.Unlock()

		err := db.applyCombinedBatch(batch)
		db.finishCombined(batch, err)
		batch = nil
	}
}

func (db *DB) writeSingleKV(key, value []byte, del, sync bool) error {
	return db.writeSingleKVWithMVCCInput(key, value, del, sync, mvccadmission.Input{})
}

func (db *DB) writeSingleKVWithMVCCInput(key, value []byte, del, sync bool, input mvccadmission.Input) error {
	b := db.NewBatch().(*Batch)
	var err error
	if del {
		err = b.batch.Delete(key)
	} else {
		err = b.batch.SetWithMVCCInput(key, value, input)
	}
	if err == nil {
		if sync {
			err = b.WriteSync()
		} else {
			err = b.Write()
		}
	}
	if closeErr := b.Close(); err == nil {
		err = closeErr
	}
	return err
}

func (db *DB) writeSingleKVViewWithMVCCInput(key, value []byte, del, sync bool, input mvccadmission.Input) error {
	b := db.newBatchWithEntryReserve(1).(*Batch)
	var err error
	if del {
		err = b.DeleteView(key)
	} else {
		err = b.batch.SetViewWithMVCCInput(key, value, input)
	}
	if err == nil {
		if sync {
			err = b.WriteSync()
		} else {
			err = b.Write()
		}
	}
	if closeErr := b.Close(); err == nil {
		err = closeErr
	}
	return err
}

func (db *DB) applyCombinedBatch(batch []*commitCombineReq) error {
	if len(batch) == 0 {
		return nil
	}
	anySync := false
	b := db.newBatchWithEntryReserve(len(batch)).(*Batch)
	for _, req := range batch {
		if req == nil {
			continue
		}
		var err error
		if req.del {
			err = b.DeleteView(req.key)
		} else {
			// Callers block synchronously until finishCombined delivers their
			// result, so borrowed key/value/input slices remain valid for SetView.
			err = b.batch.SetViewWithMVCCInput(req.key, req.value, req.input)
		}
		if err != nil {
			_ = b.Close()
			return err
		}
		if req.sync {
			anySync = true
		}
	}
	var err error
	if anySync {
		err = b.WriteSync()
	} else {
		err = b.Write()
	}
	if closeErr := b.Close(); err == nil {
		err = closeErr
	}
	return err
}

func (db *DB) finishCombined(batch []*commitCombineReq, err error) {
	for i, req := range batch {
		if req == nil {
			continue
		}
		req.result <- err
		// Application and result delivery are the final consumers. Do not retain
		// request pointers in the leader's reusable batch storage.
		batch[i] = nil
	}
}

func (db *DB) drainCombinedLocked(err error) {
	for i := db.combineQueueHead; i < len(db.combineQueue); i++ {
		if req := db.combineQueue[i]; req != nil {
			req.result <- err
			db.combineQueue[i] = nil
		}
	}
	db.combineQueue = db.combineQueue[:0]
	db.combineQueueHead = 0
}

// collectCombinedBatchLocked harvests only work already queued up to
// commitCombineMaxBatch in FIFO order. It never waits for a speculative arrival.
func (db *DB) collectCombinedBatchLocked(dst []*commitCombineReq) []*commitCombineReq {
	avail := db.combineQueueLenLocked()
	if avail == 0 {
		return dst
	}
	room := commitCombineMaxBatch - len(dst)
	if room <= 0 {
		return dst
	}
	n := avail
	if n > room {
		n = room
	}
	head := db.combineQueueHead
	for i := 0; i < n; i++ {
		if req := db.combineQueue[head+i]; req != nil {
			dst = append(dst, req)
		}
		db.combineQueue[head+i] = nil
	}
	db.combineQueueHead = head + n
	if db.combineQueueHead == len(db.combineQueue) {
		db.combineQueue = db.combineQueue[:0]
		db.combineQueueHead = 0
	} else if db.combineQueueHead >= 256 && db.combineQueueHead*2 >= len(db.combineQueue) {
		rem := copy(db.combineQueue, db.combineQueue[db.combineQueueHead:])
		clear(db.combineQueue[rem:])
		db.combineQueue = db.combineQueue[:rem]
		db.combineQueueHead = 0
	}
	return dst
}
