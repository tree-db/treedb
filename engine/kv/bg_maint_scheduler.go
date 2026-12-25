package kv

import (
	"context"
	"sync"
)

// maintBand classifies maintenance debt urgency for process-wide admission
// ordering. Higher bands are admitted ahead of lower bands, with strict FIFO
// ordering within each band.
type maintBand int

const (
	maintBandConverged maintBand = 0
	maintBandModerate  maintBand = 1
	maintBandBloated   maintBand = 2

	maintBandCount = 3
)

func normalizeMaintBand(b maintBand) maintBand {
	if b < maintBandConverged {
		return maintBandConverged
	}
	if b > maintBandBloated {
		return maintBandBloated
	}
	return b
}

// maintScheduler is a goroutine-free, reactive process-wide maintenance
// admission queue. Urgent maintBandBloated (Band 2) requests jump ahead of
// maintBandModerate (1) and maintBandConverged (0) requests, while requests
// within the same band are granted in strict FIFO arrival order.
//
// The zero value is ready to use with MaxConcurrentPasses == 1.
type maintScheduler struct {
	mu            sync.Mutex
	maxConcurrent int
	active        int
	queues        [maintBandCount][]*maintTicket

	grantedTotal  uint64
	waitedTotal   uint64
	canceledTotal uint64
}

// maintSchedulerStats reports point-in-time scheduler counters for diagnostics
// and tests.
type maintSchedulerStats struct {
	MaxConcurrentPasses int
	ActivePasses        int
	WaitingPasses       int
	WaitingByBand       [maintBandCount]int
	GrantedTotal        uint64
	WaitedTotal         uint64
	CanceledTotal       uint64
}

func newMaintScheduler(maxConcurrentPasses int) *maintScheduler {
	s := &maintScheduler{}
	s.SetMaxConcurrentPasses(maxConcurrentPasses)
	return s
}

func (s *maintScheduler) effectiveMaxLocked() int {
	if s.maxConcurrent <= 0 {
		return 1
	}
	return s.maxConcurrent
}

func (s *maintScheduler) waitingCountLocked() int {
	total := 0
	for b := range s.queues {
		total += len(s.queues[b])
	}
	return total
}

func (s *maintScheduler) MaxConcurrentPasses() int {
	if s == nil {
		return 1
	}
	s.mu.Lock()
	n := s.effectiveMaxLocked()
	s.mu.Unlock()
	return n
}

func (s *maintScheduler) SetMaxConcurrentPasses(n int) {
	if s == nil {
		return
	}
	if n <= 0 {
		n = 1
	}
	s.mu.Lock()
	s.maxConcurrent = n
	s.dispatchLocked()
	s.mu.Unlock()
}

func (s *maintScheduler) ActivePasses() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	n := s.active
	s.mu.Unlock()
	return n
}

func (s *maintScheduler) WaitingPasses() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	n := s.waitingCountLocked()
	s.mu.Unlock()
	return n
}

func (s *maintScheduler) SnapshotStats() maintSchedulerStats {
	if s == nil {
		return maintSchedulerStats{MaxConcurrentPasses: 1}
	}
	s.mu.Lock()
	var st maintSchedulerStats
	st.MaxConcurrentPasses = s.effectiveMaxLocked()
	st.ActivePasses = s.active
	for b := range s.queues {
		n := len(s.queues[b])
		st.WaitingByBand[b] = n
		st.WaitingPasses += n
	}
	st.GrantedTotal = s.grantedTotal
	st.WaitedTotal = s.waitedTotal
	st.CanceledTotal = s.canceledTotal
	s.mu.Unlock()
	return st
}

// Acquire enqueues a maintenance admission request at the given debt band.
// If a pass slot is immediately available, the returned ticket's Ready()
// channel is already closed and Waited() is false; otherwise Waited() is true
// and Ready() closes reactively when the ticket reaches the head of the queue.
//
// Callers must always call Release() (or Cancel()) once finished or aborted so
// concurrency slots and queue entries are never leaked.
func (s *maintScheduler) Acquire(band maintBand) *maintTicket {
	band = normalizeMaintBand(band)
	ready := make(chan struct{})
	if s == nil {
		close(ready)
		return &maintTicket{band: band, readyCh: ready, granted: true}
	}

	s.mu.Lock()
	t := &maintTicket{
		sched:   s,
		band:    band,
		readyCh: ready,
	}
	if s.active < s.effectiveMaxLocked() && s.waitingCountLocked() == 0 {
		s.active++
		s.grantedTotal++
		t.granted = true
		close(ready)
		s.mu.Unlock()
		return t
	}
	t.waited = true
	s.waitedTotal++
	s.queues[band] = append(s.queues[band], t)
	s.mu.Unlock()
	return t
}

// TryAcquire attempts non-blocking admission when a pass slot is immediately
// available and no tickets are queued. It returns nil without queueing when
// saturated.
func (s *maintScheduler) TryAcquire(band maintBand) *maintTicket {
	band = normalizeMaintBand(band)
	if s == nil {
		ready := make(chan struct{})
		close(ready)
		return &maintTicket{band: band, readyCh: ready, granted: true}
	}
	s.mu.Lock()
	if s.active >= s.effectiveMaxLocked() || s.waitingCountLocked() > 0 {
		s.mu.Unlock()
		return nil
	}
	ready := make(chan struct{})
	close(ready)
	s.active++
	s.grantedTotal++
	t := &maintTicket{
		sched:   s,
		band:    band,
		readyCh: ready,
		granted: true,
	}
	s.mu.Unlock()
	return t
}

func (s *maintScheduler) dispatchLocked() {
	limit := s.effectiveMaxLocked()
	for s.active < limit {
		next := s.popNextLocked()
		if next == nil {
			return
		}
		s.active++
		s.grantedTotal++
		next.granted = true
		close(next.readyCh)
	}
}

func (s *maintScheduler) popNextLocked() *maintTicket {
	for b := int(maintBandBloated); b >= int(maintBandConverged); b-- {
		q := s.queues[b]
		if len(q) == 0 {
			continue
		}
		t := q[0]
		q[0] = nil
		q = q[1:]
		if len(q) == 0 {
			if cap(q) <= 64 {
				s.queues[b] = q[:0]
			} else {
				s.queues[b] = nil
			}
		} else {
			s.queues[b] = q
		}
		return t
	}
	return nil
}

func (s *maintScheduler) removeQueuedLocked(t *maintTicket) bool {
	q := s.queues[t.band]
	for i, cur := range q {
		if cur == t {
			copy(q[i:], q[i+1:])
			q[len(q)-1] = nil
			q = q[:len(q)-1]
			if len(q) == 0 {
				if cap(q) <= 64 {
					s.queues[t.band] = q[:0]
				} else {
					s.queues[t.band] = nil
				}
			} else {
				s.queues[t.band] = q
			}
			return true
		}
	}
	return false
}

type maintTicket struct {
	sched    *maintScheduler
	band     maintBand
	readyCh  chan struct{}
	waited   bool
	granted  bool
	done     bool
	canceled bool
}

func (t *maintTicket) Ready() <-chan struct{} {
	if t == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return t.readyCh
}

func (t *maintTicket) Waited() bool {
	if t == nil {
		return false
	}
	return t.waited
}

func (t *maintTicket) Band() maintBand {
	if t == nil {
		return maintBandConverged
	}
	if t.sched == nil {
		return t.band
	}
	t.sched.mu.Lock()
	b := t.band
	t.sched.mu.Unlock()
	return b
}

func (t *maintTicket) Promote(newBand maintBand) {
	if t == nil || t.sched == nil {
		return
	}
	newBand = normalizeMaintBand(newBand)
	s := t.sched
	s.mu.Lock()
	if !t.done && !t.granted && newBand > t.band {
		if s.removeQueuedLocked(t) {
			t.band = newBand
			s.queues[newBand] = append(s.queues[newBand], t)
		}
	}
	s.mu.Unlock()
}

func (t *maintTicket) Wait(ctx context.Context) error {
	if t == nil {
		return nil
	}
	if ctx == nil {
		<-t.readyCh
		return nil
	}
	select {
	case <-t.readyCh:
		if err := ctx.Err(); err != nil {
			t.Cancel()
			return err
		}
		return nil
	default:
	}
	select {
	case <-t.readyCh:
		return nil
	case <-ctx.Done():
		t.Cancel()
		return ctx.Err()
	}
}

func (t *maintTicket) Cancel() {
	t.finish(true)
}

func (t *maintTicket) Release() {
	t.finish(false)
}

func (t *maintTicket) finish(isCancel bool) {
	if t == nil || t.sched == nil {
		return
	}
	s := t.sched
	s.mu.Lock()
	if t.done {
		s.mu.Unlock()
		return
	}
	t.done = true
	if t.granted {
		if isCancel {
			t.canceled = true
			s.canceledTotal++
		}
		s.active--
		s.dispatchLocked()
		s.mu.Unlock()
		return
	}
	t.canceled = true
	s.canceledTotal++
	s.removeQueuedLocked(t)
	s.mu.Unlock()
}
