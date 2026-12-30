package caching

import (
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
)

const (
	defaultCOWWaveWorkerMax       = 16
	defaultCOWWaveWorkerThreshold = 64
)

var errCOWWaveGoexit = errors.New("treedb: cow wave task exited via runtime.Goexit")

type cowWaveWorkerState struct {
	wake chan struct{}
	dead atomic.Bool
	_    [55]byte
}

// cowWaveWorkerPool executes indexed intra-wave tasks across a bounded set of
// lazily spawned persistent worker goroutines. Small waves bypass inline on the
// caller goroutine with zero allocations and zero wakeups.
type cowWaveWorkerPool struct {
	maxWorkers int
	threshold  int

	closedAtomic  atomic.Bool
	spawnedAtomic atomic.Int32

	// runMu serializes active waves and coordinates lazy startup with Close.
	runMu   sync.Mutex
	closed  bool
	spawned int
	stopCh  chan struct{}
	doneCh  chan struct{}
	wg      sync.WaitGroup
	workers []cowWaveWorkerState

	// Active wave descriptor: immutable between leader publish (before sending
	// on workers[i].wake) and leader completion (after remaining reaches 0).
	fn       func(taskIdx int)
	numTasks int64

	// Hot shared task-stealing cursor isolated on its own cache line.
	_        [56]byte
	nextTask atomic.Int64

	// Completion barrier counter isolated on its own cache line.
	_         [56]byte
	remaining atomic.Int64

	// First-panic capture: written only by the winning CAS inside runWaveTasks
	// and read by the leader strictly after remaining reaches 0.
	hasPanic   atomic.Bool
	panicValue any

	// Observability and COWBudget accounting for retained pool/worker memory.
	dispatches      atomic.Uint64
	onDispatch      *atomic.Uint64
	budget          *memtable.COWBudget
	poolLease       memtable.COWExternalLease
	hasPoolLease    bool
	workersLease    memtable.COWExternalLease
	hasWorkersLease bool
}

func cowWaveWorkerPoolStructCharge() uint64 {
	return memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowWaveWorkerPool{})))
}

func cowWaveWorkerPoolWorkersCharge(maxWorkers int) uint64 {
	helpers := maxWorkers - 1
	if helpers <= 0 {
		return 0
	}
	// Charge the workers slice plus conservative hchan allocations for
	// stopCh, doneCh, and one buffered wake channel per helper goroutine.
	return memtable.COWAllocationCharge(uint64(helpers)*uint64(unsafe.Sizeof(cowWaveWorkerState{}))) +
		uint64(helpers+2)*memtable.COWAllocationCharge(128)
}

func newCOWWaveWorkerPool(maxWorkers, threshold int) *cowWaveWorkerPool {
	return newCOWWaveWorkerPoolWithBudget(maxWorkers, threshold, nil)
}

func newCOWWaveWorkerPoolWithBudget(maxWorkers, threshold int, budget *memtable.COWBudget) *cowWaveWorkerPool {
	if maxWorkers <= 0 {
		maxWorkers = runtime.GOMAXPROCS(0)
	}
	if maxWorkers < 1 {
		maxWorkers = 1
	} else if maxWorkers > defaultCOWWaveWorkerMax {
		maxWorkers = defaultCOWWaveWorkerMax
	}
	if threshold <= 0 {
		threshold = defaultCOWWaveWorkerThreshold
	}
	var (
		poolLease    memtable.COWExternalLease
		hasPoolLease bool
	)
	if budget != nil {
		var err error
		poolLease, err = budget.AcquireExternalValue(cowWaveWorkerPoolStructCharge())
		if err != nil {
			// Fall back to inline execution rather than failing DB open.
			return nil
		}
		hasPoolLease = true
	}
	return &cowWaveWorkerPool{
		maxWorkers:   maxWorkers,
		threshold:    threshold,
		budget:       budget,
		poolLease:    poolLease,
		hasPoolLease: hasPoolLease,
	}
}

func (p *cowWaveWorkerPool) dispatchCount() uint64 {
	if p == nil {
		return 0
	}
	return p.dispatches.Load()
}

func (p *cowWaveWorkerPool) spawnedCount() int {
	if p == nil {
		return 0
	}
	return int(p.spawnedAtomic.Load())
}

// Run executes fn(0..numTasks-1). When p is nil, closed, single-worker,
// numTasks <= 1, or totalWork < threshold, all tasks run synchronously on the
// caller goroutine with zero synchronization overhead.
//
// If any task panics, Run waits for all participating workers in the current
// wave to finish their active task before re-panicking the first captured value
// on the caller goroutine.
func (p *cowWaveWorkerPool) Run(numTasks, totalWork int, fn func(taskIdx int)) {
	if numTasks <= 0 || fn == nil {
		return
	}
	if p == nil || numTasks == 1 || totalWork < p.threshold || p.maxWorkers <= 1 || p.closedAtomic.Load() {
		for i := 0; i < numTasks; i++ {
			fn(i)
		}
		return
	}
	p.runParallel(numTasks, fn)
}

//go:noinline
func (p *cowWaveWorkerPool) runParallel(numTasks int, fn func(taskIdx int)) {
	p.runMu.Lock()
	if p.closed {
		p.runMu.Unlock()
		for i := 0; i < numTasks; i++ {
			fn(i)
		}
		return
	}

	wantHelpers := numTasks - 1
	if limit := p.maxWorkers - 1; wantHelpers > limit {
		wantHelpers = limit
	}
	if p.stopCh == nil {
		if p.budget != nil {
			lease, err := p.budget.AcquireExternalValue(cowWaveWorkerPoolWorkersCharge(p.maxWorkers))
			if err != nil {
				// Fall back inline when retained worker memory cannot be admitted.
				p.runMu.Unlock()
				for i := 0; i < numTasks; i++ {
					fn(i)
				}
				return
			}
			p.workersLease = lease
			p.hasWorkersLease = true
		}
		p.stopCh = make(chan struct{})
		p.doneCh = make(chan struct{}, 1)
		p.workers = make([]cowWaveWorkerState, p.maxWorkers-1)
	}
	for p.spawned < wantHelpers {
		idx := p.spawned
		p.workers[idx].wake = make(chan struct{}, 1)
		p.spawned++
		p.spawnedAtomic.Store(int32(p.spawned))
		p.wg.Add(1)
		go p.workerLoop(idx)
	}

	for i := 0; i < wantHelpers; i++ {
		if p.workers[i].dead.Load() {
			p.workers[i].dead.Store(false)
			p.workers[i].wake = make(chan struct{}, 1)
			p.wg.Add(1)
			go p.workerLoop(i)
		}
	}

	p.fn = fn
	p.numTasks = int64(numTasks)
	p.nextTask.Store(0)
	p.hasPanic.Store(false)
	p.panicValue = nil
	p.remaining.Store(int64(wantHelpers + 1))

	for i := 0; i < wantHelpers; i++ {
		p.workers[i].wake <- struct{}{}
	}
	p.dispatches.Add(1)
	if p.onDispatch != nil {
		p.onDispatch.Add(1)
	}

	leaderFinished := false
	defer func() {
		if !leaderFinished {
			// Leader is unwinding via runtime.Goexit(); wait for all active
			// helpers before clearing wave state and releasing runMu so no
			// helper outlives the wave or deadlocks subsequent Run/Close calls.
			if p.remaining.Add(-1) != 0 {
				<-p.doneCh
			}
			p.fn = nil
			p.panicValue = nil
			p.runMu.Unlock()
		}
	}()

	p.runWaveTasks()
	if p.remaining.Add(-1) != 0 {
		<-p.doneCh
	}

	panicked := p.hasPanic.Load()
	pv := p.panicValue
	p.fn = nil
	p.panicValue = nil
	leaderFinished = true
	p.runMu.Unlock()

	if panicked {
		panic(pv)
	}
}

func (p *cowWaveWorkerPool) recordPanic(r any) {
	if p.hasPanic.CompareAndSwap(false, true) {
		p.panicValue = r
	}
}

func (p *cowWaveWorkerPool) runWaveTasks() {
	normalReturn := false
	innerFinished := false
	var panicVal any
	defer func() {
		if !innerFinished {
			// runtime.Goexit() bypasses recover() and skips code after the inner func().
			p.recordPanic(errCOWWaveGoexit)
			p.nextTask.Store(p.numTasks)
		}
	}()
	func() {
		defer func() {
			if !normalReturn {
				panicVal = recover()
			}
		}()
		fn := p.fn
		n := p.numTasks
		for {
			idx := p.nextTask.Add(1) - 1
			if idx >= n {
				normalReturn = true
				return
			}
			fn(int(idx))
		}
	}()
	innerFinished = true
	if !normalReturn {
		// Real panic (including panic(nil) under GODEBUG=panicnil=1).
		p.recordPanic(panicVal)
		p.nextTask.Store(p.numTasks)
	}
}

func (p *cowWaveWorkerPool) runWaveWithBarrier(idx int) {
	completed := false
	defer func() {
		if !completed {
			// Worker is unwinding via runtime.Goexit(); mark its slot dead so
			// the next wave respawns it before sending on wake.
			p.workers[idx].dead.Store(true)
		}
		if p.remaining.Add(-1) == 0 {
			p.doneCh <- struct{}{}
		}
	}()
	p.runWaveTasks()
	completed = true
}

func (p *cowWaveWorkerPool) workerLoop(idx int) {
	defer p.wg.Done()
	wake := p.workers[idx].wake
	stop := p.stopCh
	for {
		select {
		case <-wake:
			p.runWaveWithBarrier(idx)
		case <-stop:
			return
		}
	}
}

// ReleaseIdle stops idle worker goroutines and refunds their retained
// workersLease while keeping poolLease alive so the pool can lazily restart on
// a later large wave. It uses TryLock so it never blocks an active wave or
// deadlocks if invoked re-entrantly.
func (p *cowWaveWorkerPool) ReleaseIdle() bool {
	if p == nil || p.closedAtomic.Load() {
		return false
	}
	if !p.runMu.TryLock() {
		return false
	}
	if p.closed || p.stopCh == nil {
		p.runMu.Unlock()
		return false
	}
	close(p.stopCh)
	p.wg.Wait()
	p.stopCh = nil
	p.doneCh = nil
	p.workers = nil
	p.spawned = 0
	p.spawnedAtomic.Store(0)
	var (
		lease    memtable.COWExternalLease
		hasLease bool
	)
	if p.hasWorkersLease {
		lease = p.workersLease
		p.workersLease = memtable.COWExternalLease{}
		p.hasWorkersLease = false
		hasLease = true
	}
	p.runMu.Unlock()
	if hasLease {
		lease.Close()
	}
	return true
}

// tryBeginIdleClose transitions an idle pool to closed without blocking an
// active wave or re-entrant caller. Callers that receive true must call
// closeAndReportRefunded to join any stopped workers and refund leases.
func (p *cowWaveWorkerPool) tryBeginIdleClose() bool {
	if p == nil || p.closedAtomic.Load() {
		return false
	}
	if !p.runMu.TryLock() {
		return false
	}
	if p.closed {
		p.runMu.Unlock()
		return false
	}
	p.closed = true
	p.closedAtomic.Store(true)
	if p.stopCh != nil {
		close(p.stopCh)
	}
	p.runMu.Unlock()
	return true
}

// Close idempotently stops and joins all spawned worker goroutines and refunds
// any COWBudget leases retained by the pool. Any subsequent Run calls execute
// synchronously on the caller goroutine.
func (p *cowWaveWorkerPool) Close() {
	_ = p.closeAndReportRefunded()
}

func (p *cowWaveWorkerPool) closeAndReportRefunded() bool {
	if p == nil {
		return false
	}
	p.runMu.Lock()
	if !p.closed {
		p.closed = true
		p.closedAtomic.Store(true)
		if p.stopCh != nil {
			close(p.stopCh)
		}
	}
	p.runMu.Unlock()
	p.wg.Wait()

	var (
		workersLease    memtable.COWExternalLease
		hasWorkersLease bool
		poolLease       memtable.COWExternalLease
		hasPoolLease    bool
	)
	p.runMu.Lock()
	p.workers = nil
	p.stopCh = nil
	p.doneCh = nil
	if p.hasWorkersLease {
		workersLease = p.workersLease
		p.workersLease = memtable.COWExternalLease{}
		p.hasWorkersLease = false
		hasWorkersLease = true
	}
	if p.hasPoolLease {
		poolLease = p.poolLease
		p.poolLease = memtable.COWExternalLease{}
		p.hasPoolLease = false
		hasPoolLease = true
	}
	p.runMu.Unlock()
	if hasWorkersLease {
		workersLease.Close()
	}
	if hasPoolLease {
		poolLease.Close()
	}
	return hasWorkersLease || hasPoolLease
}

func (c *cowCache) waveWorkersAvailable() bool {
	if c == nil || runtime.GOMAXPROCS(0) <= 1 {
		return false
	}
	if c.waveWorkers.Load() != nil {
		return true
	}
	c.waveWorkersMu.Lock()
	ok := c.waveWorkersEnabled && !c.waveWorkersClosed
	c.waveWorkersMu.Unlock()
	return ok
}

func (c *cowCache) ensureWaveWorkers() *cowWaveWorkerPool {
	if c == nil {
		return nil
	}
	if p := c.waveWorkers.Load(); p != nil {
		return p
	}
	if runtime.GOMAXPROCS(0) <= 1 {
		return nil
	}
	c.waveWorkersMu.Lock()
	defer c.waveWorkersMu.Unlock()
	if c.waveWorkersClosed || !c.waveWorkersEnabled {
		return nil
	}
	if p := c.waveWorkers.Load(); p != nil {
		return p
	}
	maxWorkers := runtime.GOMAXPROCS(0)
	if maxWorkers <= 1 {
		return nil
	}
	p := newCOWWaveWorkerPoolWithBudget(maxWorkers, defaultCOWWaveWorkerThreshold, c.budget)
	if p == nil {
		return nil
	}
	p.onDispatch = &c.waveWorkersDispatches
	c.waveWorkers.Store(p)
	return p
}

func (c *cowCache) runWave(numTasks, totalWork int, fn func(taskIdx int)) {
	if numTasks <= 0 || fn == nil {
		return
	}
	if c == nil || numTasks == 1 || totalWork < defaultCOWWaveWorkerThreshold || runtime.GOMAXPROCS(0) <= 1 {
		for i := 0; i < numTasks; i++ {
			fn(i)
		}
		return
	}
	p := c.ensureWaveWorkers()
	if p == nil {
		for i := 0; i < numTasks; i++ {
			fn(i)
		}
		return
	}
	p.Run(numTasks, totalWork, fn)
}

func (c *cowCache) reclaimGen() uint64 {
	if c == nil {
		return 0
	}
	return c.waveWorkersReclaimGen.Load()
}

func (c *cowCache) WaveWorkerReclaimGen() uint64 {
	return c.reclaimGen()
}

func (c *cowCache) ReleaseIdleWaveWorkersSince(genBefore uint64) bool {
	return c.releaseIdleWaveWorkersSince(genBefore)
}

func (c *cowCache) releaseIdleWaveWorkers() bool {
	return c.releaseIdleWaveWorkersSince(c.reclaimGen())
}

func (c *cowCache) releaseIdleWaveWorkersSince(genBefore uint64) bool {
	if c == nil {
		return false
	}
	if c.waveWorkers.Load() == nil && c.waveWorkersReclaiming.Load() == 0 {
		return c.waveWorkersReclaimGen.Load() != genBefore
	}
	c.waveWorkersMu.Lock()
	if c.waveWorkersReclaimGen.Load() != genBefore {
		c.waveWorkersMu.Unlock()
		return true
	}
	p := c.waveWorkers.Load()
	if p == nil || !p.tryBeginIdleClose() {
		c.waveWorkersMu.Unlock()
		return false
	}
	// Preserve ordering: mark reclaiming BEFORE clearing waveWorkers, and bump
	// reclaimGen BEFORE decrementing reclaiming so concurrent callers never
	// miss an in-flight or just-finished refund.
	c.waveWorkersReclaiming.Add(1)
	c.waveWorkers.Store(nil)
	refunded := p.closeAndReportRefunded()
	if refunded {
		c.waveWorkersReclaimGen.Add(1)
	}
	c.waveWorkersReclaiming.Add(-1)
	c.waveWorkersMu.Unlock()
	return refunded
}

func (c *cowCache) closeWaveWorkers() {
	if c == nil {
		return
	}
	c.waveWorkersMu.Lock()
	c.waveWorkersClosed = true
	p := c.waveWorkers.Swap(nil)
	c.waveWorkersMu.Unlock()
	if p != nil {
		p.Close()
	}
}

func (c *cowCache) acquireExternal(bytes uint64) (*memtable.COWExternalLease, error) {
	gen := c.reclaimGen()
	lease, err := c.budget.AcquireExternal(bytes)
	if errors.Is(err, memtable.ErrCOWCapacity) && c.releaseIdleWaveWorkersSince(gen) {
		lease, err = c.budget.AcquireExternal(bytes)
	}
	return lease, err
}

func (c *cowCache) acquireExternalValue(bytes uint64) (memtable.COWExternalLease, error) {
	gen := c.reclaimGen()
	lease, err := c.budget.AcquireExternalValue(bytes)
	if errors.Is(err, memtable.ErrCOWCapacity) && c.releaseIdleWaveWorkersSince(gen) {
		lease, err = c.budget.AcquireExternalValue(bytes)
	}
	return lease, err
}

func (c *cowCache) acquireExternalResizableValue(bytes uint64) (memtable.COWExternalLease, error) {
	gen := c.reclaimGen()
	lease, err := c.budget.AcquireExternalResizableValue(bytes)
	if errors.Is(err, memtable.ErrCOWCapacity) && c.releaseIdleWaveWorkersSince(gen) {
		lease, err = c.budget.AcquireExternalResizableValue(bytes)
	}
	return lease, err
}

func (c *cowCache) admitNativeBytes(bytes uint64) (backenddb.NativeAllocationReceipt, error) {
	gen := c.reclaimGen()
	lease, err := c.budget.AdmitNativeBytes(bytes)
	if errors.Is(err, memtable.ErrCOWCapacity) && c.releaseIdleWaveWorkersSince(gen) {
		lease, err = c.budget.AdmitNativeBytes(bytes)
	}
	return lease, err
}
