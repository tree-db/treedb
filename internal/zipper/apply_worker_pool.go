package zipper

import (
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
)

var errApplyWorkerPoolClosed = errors.New("zipper: apply worker pool closed")

type applyWorkerPoolTask struct {
	run      *applyWorkerPoolRun
	workerID int
}

type applyWorkerPoolRun struct {
	count   int
	workers int
	fn      func(workerID, job int)
	seeded  bool
	next    atomic.Int64
	wg      sync.WaitGroup
}

// ApplyWorkerPool is a small reusable worker pool for opt-in flush/apply COW
// work. It runs caller-supplied jobs to completion before Run returns; it does
// not own durable output, publish roots, or cancel in-flight work on first error.
// Callers are responsible for collecting worker-local errors/stats and for
// discarding unpublished output on guarded-publish failure.
type ApplyWorkerPool struct {
	tasks      chan applyWorkerPoolTask
	maxWorkers int

	mu      sync.Mutex
	started int
	closed  bool
	wg      sync.WaitGroup
}

// NewApplyWorkerPool configures a reusable worker pool bounded to workers
// goroutines across apply attempts, spawning worker goroutines lazily on first
// parallel Run demand. Values <=0 create a 1-worker bounded pool; callers
// normally avoid constructing a pool unless configured concurrency is >1.
func NewApplyWorkerPool(workers int) *ApplyWorkerPool {
	if workers < 1 {
		workers = 1
	}
	buf := workers * 4
	if buf < 16 {
		buf = 16
	}
	return &ApplyWorkerPool{
		tasks:      make(chan applyWorkerPoolTask, buf),
		maxWorkers: workers,
	}
}

// MaxWorkers returns the maximum worker concurrency configured on p (or 0 when
// p is nil).
func (p *ApplyWorkerPool) MaxWorkers() int {
	if p == nil {
		return 0
	}
	return p.maxWorkers
}

var (
	sharedApplyWorkerPoolMu   sync.Mutex
	sharedApplyWorkerPoolRefs int
	sharedApplyWorkerPool     *ApplyWorkerPool
)

func sharedApplyWorkerPoolMaxWorkers() int {
	procs := runtime.GOMAXPROCS(0)
	if procs < 1 {
		return 1
	}
	return procs
}

// AcquireSharedApplyWorkerPool returns a ref-counted process-wide
// ApplyWorkerPool bounded to GOMAXPROCS workers and an idempotent release
// callback. When the last holder calls release, the shared pool closes and
// joins any spawned worker goroutines so leak checks observe zero residual
// goroutines.
func AcquireSharedApplyWorkerPool() (*ApplyWorkerPool, func()) {
	sharedApplyWorkerPoolMu.Lock()
	if sharedApplyWorkerPoolRefs == 0 || sharedApplyWorkerPool == nil {
		sharedApplyWorkerPool = NewApplyWorkerPool(sharedApplyWorkerPoolMaxWorkers())
	}
	sharedApplyWorkerPoolRefs++
	cur := sharedApplyWorkerPool
	sharedApplyWorkerPoolMu.Unlock()

	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			var toClose *ApplyWorkerPool
			sharedApplyWorkerPoolMu.Lock()
			if sharedApplyWorkerPool == cur && sharedApplyWorkerPoolRefs > 0 {
				sharedApplyWorkerPoolRefs--
				if sharedApplyWorkerPoolRefs == 0 {
					toClose = sharedApplyWorkerPool
					sharedApplyWorkerPool = nil
				}
			}
			sharedApplyWorkerPoolMu.Unlock()
			if toClose != nil {
				toClose.Close()
			}
		})
	}
	return cur, release
}

func (p *ApplyWorkerPool) worker() {
	defer p.wg.Done()
	for task := range p.tasks {
		run := task.run
		if run == nil || run.fn == nil || run.count <= 0 {
			if run != nil {
				run.wg.Done()
			}
			continue
		}
		if run.seeded && task.workerID < run.count {
			run.fn(task.workerID, task.workerID)
		}
		for {
			job := int(run.next.Add(1)) - 1
			if job >= run.count {
				break
			}
			run.fn(task.workerID, job)
		}
		run.wg.Done()
	}
}

// Run schedules up to workers reusable workers over count jobs. It blocks until
// all scheduled workers finish. A closed pool returns errApplyWorkerPoolClosed.
func (p *ApplyWorkerPool) Run(workers, count int, fn func(workerID, job int)) error {
	return p.run(workers, count, fn, false)
}

// RunSeeded schedules one initial job per workerID before dynamic work stealing.
// This preserves worker-owned resources such as selected leaf-log lanes while
// retaining load balancing for the remaining jobs.
func (p *ApplyWorkerPool) RunSeeded(workers, count int, fn func(workerID, job int)) error {
	return p.run(workers, count, fn, true)
}

func (p *ApplyWorkerPool) run(workers, count int, fn func(workerID, job int), seeded bool) error {
	if count <= 0 || fn == nil {
		return nil
	}
	if workers <= 1 || p == nil {
		for job := 0; job < count; job++ {
			fn(0, job)
		}
		return nil
	}
	if workers > count {
		workers = count
	}
	if p.maxWorkers > 0 && workers > p.maxWorkers {
		workers = p.maxWorkers
	}
	if workers < 1 {
		workers = 1
	}

	run := &applyWorkerPoolRun{count: count, workers: workers, fn: fn, seeded: seeded}
	if seeded {
		run.next.Store(int64(workers))
	}
	run.wg.Add(workers)

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return errApplyWorkerPoolClosed
	}
	for p.started < workers {
		p.started++
		p.wg.Add(1)
		go p.worker()
	}
	for workerID := 0; workerID < workers; workerID++ {
		p.tasks <- applyWorkerPoolTask{run: run, workerID: workerID}
	}
	p.mu.Unlock()

	run.wg.Wait()
	return nil
}

// Close stops idle workers after all tasks already submitted through Run have
// completed. Concurrent Run after Close returns errApplyWorkerPoolClosed.
func (p *ApplyWorkerPool) Close() {
	if p == nil {
		return
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.tasks)
	p.mu.Unlock()
	p.wg.Wait()
}
