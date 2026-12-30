package caching

import (
	"context"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"treedb.dev/engine/batch"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

func waitForGoroutinesAtMost(t *testing.T, want int, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		cur := runtime.NumGoroutine()
		if cur <= want {
			return cur
		}
		if time.Now().After(deadline) {
			return cur
		}
		runtime.Gosched()
		time.Sleep(time.Millisecond)
	}
}

func TestCOWWaveWorkerPoolBelowThresholdSpawnsZeroGoroutines(t *testing.T) {
	base := runtime.NumGoroutine()
	pool := newCOWWaveWorkerPool(4, 64)
	defer pool.Close()

	// Pool creation alone must spawn 0 goroutines.
	if got := runtime.NumGoroutine(); got > base {
		t.Fatalf("newCOWWaveWorkerPool spawned goroutines: got=%d base=%d", got, base)
	}

	var count atomic.Int64
	// Boundary inputs: totalWork = -1, 0, 63; numTasks = 0, -1, 1.
	for _, tc := range []struct {
		tasks int
		work  int
		want  int64
	}{
		{-1, 1000, 0},
		{0, 1000, 0},
		{1, 1000, 1},
		{8, -1, 8},
		{8, 0, 8},
		{8, 63, 8},
	} {
		count.Store(0)
		pool.Run(tc.tasks, tc.work, func(idx int) {
			count.Add(1)
		})
		if got := count.Load(); got != tc.want {
			t.Fatalf("Run(tasks=%d, work=%d) ran %d tasks, want %d", tc.tasks, tc.work, got, tc.want)
		}
		if got := runtime.NumGoroutine(); got > base {
			t.Fatalf("below-threshold Run(tasks=%d, work=%d) spawned goroutines: got=%d base=%d", tc.tasks, tc.work, got, base)
		}
		if pool.spawnedCount() != 0 {
			t.Fatalf("below-threshold Run spawned %d workers, want 0", pool.spawnedCount())
		}
	}

	// Nil pool and maxWorkers=1 must always execute inline safely.
	var nilPool *cowWaveWorkerPool
	count.Store(0)
	nilPool.Run(4, 1024, func(int) { count.Add(1) })
	if count.Load() != 4 {
		t.Fatalf("nil pool Run executed %d, want 4", count.Load())
	}
	nilPool.Close()

	singlePool := newCOWWaveWorkerPool(1, 1)
	defer singlePool.Close()
	count.Store(0)
	singlePool.Run(4, 1024, func(int) { count.Add(1) })
	if count.Load() != 4 || singlePool.spawnedCount() != 0 {
		t.Fatalf("maxWorkers=1 Run executed=%d spawned=%d want 4/0", count.Load(), singlePool.spawnedCount())
	}
}

func TestCOWWaveWorkerPoolParallelExecutionAndCloseJoins(t *testing.T) {
	base := runtime.NumGoroutine()
	pool := newCOWWaveWorkerPool(4, 64)

	const numTasks = 16
	var seen [numTasks]atomic.Int64
	var active atomic.Int64
	var maxActive atomic.Int64
	ready := make(chan struct{})
	var arrived atomic.Int64

	// Verify genuine parallel execution when GOMAXPROCS >= 2.
	expectParallel := runtime.GOMAXPROCS(0) >= 2
	pool.Run(numTasks, 64, func(idx int) {
		seen[idx].Add(1)
		cur := active.Add(1)
		for {
			prev := maxActive.Load()
			if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		if expectParallel {
			if arrived.Add(1) == 2 {
				close(ready)
			}
			select {
			case <-ready:
			case <-time.After(2 * time.Second):
			}
		}
		active.Add(-1)
	})

	for i := 0; i < numTasks; i++ {
		if got := seen[i].Load(); got != 1 {
			t.Fatalf("task %d ran %d times, want 1", i, got)
		}
	}
	if expectParallel && maxActive.Load() < 2 {
		t.Fatalf("expected parallel execution (>=2 concurrent tasks), maxActive=%d", maxActive.Load())
	}
	if spawned := pool.spawnedCount(); spawned != 3 {
		t.Fatalf("spawned=%d want 3 (maxWorkers-1)", spawned)
	}

	// Steady-state dispatch with a reusable closure must allocate 0 B/op.
	var total atomic.Int64
	fn := func(idx int) {
		total.Add(int64(idx + 1))
	}
	// Warm once.
	pool.Run(numTasks, 64, fn)
	allocs := testing.AllocsPerRun(200, func() {
		total.Store(0)
		pool.Run(numTasks, 64, fn)
		if total.Load() != int64(numTasks*(numTasks+1)/2) {
			panic("unexpected sum")
		}
	})
	if allocs != 0 {
		t.Fatalf("steady-state Run allocated %.2f allocs/op, want 0", allocs)
	}

	// Idempotent Close() joins all workers.
	pool.Close()
	pool.Close()
	if got := waitForGoroutinesAtMost(t, base, 500*time.Millisecond); got > base {
		t.Fatalf("Close() leaked goroutines: got=%d base=%d", got, base)
	}

	// Subsequent Run after Close falls back inline safely.
	total.Store(0)
	pool.Run(numTasks, 1024, fn)
	if total.Load() != int64(numTasks*(numTasks+1)/2) {
		t.Fatalf("post-Close Run sum=%d want %d", total.Load(), numTasks*(numTasks+1)/2)
	}
	if got := waitForGoroutinesAtMost(t, base, 100*time.Millisecond); got > base {
		t.Fatalf("post-Close Run spawned goroutines: got=%d base=%d", got, base)
	}
}

func TestCOWWaveWorkerPoolPanicWaitsForSiblingsAndRemainsUsable(t *testing.T) {
	pool := newCOWWaveWorkerPool(4, 64)
	defer pool.Close()

	siblingEntered := make(chan struct{})
	releaseSibling := make(chan struct{})
	var siblingFinished atomic.Bool
	var siblingPanicked atomic.Bool
	var leaderSawPanic atomic.Bool
	var captured any

	// Use enough tasks so a sibling goroutine enters task 1 before task 0 panics.
	runOnce := func() {
		defer func() {
			if r := recover(); r != nil {
				leaderSawPanic.Store(true)
				captured = r
			}
		}()
		pool.Run(4, 128, func(idx int) {
			if idx == 1 {
				close(siblingEntered)
				<-releaseSibling
				siblingFinished.Store(true)
				return
			}
			if idx == 0 {
				if runtime.GOMAXPROCS(0) >= 2 {
					<-siblingEntered
					go func() {
						time.Sleep(15 * time.Millisecond)
						close(releaseSibling)
					}()
				} else {
					close(releaseSibling)
				}
				panic("boom-task-0")
			}
			if idx == 2 && siblingFinished.Load() {
				siblingPanicked.Store(false)
			}
		})
	}
	runOnce()

	if !leaderSawPanic.Load() {
		t.Fatal("expected leader Run to re-panic")
	}
	if captured != "boom-task-0" {
		t.Fatalf("recovered panic=%v want boom-task-0", captured)
	}
	if runtime.GOMAXPROCS(0) >= 2 && !siblingFinished.Load() {
		t.Fatal("Run unwound before active sibling task finished")
	}
	if siblingPanicked.Load() {
		t.Fatal("unexpected sibling panic state")
	}

	// Pool must remain usable after panic recovery.
	var sum atomic.Int64
	pool.Run(8, 128, func(idx int) {
		sum.Add(int64(idx))
	})
	if sum.Load() != 28 {
		t.Fatalf("post-panic Run sum=%d want 28", sum.Load())
	}
}

func TestCOWWaveWorkerPoolConcurrentRunAndClose(t *testing.T) {
	base := runtime.NumGoroutine()
	pool := newCOWWaveWorkerPool(4, 64)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var local atomic.Int64
			for {
				select {
				case <-stop:
					return
				default:
				}
				local.Store(0)
				pool.Run(8, 64, func(idx int) {
					local.Add(int64(idx + 1))
				})
				if local.Load() != 36 {
					t.Errorf("concurrent Run sum=%d want 36", local.Load())
					return
				}
			}
		}()
	}

	time.Sleep(20 * time.Millisecond)
	close(stop)
	pool.Close()
	wg.Wait()

	if got := waitForGoroutinesAtMost(t, base, 500*time.Millisecond); got > base {
		t.Fatalf("concurrent Close leaked goroutines: got=%d base=%d", got, base)
	}
}

func TestCOWWaveWorkerPoolAdaptiveWorkerGrowth(t *testing.T) {
	pool := newCOWWaveWorkerPool(8, 64)
	defer pool.Close()

	// Wave with 2 tasks should spawn only 1 helper.
	pool.Run(2, 128, func(int) {})
	if got := pool.spawnedCount(); got != 1 {
		t.Fatalf("2-task wave spawned=%d want 1", got)
	}

	// Wave with 4 tasks should grow to 3 helpers.
	pool.Run(4, 128, func(int) {})
	if got := pool.spawnedCount(); got != 3 {
		t.Fatalf("4-task wave spawned=%d want 3", got)
	}

	// Wave with 2 tasks should NOT spawn additional helpers.
	pool.Run(2, 128, func(int) {})
	if got := pool.spawnedCount(); got != 3 {
		t.Fatalf("smaller wave changed spawned=%d want 3", got)
	}
}

func TestCOWWaveWorkerPoolGoexitRecovery(t *testing.T) {
	t.Run("HelperGoexitDeterministic", func(t *testing.T) {
		base := runtime.NumGoroutine()
		pool := newCOWWaveWorkerPool(4, 64)
		// Warm pool so helper 0 exists.
		pool.Run(2, 128, func(int) {})

		pool.runMu.Lock()
		pool.fn = func(int) { runtime.Goexit() }
		pool.numTasks = 1
		pool.nextTask.Store(0)
		pool.hasPanic.Store(false)
		pool.panicValue = nil
		pool.remaining.Store(1)
		pool.workers[0].wake <- struct{}{}
		<-pool.doneCh
		if !pool.workers[0].dead.Load() {
			pool.runMu.Unlock()
			t.Fatal("expected exited helper slot 0 to be marked dead")
		}
		if !pool.hasPanic.Load() || pool.panicValue != errCOWWaveGoexit {
			pv := pool.panicValue
			pool.runMu.Unlock()
			t.Fatalf("expected errCOWWaveGoexit captured, got %v", pv)
		}
		pool.fn = nil
		pool.panicValue = nil
		pool.runMu.Unlock()

		// Next wave must respawn dead slot 0 and complete all tasks cleanly.
		var sum atomic.Int64
		pool.Run(8, 128, func(idx int) { sum.Add(int64(idx + 1)) })
		if sum.Load() != 36 {
			t.Fatalf("post-helper-Goexit sum=%d want 36", sum.Load())
		}

		pool.Close()
		if got := waitForGoroutinesAtMost(t, base, 500*time.Millisecond); got > base {
			t.Fatalf("post-helper-Goexit Close leaked goroutines: got=%d base=%d", got, base)
		}
	})

	t.Run("WaveTaskGoexitNoDeadlockNoSilentReturn", func(t *testing.T) {
		if os.Getenv("TREEDB_WAVE_WORKER_GOEXIT_CHILD") == "1" {
			base := runtime.NumGoroutine()
			pool := newCOWWaveWorkerPool(4, 64)
			defer pool.Close()

			// Warm pool with 3 helpers.
			pool.Run(4, 128, func(int) {})

			for iter := 0; iter < 10; iter++ {
				done := make(chan struct{})
				var normalReturn atomic.Bool
				var recoveredPanic any
				var didPanic atomic.Bool
				siblingEntered := make(chan struct{})
				releaseSibling := make(chan struct{})
				var siblingFinished atomic.Bool

				go func() {
					defer close(done)
					defer func() {
						if r := recover(); r != nil {
							didPanic.Store(true)
							recoveredPanic = r
						}
					}()
					pool.Run(4, 128, func(idx int) {
						if idx == 1 {
							close(siblingEntered)
							<-releaseSibling
							siblingFinished.Store(true)
							return
						}
						if idx == 0 {
							if runtime.GOMAXPROCS(0) >= 2 {
								<-siblingEntered
								go func() {
									time.Sleep(5 * time.Millisecond)
									close(releaseSibling)
								}()
							} else {
								close(releaseSibling)
							}
							runtime.Goexit()
						}
					})
					normalReturn.Store(true)
				}()

				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Fatalf("iter %d: deadlocked on runtime.Goexit inside wave task", iter)
				}

				if normalReturn.Load() {
					t.Fatalf("iter %d: Run returned silently after task called runtime.Goexit()", iter)
				}
				if didPanic.Load() && recoveredPanic != errCOWWaveGoexit {
					t.Fatalf("iter %d: unexpected recovered panic: %v", iter, recoveredPanic)
				}
				if runtime.GOMAXPROCS(0) >= 2 && !siblingFinished.Load() {
					t.Fatalf("iter %d: wave unwound before active sibling completed", iter)
				}

				// Subsequent Run must work without deadlocking.
				var sum atomic.Int64
				pool.Run(8, 128, func(idx int) { sum.Add(int64(idx + 1)) })
				if sum.Load() != 36 {
					t.Fatalf("iter %d: post-Goexit Run sum=%d want 36", iter, sum.Load())
				}
			}

			pool.Close()
			if got := waitForGoroutinesAtMost(t, base, 500*time.Millisecond); got > base {
				t.Fatalf("Close after Goexit waves leaked goroutines: got=%d base=%d", got, base)
			}
			return
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCOWWaveWorkerPoolGoexitRecovery/WaveTaskGoexitNoDeadlockNoSilentReturn$")
		cmd.Env = append(os.Environ(), "TREEDB_WAVE_WORKER_GOEXIT_CHILD=1")
		out, err := cmd.CombinedOutput()
		if ctx.Err() != nil {
			t.Fatalf("Goexit subprocess timed out (possible deadlock): %v\noutput:\n%s", ctx.Err(), strings.TrimSpace(string(out)))
		}
		if err != nil {
			t.Fatalf("Goexit subprocess failed: %v\noutput:\n%s", err, strings.TrimSpace(string(out)))
		}
	})
}

func TestCOWWaveWorkerPoolPanicNilUnderPanicNilDebug(t *testing.T) {
	if os.Getenv("TREEDB_WAVE_WORKER_PANICNIL_CHILD") == "1" {
		pool := newCOWWaveWorkerPool(4, 64)
		defer pool.Close()

		// Warm pool so helpers exist.
		pool.Run(4, 128, func(int) {})

		var didUnwind atomic.Bool
		var returned atomic.Bool
		var recovered any = "sentinel-not-overwritten"
		func() {
			defer func() {
				didUnwind.Store(true)
				recovered = recover()
			}()
			pool.Run(4, 128, func(idx int) {
				if idx == 1 {
					panic(nil)
				}
			})
			returned.Store(true)
		}()
		if returned.Load() {
			t.Fatal("expected panic(nil), but Run returned normally")
		}
		if !didUnwind.Load() {
			t.Fatal("expected panic(nil) wave to unwind leader")
		}
		if recovered != nil {
			t.Fatalf("expected recovered panic value nil under GODEBUG=panicnil=1, got %T (%v)", recovered, recovered)
		}

		// Pool must stay usable (no worker falsely marked dead or stuck).
		var sum atomic.Int64
		pool.Run(8, 128, func(idx int) { sum.Add(int64(idx + 1)) })
		if sum.Load() != 36 {
			t.Fatalf("post-panic(nil) sum=%d want 36", sum.Load())
		}
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCOWWaveWorkerPoolPanicNilUnderPanicNilDebug$")
	cmd.Env = append(os.Environ(), "TREEDB_WAVE_WORKER_PANICNIL_CHILD=1", "GODEBUG=panicnil=1")
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("panicnil subprocess timed out: %v\noutput:\n%s", ctx.Err(), strings.TrimSpace(string(out)))
	}
	if err != nil {
		t.Fatalf("panicnil subprocess failed: %v\noutput:\n%s", err, strings.TrimSpace(string(out)))
	}
}

func BenchmarkCOWWaveWorkerPool(b *testing.B) {
	fn := func(int) {}

	b.Run("InlineBelowThreshold", func(b *testing.B) {
		pool := newCOWWaveWorkerPool(8, 64)
		defer pool.Close()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			pool.Run(8, 32, fn)
		}
	})

	b.Run("ParallelDispatch_4Tasks", func(b *testing.B) {
		pool := newCOWWaveWorkerPool(4, 64)
		defer pool.Close()
		pool.Run(4, 64, fn)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			pool.Run(4, 64, fn)
		}
	})

	b.Run("ParallelDispatch_16Tasks", func(b *testing.B) {
		pool := newCOWWaveWorkerPool(16, 64)
		defer pool.Close()
		pool.Run(16, 64, fn)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			pool.Run(16, 64, fn)
		}
	})
}

func TestCOWWaveWorkerPoolBudgetAccountingAndRefusalFallback(t *testing.T) {
	t.Run("accounts_and_refunds_pool_and_worker_leases", func(t *testing.T) {
		limits := memtable.DefaultCOWLimits()
		budget, err := memtable.NewCOWBudget(limits)
		if err != nil {
			t.Fatal(err)
		}
		defer budget.Close()

		pool := newCOWWaveWorkerPoolWithBudget(4, 64, budget)
		if pool == nil {
			t.Fatal("expected budgeted pool to allocate")
		}
		afterNew := budget.Stats()
		if afterNew.ExternalLeases != 1 {
			t.Fatalf("ExternalLeases after new = %d, want 1", afterNew.ExternalLeases)
		}
		// Below threshold: no worker lease admitted yet.
		pool.Run(4, 16, func(int) {})
		if got := budget.Stats().ExternalLeases; got != 1 {
			t.Fatalf("ExternalLeases below threshold = %d, want 1", got)
		}
		// Above threshold: worker lease admitted on lazy startup.
		pool.Run(4, 64, func(int) {})
		if got := budget.Stats().ExternalLeases; got != 2 {
			t.Fatalf("ExternalLeases after parallel Run = %d, want 2", got)
		}
		if pool.dispatchCount() == 0 {
			t.Fatal("expected dispatchCount > 0 after parallel Run")
		}
		// Idempotent Close refunds both leases completely.
		pool.Close()
		pool.Close()
		afterClose := budget.Stats()
		if afterClose.ExternalLeases != 0 || afterClose.ReservedBytes != 0 {
			t.Fatalf("COWBudget leaked after pool.Close: %+v", afterClose)
		}
	})

	t.Run("refuses_cleanly_to_inline_under_tight_budget", func(t *testing.T) {
		// Cannot fit pool struct charge -> returns nil cleanly.
		budget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
		if err != nil {
			t.Fatal(err)
		}
		defer budget.Close()
		structCharge := cowWaveWorkerPoolStructCharge()
		maxInFlight := budget.Limits().MaxInFlightBytes
		filler, err := budget.AcquireExternal(maxInFlight - 64)
		if err != nil {
			t.Fatal(err)
		}
		if p := newCOWWaveWorkerPoolWithBudget(4, 64, budget); p != nil {
			p.Close()
			filler.Close()
			t.Fatal("expected nil pool when struct charge cannot be admitted")
		}
		filler.Close()
		if st := budget.Stats(); st.ExternalLeases != 0 || st.ReservedBytes != 0 {
			t.Fatalf("tiny budget leaked: %+v", st)
		}

		// Fits struct charge but not worker slice/channels -> runs inline safely.
		// AcquireExternal also charges COWExternalLease control overhead; leave
		// exact structCharge headroom using ReservedBytes from filler.
		filler2, err := budget.AcquireExternal(maxInFlight - structCharge - 256)
		if err != nil {
			t.Fatal(err)
		}
		if got := maxInFlight - budget.Stats().ReservedBytes; got < structCharge {
			filler2.Close()
			t.Fatalf("unexpected remaining headroom %d < structCharge %d", got, structCharge)
		}
		p := newCOWWaveWorkerPoolWithBudget(4, 64, budget)
		if p == nil {
			filler2.Close()
			t.Fatal("expected pool struct to fit remaining headroom")
		}
		var sum atomic.Int64
		p.Run(4, 128, func(idx int) { sum.Add(int64(idx + 1)) })
		if sum.Load() != 10 {
			t.Fatalf("inline fallback sum = %d, want 10", sum.Load())
		}
		if p.spawnedCount() != 0 || p.dispatchCount() != 0 {
			t.Fatalf("expected 0 spawned/dispatched on worker-lease refusal, got %d/%d", p.spawnedCount(), p.dispatchCount())
		}
		p.Close()
		filler2.Close()
		if st := budget.Stats(); st.ExternalLeases != 0 || st.ReservedBytes != 0 {
			t.Fatalf("tight budget leaked after Close: %+v", st)
		}
	})
}

func TestCOWWaveWorkerPoolReleaseIdleReclaimsAndRestarts(t *testing.T) {
	budget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer budget.Close()

	pool := newCOWWaveWorkerPoolWithBudget(4, 64, budget)
	if pool == nil {
		t.Fatal("expected budgeted pool")
	}
	defer pool.Close()

	maxInFlight := budget.Limits().MaxInFlightBytes
	workersCharge := cowWaveWorkerPoolWorkersCharge(4)
	// Choose a write-sized reservation that fits alongside poolLease (before
	// parallel dispatch) but does NOT fit while idle workers hold workersLease.
	writeBytes := maxInFlight - budget.Stats().ReservedBytes - (workersCharge / 2)
	writeLease, err := budget.AcquireExternal(writeBytes)
	if err != nil {
		t.Fatalf("write reservation should fit before parallel dispatch: %v", err)
	}
	writeLease.Close()

	// Dispatch parallel wave -> lazily spawns workers and acquires workersLease.
	pool.Run(4, 64, func(int) {})
	if runtime.GOMAXPROCS(0) >= 2 && pool.spawnedCount() == 0 {
		t.Fatal("expected spawned workers after parallel Run")
	}
	if got := budget.Stats().ExternalLeases; got != 2 {
		t.Fatalf("ExternalLeases after parallel Run = %d, want 2", got)
	}

	// Same write reservation now hits ErrCOWCapacity until idle workers are reclaimed.
	if wl, err := budget.AcquireExternal(writeBytes); err == nil {
		wl.Close()
		t.Fatal("expected ErrCOWCapacity while idle workers hold workersLease")
	}

	if !pool.ReleaseIdle() {
		t.Fatal("expected ReleaseIdle to reclaim idle workersLease")
	}
	if pool.spawnedCount() != 0 {
		t.Fatalf("expected 0 spawned workers after ReleaseIdle, got %d", pool.spawnedCount())
	}
	if got := budget.Stats().ExternalLeases; got != 1 {
		t.Fatalf("ExternalLeases after ReleaseIdle = %d, want 1 (poolLease retained)", got)
	}
	// Second ReleaseIdle is a clean no-op.
	if pool.ReleaseIdle() {
		t.Fatal("expected second ReleaseIdle to return false")
	}

	// Exact same write reservation fits again!
	writeLease2, err := budget.AcquireExternal(writeBytes)
	if err != nil {
		t.Fatalf("write reservation should fit after ReleaseIdle: %v", err)
	}
	writeLease2.Close()

	// Pool lazily restarts on the next large wave.
	var sum atomic.Int64
	pool.Run(4, 64, func(idx int) { sum.Add(int64(idx + 1)) })
	if sum.Load() != 10 {
		t.Fatalf("post-ReleaseIdle Run sum = %d, want 10", sum.Load())
	}
	if runtime.GOMAXPROCS(0) >= 2 && pool.spawnedCount() == 0 {
		t.Fatal("expected workers to lazily restart after ReleaseIdle")
	}
	pool.Close()
	if st := budget.Stats(); st.ExternalLeases != 0 || st.ReservedBytes != 0 {
		t.Fatalf("COWBudget leaked after Close: %+v", st)
	}
}

func TestNewCOWCache_TightBudgetStartsInlineWithoutWorkerPool(t *testing.T) {
	// Verify Open leaves waveWorkers nil with zero pool/worker lease reserved
	// until an eligible parallel dispatch runs with GOMAXPROCS >= 2.
	cache, backend := nativeBridgeFixture(t, false)
	defer func() {
		if err := cache.Close(); err != nil {
			t.Error(err)
		}
	}()
	_ = backend
	if cache.cow == nil {
		t.Fatal("expected initialized cowCache")
	}
	if p := cache.cow.waveWorkers.Load(); p != nil {
		t.Fatalf("expected lazy waveWorkers to be nil right after Open, got %+v", p)
	}
	// Below threshold must NOT allocate a pool or acquire a lease.
	cache.cow.runWave(4, 32, func(int) {})
	if p := cache.cow.waveWorkers.Load(); p != nil {
		t.Fatalf("expected below-threshold runWave to leave waveWorkers nil, got %+v", p)
	}
	// Eligible wave allocates the pool lazily when GOMAXPROCS >= 2;
	// tryReleaseIdleGenericReadScratch reclaims both workers and pool lease.
	cache.cow.runWave(4, 64, func(int) {})
	if runtime.GOMAXPROCS(0) >= 2 {
		p := cache.cow.waveWorkers.Load()
		if p == nil || p.spawnedCount() == 0 {
			t.Fatalf("expected lazy pool + workers after eligible runWave")
		}
		if !cache.cow.tryReleaseIdleGenericReadScratch() {
			t.Fatal("expected tryReleaseIdleGenericReadScratch to reclaim idle wave workers")
		}
		if p := cache.cow.waveWorkers.Load(); p != nil {
			t.Fatalf("expected idle reclaim to clear waveWorkers and poolLease, got %+v", p)
		}
	}
}

func TestNewCOWCache_LazyPoolZeroLeaseOnOpenAndSerialBatch(t *testing.T) {
	cache, _ := nativeBridgeFixture(t, false)
	defer func() {
		if err := cache.Close(); err != nil {
			t.Error(err)
		}
	}()
	if p := cache.cow.waveWorkers.Load(); p != nil {
		t.Fatalf("expected nil waveWorkers after Open, got %+v", p)
	}
	leasesAfterOpen := cache.cow.budget.Stats().ExternalLeases
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	// Even an eligible-sized wave must NOT allocate the pool under GOMAXPROCS=1.
	cache.cow.runWave(4, 64, func(int) {})
	if p := cache.cow.waveWorkers.Load(); p != nil {
		t.Fatalf("expected nil waveWorkers under GOMAXPROCS=1, got %+v", p)
	}
	if got := cache.cow.budget.Stats().ExternalLeases; got != leasesAfterOpen {
		t.Fatalf("expected zero ExternalLeases added under GOMAXPROCS=1: open=%d now=%d", leasesAfterOpen, got)
	}
	// Tight-budget serial batch admission fits when free headroom is smaller
	// than batchBase + poolStructCharge (would have failed with eager poolLease).
	guardReserved := cache.externalCommandWAL && cache.cow.txnOwner != nil
	batchBase := cowBatchBaseBytes(guardReserved)
	entryReserve := memtable.COWAllocationCharge(uint64(batchDefaultEntriesCap) * uint64(unsafe.Sizeof(batch.Entry{})))
	needBatch := batchBase + entryReserve
	poolCharge := cowWaveWorkerPoolStructCharge()
	maxInFlight := cache.cow.budget.Limits().MaxInFlightBytes
	used := cache.cow.budget.Stats().ReservedBytes
	if maxInFlight <= used+needBatch+poolCharge {
		t.Fatalf("unexpectedly tight fixture budget: max=%d used=%d need=%d pool=%d", maxInFlight, used, needBatch, poolCharge)
	}
	fillBytes := maxInFlight - used - needBatch - (poolCharge / 2)
	filler, err := cache.cow.budget.AcquireExternalValue(fillBytes)
	if err != nil {
		t.Fatalf("acquire filler: %v", err)
	}
	defer filler.Close()
	b := cache.NewBatch()
	if b == &cowDeniedBatch {
		t.Fatal("expected serial batch admission to succeed without poolLease overhead")
	}
	if b.cowState == nil || b.cowState.err != nil {
		_ = b.Close()
		t.Fatalf("expected serial batch initial reservation to succeed without poolLease overhead: %v", b.cowState.err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("serial batch Close: %v", err)
	}
	if p := cache.cow.waveWorkers.Load(); p != nil {
		t.Fatalf("expected nil waveWorkers after serial batch under GOMAXPROCS=1, got %+v", p)
	}
}

func TestCOWWaveWorkerPoolConcurrentReleaseIdleJoinsInFlightReclaim(t *testing.T) {
	c := &cowCache{}
	c.waveWorkersMu.Lock()
	c.waveWorkersReclaiming.Add(1)
	c.waveWorkers.Store(nil)

	gen := c.reclaimGen()
	resultCh := make(chan bool, 1)
	go func() {
		resultCh <- c.releaseIdleWaveWorkersSince(gen)
	}()

	select {
	case got := <-resultCh:
		c.waveWorkersReclaiming.Add(-1)
		c.waveWorkersMu.Unlock()
		t.Fatalf("concurrent releaseIdleWaveWorkers returned %v before in-flight reclaim finished", got)
	case <-time.After(20 * time.Millisecond):
	}

	c.waveWorkersReclaimGen.Add(1)
	c.waveWorkersReclaiming.Add(-1)
	c.waveWorkersMu.Unlock()

	select {
	case got := <-resultCh:
		if !got {
			t.Fatal("expected concurrent releaseIdleWaveWorkers joining in-flight reclaim to return true")
		}
	case <-time.After(time.Second):
		t.Fatal("concurrent releaseIdleWaveWorkers did not wake after in-flight reclaim finished")
	}
}

func TestCOWWaveWorkerPoolReleaseIdleSinceDetectsCompletedReclaim(t *testing.T) {
	c := &cowCache{}
	gen := c.reclaimGen()
	// Simulate another goroutine completing a reclaim between the caller's
	// pre-admission gen sample and its call to releaseIdleWaveWorkersSince.
	c.waveWorkersReclaimGen.Add(1)
	if !c.releaseIdleWaveWorkersSince(gen) {
		t.Fatal("expected releaseIdleWaveWorkersSince(gen) to return true when reclaimGen already advanced")
	}
	// With an up-to-date gen and no active pool, it returns false.
	if c.releaseIdleWaveWorkersSince(c.reclaimGen()) {
		t.Fatal("expected releaseIdleWaveWorkersSince(current) to return false with nil pool")
	}
}

func TestCOWPreflightReclaimsIdleWaveWorkersBeforeOptionalRollover(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		return
	}
	limits := memtable.DefaultCOWLimits()
	limits.MaxGenerationBytes = 64 << 20
	limits.MaxTotalBytes = 512 << 20
	limits.MaxInFlightBytes = 64 << 20
	cache, _ := nativeBridgeFixtureWithLimits(t, false, limits)
	defer func() {
		if err := cache.Close(); err != nil {
			t.Error(err)
		}
	}()

	// Seed a dirty shard so usefulPressureRollover can trigger if a successor is parked.
	seed := cache.NewBatch()
	if err := seed.Set([]byte("pf-seed"), []byte("pf-val")); err != nil {
		_ = seed.Close()
		t.Fatal(err)
	}
	if err := seed.Write(); err != nil {
		_ = seed.Close()
		t.Fatal(err)
	}
	_ = seed.Close()

	// Warm the lazy wave worker pool so both poolLease and workersLease are active.
	cache.cow.runWave(4, 64, func(int) {})
	p := cache.cow.waveWorkers.Load()
	if p == nil || p.spawnedCount() == 0 {
		t.Fatal("expected spawned wave workers")
	}
	poolAndWorkersCharge := cowWaveWorkerPoolStructCharge() + cowWaveWorkerPoolWorkersCharge(p.maxWorkers)

	// Prepare a small batch on the same shard and compute its exact estimate.
	b := cache.NewBatch()
	defer func() { _ = b.Close() }()
	if err := b.Set([]byte("pf-k"), []byte("pf-v")); err != nil {
		t.Fatal(err)
	}
	if err := b.cowPrepareWriteStorage(); err != nil {
		t.Fatal(err)
	}
	groups, n, pointers := b.cowPopulatePredictionGroups(false, nil, false)
	control, err := b.cowKnownControlChargeWithPreflight(groups, n, pointers, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	need := control
	for i, g := range groups {
		if len(g) == 0 {
			continue
		}
		est, err := cache.cow.writers[i].Estimate(g, memtable.COWPrepareOptions{})
		if err != nil {
			t.Fatal(err)
		}
		need += est.Total()
	}

	// Ensure at least one dirty shard has a parked successor so an optional
	// pressure rollover WOULD run if idle workers were not reclaimed first.
	cache.cow.writerMu.Lock()
	var parked bool
	for i, g := range groups {
		if len(g) > 0 && cache.cow.cut.shards[i].Len() > 0 && cache.cow.successors[i].writer != nil {
			parked = true
			break
		}
	}
	maxInFlight := cache.cow.budget.Limits().MaxInFlightBytes
	used := cache.cow.budget.Stats().ReservedBytes
	if maxInFlight <= used+need {
		cache.cow.writerMu.Unlock()
		t.Fatalf("unexpectedly tight fixture budget: max=%d used=%d need=%d", maxInFlight, used, need)
	}
	bump := need / 2
	if half := poolAndWorkersCharge / 2; half < bump {
		bump = half
	}
	if bump == 0 {
		bump = 1
	}
	fillBytes := maxInFlight - used - need + bump
	filler, err := cache.cow.budget.AcquireExternalValue(fillBytes)
	if err != nil {
		cache.cow.writerMu.Unlock()
		t.Fatalf("acquire filler: %v", err)
	}
	defer filler.Close()

	rollover, pressure, pressureRollover, pfErr := b.cowGenerationRolloverWithPreflight(true, nil)
	if rollover != nil {
		rollover.install()
	}
	cache.cow.writerMu.Unlock()
	if rollover != nil {
		_ = rollover.drain()
	}
	if pfErr != nil {
		t.Fatalf("cowGenerationRolloverWithPreflight: %v", pfErr)
	}
	if pressureRollover {
		t.Fatalf("expected idle workers reclaimed BEFORE preparing optional pressureRollover (parked=%v)", parked)
	}
	if pressure {
		t.Fatalf("expected in-flight pressure cleared after reclaiming idle workers")
	}
	if cache.cow.waveWorkers.Load() != nil {
		t.Fatalf("expected idle waveWorkers reclaimed by preflight")
	}
}

func TestNativeConditionalTxn_ReclaimMethods(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		return
	}
	cache, backend := nativeBridgeFixture(t, true)
	defer func() { _ = cache.Close() }()
	w10_5_SeedSemanticRoot(t, cache, backend)

	tx, err := backend.BeginNativeConditionalTxn()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Close()

	type reclaimCapable interface {
		AcquireExternalResizableValue(uint64) (memtable.COWExternalLease, error)
		WaveWorkerReclaimGen() uint64
		ReleaseIdleWaveWorkersSince(uint64) bool
	}
	rc, ok := tx.(reclaimCapable)
	if !ok {
		t.Fatalf("expected *nativeConditionalTxn (%T) to expose reclaim-aware methods", tx)
	}
	if _, ok := tx.NativeAllocator().(*memtable.COWBudget); !ok {
		t.Fatalf("expected NativeAllocator() to remain *memtable.COWBudget, got %T", tx.NativeAllocator())
	}

	cache.cow.runWave(4, 64, func(int) {})
	if cache.cow.waveWorkers.Load() == nil {
		t.Fatal("expected spawned wave workers")
	}
	gen := rc.WaveWorkerReclaimGen()
	if !rc.ReleaseIdleWaveWorkersSince(gen) {
		t.Fatal("expected ReleaseIdleWaveWorkersSince to reclaim idle wave workers")
	}
	if cache.cow.waveWorkers.Load() != nil {
		t.Fatal("expected waveWorkers nil after ReleaseIdleWaveWorkersSince")
	}
	lease, err := rc.AcquireExternalResizableValue(256)
	if err != nil {
		t.Fatalf("AcquireExternalResizableValue: %v", err)
	}
	lease.Close()
}

func TestCOWBasisWorkspacePointScratchReclaimsIdleWaveWorkers(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		return
	}
	limits := memtable.DefaultCOWLimits()
	limits.MaxGenerationBytes = 64 << 20
	limits.MaxTotalBytes = 512 << 20
	limits.MaxInFlightBytes = 64 << 20
	cache, _ := nativeBridgeFixtureWithLimits(t, false, limits)
	defer func() {
		if err := cache.Close(); err != nil {
			t.Error(err)
		}
	}()

	cache.cow.runWave(4, 64, func(int) {})
	p := cache.cow.waveWorkers.Load()
	if p == nil || p.spawnedCount() == 0 {
		t.Fatal("expected spawned wave workers")
	}
	poolAndWorkersCharge := cowWaveWorkerPoolStructCharge() + cowWaveWorkerPoolWorkersCharge(p.maxWorkers)

	// Admit a basis workspace (w.snapshot == nil, w.reclaimCache == cache.cow).
	w, err := admitCOWReadWorkspaceReclaim(cache.cow, cache.cow.budget, cache.cow.readLimits())
	if err != nil {
		t.Fatalf("admitCOWReadWorkspaceReclaim: %v", err)
	}
	defer w.close()
	if w.snapshot != nil {
		t.Fatal("basis workspace must keep w.snapshot == nil")
	}

	scratchCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowPointScratch{})))
	maxInFlight := cache.cow.budget.Limits().MaxInFlightBytes
	used := cache.cow.budget.Stats().ReservedBytes
	if maxInFlight <= used+scratchCharge {
		t.Fatalf("unexpectedly tight fixture budget: max=%d used=%d scratch=%d", maxInFlight, used, scratchCharge)
	}
	bump := scratchCharge / 2
	if half := poolAndWorkersCharge / 2; half < bump {
		bump = half
	}
	if bump == 0 {
		bump = 1
	}
	fillBytes := maxInFlight - used - scratchCharge + bump
	filler, err := cache.cow.budget.AcquireExternalValue(fillBytes)
	if err != nil {
		t.Fatalf("acquire filler: %v", err)
	}
	defer filler.Close()

	if _, err := w.pointScratch(); err != nil {
		t.Fatalf("w.pointScratch failed instead of reclaiming idle waveWorkers via reclaimCache: %v", err)
	}
	if cache.cow.waveWorkers.Load() != nil {
		t.Fatal("expected idle waveWorkers reclaimed by basis workspace pointScratch")
	}
}

func TestWritePrivateCOWInlinePoint_ReclaimsIdleWaveWorkersOnCapacity(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		return
	}
	limits := memtable.DefaultCOWLimits()
	limits.MaxGenerationBytes = 64 << 20
	limits.MaxTotalBytes = 512 << 20
	limits.MaxInFlightBytes = 64 << 20
	cache, _ := nativeBridgeFixtureWithLimits(t, false, limits)
	defer func() {
		if err := cache.Close(); err != nil {
			t.Error(err)
		}
	}()

	// Warm the shard and txn journal once so c.successors[shard].writer and
	// c.journal are already allocated before measuring tight headroom.
	if handled, err := cache.WritePrivateCOWInlinePoint(cache.cow.txnOwner, []byte("pt-reclaim-k"), nil, false); !handled || err != nil {
		t.Fatalf("seed inline point: handled=%v err=%v", handled, err)
	}

	cache.cow.runWave(4, 64, func(int) {})
	p := cache.cow.waveWorkers.Load()
	if p == nil || p.spawnedCount() == 0 {
		t.Fatal("expected spawned wave workers")
	}
	poolAndWorkersCharge := cowWaveWorkerPoolStructCharge() + cowWaveWorkerPoolWorkersCharge(p.maxWorkers)

	// Compute the exact byte bound checked by canSkipPointRolloverLocked so
	// WritePrivateCOWInlinePoint hits pressure while idle waveWorkers are held,
	// reclaims them, and passes canSkipPointRolloverLocked + PrepareInto across
	// every GOMAXPROCS (2, 4, 8, 16).
	entry := batch.Entry{Type: batch.OpDelete, Key: []byte("pt-reclaim-k"), Revision: page.LegacyEntryRevision}
	shard := cache.shardIndex(entry.Key)
	m := memtable.COWMutation{Key: entry.Key, Flags: node.FlagTombstone}
	bound, valid := cache.cow.writers[shard].RawPointPredictionUpperBound(m)
	if !valid {
		t.Fatal("expected valid RawPointPredictionUpperBound for inline delete")
	}
	control := cowWriteCutCharge(len(cache.cow.writers))
	need := control + bound.Total()
	// Note: WritePrivateCOWInlinePoint's rollover check (line 422) triggers
	// when ReservedBytes >= MaxInFlightBytes, and canSkipPointRolloverLocked
	// passes once free >= need. Setting targetFree = need - min(need/2, pool/2)
	// guarantees pressure before reclaim and headroom >= need after reclaim!
	_ = control

	maxInFlight := cache.cow.budget.Limits().MaxInFlightBytes
	used := cache.cow.budget.Stats().ReservedBytes
	if maxInFlight <= used+need {
		t.Fatalf("unexpectedly tight fixture budget: max=%d used=%d need=%d", maxInFlight, used, need)
	}
	bump := need / 2
	if half := poolAndWorkersCharge / 2; half < bump {
		bump = half
	}
	if bump == 0 {
		bump = 1
	}
	targetFree := need - bump
	var fillers []memtable.COWExternalLease
	defer func() {
		for _, fl := range fillers {
			fl.Close()
		}
	}()
	for {
		curReserved := cache.cow.budget.Stats().ReservedBytes
		if curReserved >= maxInFlight {
			break
		}
		free := maxInFlight - curReserved
		if free <= targetFree {
			break
		}
		excess := free - targetFree
		chunk := uint64(1 << 20)
		for chunk > 64 && memtable.COWAllocationCharge(chunk) > excess {
			chunk /= 2
		}
		if memtable.COWAllocationCharge(chunk) > excess {
			break
		}
		fl, ferr := cache.cow.budget.AcquireExternalValue(chunk)
		if ferr != nil {
			t.Fatalf("acquire filler chunk=%d: %v", chunk, ferr)
		}
		fillers = append(fillers, fl)
	}
	stAfterFill := cache.cow.budget.Stats()
	if maxInFlight > stAfterFill.ReservedBytes && maxInFlight-stAfterFill.ReservedBytes >= need {
		t.Fatalf("fillers did not constrain headroom below need: free=%d need=%d", maxInFlight-stAfterFill.ReservedBytes, need)
	}

	// Use an inline delete so ValueLogPointerThreshold=1 in nativeBridgeFixture
	// does not route the point write to the value log before admission.
	handled, err := cache.WritePrivateCOWInlinePoint(cache.cow.txnOwner, []byte("pt-reclaim-k"), nil, false)
	stAfter := cache.cow.budget.Stats()
	if !handled {
		t.Fatal("expected WritePrivateCOWInlinePoint to handle the write")
	}
	if err != nil {
		t.Fatalf("WritePrivateCOWInlinePoint failed instead of reclaiming idle waveWorkers: %v (max=%d used=%d need=%d pool=%d targetFree=%d afterFill=%d afterReserved=%d afterTotal=%d waveWorkersNil=%v)",
			err, maxInFlight, used, need, poolAndWorkersCharge, targetFree, stAfterFill.ReservedBytes, stAfter.ReservedBytes, stAfter.TotalBytes, cache.cow.waveWorkers.Load() == nil)
	}
	if cache.cow.waveWorkers.Load() != nil {
		t.Fatal("expected idle waveWorkers reclaimed by WritePrivateCOWInlinePoint")
	}
}

func TestCOWSnapshotFromCutReclaimsIdleWaveWorkersOnCapacity(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		return
	}
	limits := memtable.DefaultCOWLimits()
	limits.MaxGenerationBytes = 64 << 20
	limits.MaxTotalBytes = 64 << 20
	limits.MaxInFlightBytes = 64 << 20
	cache, _ := nativeBridgeFixtureWithLimits(t, false, limits)
	defer func() {
		if err := cache.Close(); err != nil {
			t.Error(err)
		}
	}()

	// Warm the lazy wave worker pool so both poolLease and workersLease are active.
	cache.cow.runWave(4, 64, func(int) {})
	p := cache.cow.waveWorkers.Load()
	if p == nil || p.spawnedCount() == 0 {
		t.Fatal("expected spawned wave workers before snapshot reclaim test")
	}
	poolAndWorkersCharge := cowWaveWorkerPoolStructCharge() + cowWaveWorkerPoolWorkersCharge(p.maxWorkers)

	// Retain a cut directly and compute snapshotFromCOWCutInto's extra charge.
	cut := cache.cow.retainCut()
	if cut == nil {
		t.Fatal("expected active cut")
	}
	extra := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(boundedCachingSnapshot{})))
	if cut.domains == nil {
		domBytes, ok := cowCutDomainsCharge(len(cut.shards), len(cut.frozen))
		if !ok {
			_ = cache.cow.releaseCut(cut)
			t.Fatal("cowCutDomainsCharge overflow")
		}
		extra += domBytes
	}

	maxTotal := cache.cow.budget.Limits().MaxTotalBytes
	used := cache.cow.budget.Stats().TotalBytes
	if maxTotal <= used+extra {
		_ = cache.cow.releaseCut(cut)
		t.Fatalf("unexpectedly tight fixture budget: maxTotal=%d used=%d extra=%d", maxTotal, used, extra)
	}
	freeBefore := maxTotal - used
	// Consume remaining headroom so COWRoot.Acquire(extra) hits ErrCOWCapacity
	// until idle waveWorkers (poolLease + workersLease) are reclaimed.
	bump := extra / 2
	if half := poolAndWorkersCharge / 2; half < bump {
		bump = half
	}
	if bump == 0 {
		bump = 1
	}
	fillBytes := freeBefore - extra + bump
	filler, err := cache.cow.budget.AcquireExternalValue(fillBytes)
	if err != nil {
		_ = cache.cow.releaseCut(cut)
		t.Fatalf("acquire filler: %v", err)
	}
	defer filler.Close()

	stAfterFill := cache.cow.budget.Stats()
	if maxTotal > stAfterFill.TotalBytes && maxTotal-stAfterFill.TotalBytes >= extra {
		_ = cache.cow.releaseCut(cut)
		t.Fatalf("filler did not constrain TotalBytes headroom below snapshot extra: free=%d extra=%d",
			maxTotal-stAfterFill.TotalBytes, extra)
	}

	snap, err := cache.snapshotFromCOWCutInto(cut, nil, false)
	if err != nil {
		t.Fatalf("snapshotFromCOWCutInto failed instead of reclaiming idle waveWorkers: %v", err)
	}
	if err := snap.Close(); err != nil {
		t.Fatalf("snap.Close: %v", err)
	}
	if p := cache.cow.waveWorkers.Load(); p != nil {
		t.Fatalf("expected idle waveWorkers reclaimed by snapshotFromCOWCutInto, got %+v", p)
	}
}

func TestCOWBatchStandaloneWriteReclaimsIdleWaveWorkersOnCapacity(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		return
	}
	cache, backend := nativeBridgeFixture(t, true)
	defer func() { _ = cache.Close() }()
	w10_5_SeedSemanticRoot(t, cache, backend)

	// Warm worker pool so poolLease + workersLease are retained in cache.cow.budget.
	cache.cow.runWave(4, 64, func(int) {})
	p := cache.cow.waveWorkers.Load()
	if p == nil || p.spawnedCount() == 0 {
		t.Fatal("expected spawned wave workers before standalone write")
	}

	beforeLeases := cache.cow.budget.Stats().ExternalLeases
	tx, err := backend.BeginNativeConditionalTxn()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Close()

	var attempts atomic.Int64
	var leasesOnAttempt1 atomic.Int64
	plan := &w28ParallelCombinablePlan{
		cache:        cache.cow,
		incarnations: []uint64{1},
		keys:         [][]byte{[]byte("reclaim-standalone")},
	}
	reclaimPlan := &cowBatchReclaimTestPlan{
		inner:            plan,
		attempts:         &attempts,
		budget:           cache.cow.budget,
		leasesOnAttempt1: &leasesOnAttempt1,
	}
	pub := &backenddb.NativePreparedPublication{
		Basis:         tx.State(),
		StartSequence: tx.LogicalSequence(),
		Reprepare:     reclaimPlan,
	}
	if _, err := tx.CommitNative(pub, w10_5_NativeIntent(t, backend, "reclaim-standalone"), false); err == nil {
		t.Fatal("expected ErrCOWCapacity from one-shot plan")
	}
	if attempts.Load() != 1 {
		t.Fatalf("one-shot PrepareNativePublication must NOT be retried: attempts=%d, want 1", attempts.Load())
	}
	if p := cache.cow.waveWorkers.Load(); p != nil {
		t.Fatalf("expected idle workers reclaimed on ErrCOWCapacity, got %+v", p)
	}
	if got := cache.cow.budget.Stats().ExternalLeases; got >= int(beforeLeases) {
		t.Fatalf("expected ExternalLeases to drop after idle worker reclaim: before=%d after=%d", beforeLeases, got)
	}

	// A fresh standalone CommitNative succeeds immediately with freed headroom.
	tx2, err := backend.BeginNativeConditionalTxn()
	if err != nil {
		t.Fatal(err)
	}
	defer tx2.Close()
	pub2 := &backenddb.NativePreparedPublication{
		Basis:         tx2.State(),
		StartSequence: tx2.LogicalSequence(),
		Reprepare:     plan,
	}
	res, err := tx2.CommitNative(pub2, w10_5_NativeIntent(t, backend, "reclaim-standalone-2"), false)
	if err != nil || !res.LogicalInstalled {
		t.Fatalf("fresh standalone CommitNative failed after idle worker reclaim: res=%+v err=%v", res, err)
	}
}

type cowBatchReclaimTestPlan struct {
	inner            *w28ParallelCombinablePlan
	attempts         *atomic.Int64
	budget           *memtable.COWBudget
	leasesOnAttempt1 *atomic.Int64
}

func (p *cowBatchReclaimTestPlan) PrepareNativePublication(latest backenddb.NativeSemanticState, exact *backenddb.Snapshot) (backenddb.NativeFinalizedPublication, error) {
	if p.attempts.Add(1) == 1 {
		p.leasesOnAttempt1.Store(int64(p.budget.Stats().ExternalLeases))
		return backenddb.NativeFinalizedPublication{}, memtable.ErrCOWCapacity
	}
	return p.inner.PrepareNativePublication(latest, exact)
}

func TestCOWTxnOpenReclaimsIdleWaveWorkersOnCapacity(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		return
	}
	cache, _ := nativeBridgeFixture(t, false)
	defer func() { _ = cache.Close() }()

	// Warm worker pool so poolLease + workersLease occupy budget headroom.
	cache.cow.runWave(4, 64, func(int) {})
	p := cache.cow.waveWorkers.Load()
	if p == nil || p.spawnedCount() == 0 {
		t.Fatal("expected spawned wave workers")
	}

	// Warm journal before measuring free headroom so ensureTxnJournal() does
	// not consume the constrained budget before acquireExternalResizableValue.
	cache.cow.writerMu.Lock()
	if err := cache.cow.ensureTxnJournal(); err != nil {
		cache.cow.writerMu.Unlock()
		t.Fatalf("ensureTxnJournal: %v", err)
	}
	cache.cow.writerMu.Unlock()

	maxInFlight := cache.cow.budget.Limits().MaxInFlightBytes
	poolCharge := cowWaveWorkerPoolStructCharge()
	workersCharge := cowWaveWorkerPoolWorkersCharge(p.maxWorkers)
	txnCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowTxnState{})))

	// Fill headroom down to just below txnCharge (in bounded chunks to avoid
	// 1.5% large-lease rounding shock) so acquireExternalResizableValue(txnCharge)
	// fails on attempt 1 while idle workers hold poolLease+workersLease, triggers
	// releaseIdleWaveWorkers(), and leaves nearly all reclaimed headroom for
	// snapshot + deferred batch init inside initOwnedCOWTxnWithOptions.
	var fillers []memtable.COWExternalLease
	defer func() {
		for i := range fillers {
			fillers[i].Close()
		}
	}()
	targetFree := txnCharge - 1
	for {
		used := cache.cow.budget.Stats().ReservedBytes
		if used >= maxInFlight {
			break
		}
		free := maxInFlight - used
		if free <= targetFree {
			break
		}
		want := free - targetFree
		if want > 1<<20 {
			want = 1 << 20
		}
		if want > 1024 {
			// Leave slack for COWAllocationCharge rounding.
			want -= want / 16
		}
		if want == 0 {
			break
		}
		fl, ferr := cache.cow.budget.AcquireExternalValue(want)
		if ferr != nil {
			if want <= 256 {
				break
			}
			want = 256
			fl, ferr = cache.cow.budget.AcquireExternalValue(want)
			if ferr != nil {
				break
			}
		}
		fillers = append(fillers, fl)
	}

	used := cache.cow.budget.Stats().ReservedBytes
	freeBefore := maxInFlight - used
	var tx ConditionalTxn
	if err := cache.initOwnedCOWTxnWithOptions(&tx, cache.cow.txnOwner, false, nil, 0, true, nil, nil); err != nil {
		t.Fatalf("initOwnedCOWTxnWithOptions failed after reclaim: %v (freeBefore=%d txn=%d pool=%d workers=%d)", err, freeBefore, txnCharge, poolCharge, workersCharge)
	}
	if tx.closed || tx.cow == nil {
		_ = tx.Close()
		t.Fatal("expected open COW txn after reclaim")
	}
	_ = tx.Close()
	if p := cache.cow.waveWorkers.Load(); p != nil {
		t.Fatalf("expected idle workers reclaimed during initOwnedCOWTxnWithOptions, got %+v", p)
	}
}

func fillCOWBudgetToTargetFree(t *testing.T, budget *memtable.COWBudget, targetFree uint64) func() {
	t.Helper()
	maxInFlight := budget.Limits().MaxInFlightBytes
	var fillers []memtable.COWExternalLease
	for {
		used := budget.Stats().ReservedBytes
		if used >= maxInFlight {
			break
		}
		free := maxInFlight - used
		if free <= targetFree {
			break
		}
		want := free - targetFree
		if want > 1<<20 {
			want = 1 << 20
		}
		if want > 1024 {
			want -= want / 16
		}
		if want == 0 {
			break
		}
		fl, ferr := budget.AcquireExternalValue(want)
		if ferr != nil {
			if want <= 256 {
				break
			}
			want = 256
			fl, ferr = budget.AcquireExternalValue(want)
			if ferr != nil {
				break
			}
		}
		fillers = append(fillers, fl)
	}
	return func() {
		for i := range fillers {
			fillers[i].Close()
		}
	}
}

func TestCOWSnapshotIteratorAndFrozenMergeReclaimIdleWaveWorkersOnCapacity(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		prev := runtime.GOMAXPROCS(2)
		defer runtime.GOMAXPROCS(prev)
	}
	t.Run("snapshot_iterator_reclaims_idle_workers", func(t *testing.T) {
		cache, _ := nativeBridgeFixture(t, false)
		defer func() { _ = cache.Close() }()
		if err := cache.Set([]byte("it-k1"), []byte("v1")); err != nil {
			t.Fatalf("Set: %v", err)
		}
		cache.cow.runWave(4, 64, func(int) {})
		p := cache.cow.waveWorkers.Load()
		if p == nil || p.spawnedCount() == 0 {
			t.Fatal("expected spawned wave workers")
		}
		// Leave headroom below the iterator+cursor charge so opening the
		// iterator reclaims idle workers and succeeds on the pinned snapshot.
		snap := cache.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		defer func() { _ = snap.Close() }()
		releaseFillers := fillCOWBudgetToTargetFree(t, cache.cow.budget, 128)
		defer releaseFillers()

		it, err := snap.Iterator(nil, nil)
		if err != nil {
			t.Fatalf("Iterator failed instead of reclaiming idle waveWorkers: %v", err)
		}
		defer func() { _ = it.Close() }()
		if !it.Valid() || string(it.Key()) != "it-k1" {
			t.Fatalf("unexpected iterator state: valid=%v key=%q", it.Valid(), string(it.Key()))
		}
		if p := cache.cow.waveWorkers.Load(); p != nil {
			t.Fatalf("expected idle waveWorkers reclaimed during Iterator(), got %+v", p)
		}
	})

	t.Run("open_frozen_merge_reclaims_idle_workers", func(t *testing.T) {
		cache, _ := nativeBridgeFixture(t, false)
		defer func() { _ = cache.Close() }()
		c := cache.cow

		makeTable := func(k string) cowTable {
			w, err := c.budget.NewNativeCOWWriter(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWWriter{}))))
			if err != nil {
				t.Fatalf("NewNativeCOWWriter: %v", err)
			}
			prep, err := w.Prepare([]memtable.COWMutation{{Key: []byte(k), Value: []byte("v"), Flags: node.FlagInline}}, memtable.COWPrepareOptions{})
			if err != nil {
				ret := w.Close()
				ret.Drain()
				t.Fatalf("Prepare: %v", err)
			}
			root := prep.Publish()
			ret := w.Close()
			ret.Drain()
			return cowTable{root: root}
		}
		sources := []cowTable{makeTable("fm-a"), makeTable("fm-b")}
		defer func() {
			for i := range sources {
				ret := sources[i].root.Release()
				ret.Drain()
			}
		}()

		c.runWave(4, 64, func(int) {})
		p := c.waveWorkers.Load()
		if p == nil || p.spawnedCount() == 0 {
			t.Fatal("expected spawned wave workers")
		}

		// Fill budget down to 128B free so openCOWFrozenMerge must reclaim
		// idle waveWorkers to admit the merge lease and both source cursors.
		releaseFillers := fillCOWBudgetToTargetFree(t, c.budget, 128)
		defer releaseFillers()

		merge, err := openCOWFrozenMerge(c, sources)
		if err != nil {
			t.Fatalf("openCOWFrozenMerge failed: %v", err)
		}
		defer func() { _ = merge.close() }()
		if merge.cursors == nil {
			t.Fatal("expected openCOWFrozenMerge to reclaim idle workers instead of falling back")
		}
		if p := c.waveWorkers.Load(); p != nil {
			t.Fatalf("expected idle waveWorkers reclaimed during openCOWFrozenMerge, got %+v", p)
		}
	})
}
