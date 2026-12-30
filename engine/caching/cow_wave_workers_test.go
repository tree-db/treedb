package caching

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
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
