package caching

import (
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/durabilitycut"
)

type w7bPreSpillTestState struct {
	*testSemanticState
	collectCalls atomic.Int32
	taskRuns     atomic.Int32
	taskStarted  chan struct{}
	taskRelease  chan struct{}
}

func (s *w7bPreSpillTestState) PrepareRollover() (backenddb.NativeSemanticState, error) {
	s.Retain()
	return s, nil
}

func (s *w7bPreSpillTestState) CollectBackgroundValueLogPreSpillTasks() []func(stop func() bool, backend backenddb.NativePreSpillBackend, maxWorkers int) {
	s.collectCalls.Add(1)
	return []func(stop func() bool, backend backenddb.NativePreSpillBackend, maxWorkers int){
		func(stop func() bool, backend backenddb.NativePreSpillBackend, maxWorkers int) {
			s.taskRuns.Add(1)
			if s.taskStarted != nil {
				select {
				case <-s.taskStarted:
				default:
					close(s.taskStarted)
				}
			}
			if s.taskRelease != nil {
				for !stop() {
					select {
					case <-s.taskRelease:
						return
					case <-time.After(2 * time.Millisecond):
					}
				}
			}
		},
	}
}

var _ backenddb.NativeSemanticPreSpillStarter = (*w7bPreSpillTestState)(nil)

func TestW7BPreSpillSkippedUnderDurabilityCut(t *testing.T) {
	cache, _ := nativeDurableBridgeFixtureWithLimits(t, cowGenBurstDeferTestLimits())

	state := &w7bPreSpillTestState{
		testSemanticState: newTestSemanticState(nil),
	}
	cache.cow.cutMu.Lock()
	old := cache.cow.cut
	old.semanticRootSet = state
	state.Retain()
	old.frozenSemanticRootSet = state
	cache.cow.cutMu.Unlock()

	passCh := make(chan int, 4)
	cache.testOnCOWPreSpillPass = func(tasks int) {
		select {
		case passCh <- tasks:
		default:
		}
	}

	// Enable durabilitycut and verify pre-spill is bypassed completely.
	restore := durabilitycut.Install(func(e durabilitycut.Event) error { return nil })
	cache.signalCOWPreSpill()
	time.Sleep(40 * time.Millisecond)
	if got := state.collectCalls.Load(); got != 0 {
		restore()
		_ = cache.Close()
		t.Fatalf("expected 0 CollectBackgroundValueLogPreSpillTasks calls under durabilitycut, got %d", got)
	}
	if got := state.taskRuns.Load(); got != 0 {
		restore()
		_ = cache.Close()
		t.Fatalf("expected 0 pre-spill task runs under durabilitycut, got %d", got)
	}
	restore()

	// Once durabilitycut is disabled, signaling wakes the loop and runs the task.
	cache.signalCOWPreSpill()
	select {
	case tasks := <-passCh:
		if tasks != 1 {
			_ = cache.Close()
			t.Fatalf("expected 1 pre-spill task, got %d", tasks)
		}
	case <-time.After(2 * time.Second):
		_ = cache.Close()
		t.Fatal("timed out waiting for cowPreSpillLoop after disabling durabilitycut")
	}
	if got := state.taskRuns.Load(); got != 1 {
		_ = cache.Close()
		t.Fatalf("expected 1 pre-spill task run, got %d", got)
	}
	if err := cache.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestW7BPreSpillLoopBurstDeferSignalAndCloseClean(t *testing.T) {
	cache, _ := nativeDurableBridgeFixtureWithLimits(t, cowGenBurstDeferTestLimits())

	state := &w7bPreSpillTestState{
		testSemanticState: newTestSemanticState(nil),
		taskStarted:       make(chan struct{}),
		taskRelease:       make(chan struct{}),
	}
	cache.cow.cutMu.Lock()
	old := cache.cow.cut
	old.semanticRootSet = state
	state.Retain()
	old.frozenSemanticRootSet = state
	cache.cow.cutMu.Unlock()

	if err := cache.Set([]byte("k-prespill"), []byte("v-prespill")); err != nil {
		_ = cache.Close()
		t.Fatalf("Set: %v", err)
	}
	if err := cache.rolloverCOWForFlush(); err != nil {
		_ = cache.Close()
		t.Fatalf("rolloverCOWForFlush: %v", err)
	}

	// Trigger the burst-deferral branch in cowGenerationPressureLoopState.maintain.
	cache.lastForegroundWriteUnixNano.Store(time.Now().UnixNano())
	cache.StartAutoCheckpoint(0, 1<<40, 0)
	cache.nativeGenerationFlushCh <- struct{}{}

	// Pre-spill task must start promptly when burst deferral triggers.
	select {
	case <-state.taskStarted:
	case <-time.After(2 * time.Second):
		close(state.taskRelease)
		_ = cache.Close()
		t.Fatal("timed out waiting for cowPreSpillLoop task to start on burst deferral")
	}

	// Close() while the pre-spill task is actively running must signal stop(),
	// wait for cowPreSpillWG cleanly without deadlocking, and leak zero COW refs.
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- cache.Close()
	}()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close while pre-spill task active: %v", err)
		}
	case <-time.After(3 * time.Second):
		close(state.taskRelease)
		t.Fatal("Close deadlocked waiting for active cowPreSpillLoop task")
	}
}
