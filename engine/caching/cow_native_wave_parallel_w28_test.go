package caching

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/txnhistory"
)

type w28ParallelCombinablePlan struct {
	cache          *cowCache
	incarnations   []uint64
	keys           [][]byte
	parallelCalls  *atomic.Int64
	seqCalls       *atomic.Int64
	standaloneCall *atomic.Int64
	tasksSeen      *atomic.Int64
	maxConcurrent  *atomic.Int64
	seqFail        error
	onParallel     func(runParallel func(tasks, work int, fn func(int))) (backenddb.NativeFinalizedPublication, error)
	onSerial       func() (backenddb.NativeFinalizedPublication, error)
}

var _ backenddb.NativePrimaryBatchParallelCombinable = (*w28ParallelCombinablePlan)(nil)

func (p *w28ParallelCombinablePlan) CanCombineNativePrimaryBatch() bool { return true }

func (p *w28ParallelCombinablePlan) InspectNativePrimaryBatch(latest backenddb.NativeSemanticState, visit func(incarnation uint64, key []byte) bool) bool {
	if latest == nil {
		return false
	}
	for i := range p.keys {
		if !visit(p.incarnations[i], p.keys[i]) {
			return false
		}
	}
	return true
}

func (p *w28ParallelCombinablePlan) PrepareNativePublication(_ backenddb.NativeSemanticState, _ *backenddb.Snapshot) (backenddb.NativeFinalizedPublication, error) {
	if p.standaloneCall != nil {
		p.standaloneCall.Add(1)
	}
	lease, err := p.cache.budget.AdmitNativeBytes(uint64(unsafe.Sizeof(testSemanticState{})))
	if err != nil {
		return backenddb.NativeFinalizedPublication{}, err
	}
	st := newTestSemanticState(nil)
	st.refund = lease
	return backenddb.NativeFinalizedPublication{State: st}, nil
}

func (p *w28ParallelCombinablePlan) PrepareCombinedNativePrimaryBatch(_ backenddb.NativeSemanticState, _ *backenddb.Snapshot, _ []backenddb.NativePrimaryBatchCombinable) (backenddb.NativeFinalizedPublication, error) {
	if p.seqCalls != nil {
		p.seqCalls.Add(1)
	}
	if p.onSerial != nil {
		return p.onSerial()
	}
	if p.seqFail != nil {
		return backenddb.NativeFinalizedPublication{}, p.seqFail
	}
	lease, err := p.cache.budget.AdmitNativeBytes(uint64(unsafe.Sizeof(testSemanticState{})))
	if err != nil {
		return backenddb.NativeFinalizedPublication{}, err
	}
	st := newTestSemanticState(nil)
	st.refund = lease
	return backenddb.NativeFinalizedPublication{State: st}, nil
}

func (p *w28ParallelCombinablePlan) PrepareCombinedNativePrimaryBatchParallel(
	_ backenddb.NativeSemanticState,
	_ *backenddb.Snapshot,
	_ []backenddb.NativePrimaryBatchCombinable,
	runParallel func(tasks, work int, fn func(int)),
) (backenddb.NativeFinalizedPublication, error) {
	if p.parallelCalls != nil {
		p.parallelCalls.Add(1)
	}
	if p.onParallel != nil {
		return p.onParallel(runParallel)
	}
	const numColTasks = 2
	var active atomic.Int64
	runParallel(numColTasks, 64, func(idx int) {
		if p.tasksSeen != nil {
			p.tasksSeen.Add(1)
		}
		cur := active.Add(1)
		if p.maxConcurrent != nil {
			for {
				prev := p.maxConcurrent.Load()
				if cur <= prev || p.maxConcurrent.CompareAndSwap(prev, cur) {
					break
				}
			}
		}
		time.Sleep(time.Millisecond)
		active.Add(-1)
	})
	lease, err := p.cache.budget.AdmitNativeBytes(uint64(unsafe.Sizeof(testSemanticState{})))
	if err != nil {
		return backenddb.NativeFinalizedPublication{}, err
	}
	st := newTestSemanticState(nil)
	st.refund = lease
	return backenddb.NativeFinalizedPublication{State: st}, nil
}

func w28NewParallelPub(
	t *testing.T,
	cache *DB,
	tx backenddb.NativeConditionalTxn,
	member int,
	nKeys int,
	parallelCalls, seqCalls, standaloneCalls, tasksSeen, maxConcurrent *atomic.Int64,
	onParallel func(runParallel func(tasks, work int, fn func(int))) (backenddb.NativeFinalizedPublication, error),
) (*backenddb.NativePreparedPublication, *w10_5_TestCustody) {
	t.Helper()
	lease, err := cache.cow.budget.AcquireExternal(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(w10_5_TestCustody{}))))
	if err != nil {
		t.Fatal(err)
	}
	custody := &w10_5_TestCustody{lease: lease}
	incs := make([]uint64, nKeys)
	keys := make([][]byte, nKeys)
	effs := make([]txnhistory.Effect, nKeys)
	for k := 0; k < nKeys; k++ {
		inc := uint64(1 + (k % 2))
		key := []byte(fmt.Sprintf("w28-m%02d-k%02d", member, k))
		incs[k] = inc
		keys[k] = key
		effs[k] = txnhistory.Effect{
			Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: inc, Domain: 1, Interpretation: 1},
			Kind:      txnhistory.PointEffect,
			Key:       key,
		}
	}
	plan := &w28ParallelCombinablePlan{
		cache:          cache.cow,
		incarnations:   incs,
		keys:           keys,
		parallelCalls:  parallelCalls,
		seqCalls:       seqCalls,
		standaloneCall: standaloneCalls,
		tasksSeen:      tasksSeen,
		maxConcurrent:  maxConcurrent,
		onParallel:     onParallel,
	}
	pub := &backenddb.NativePreparedPublication{
		Basis:         tx.State(),
		StartSequence: tx.LogicalSequence(),
		Reprepare:     plan,
		Custody:       custody,
		Effects:       effs,
	}
	return pub, custody
}

func TestNativeCOWFlatCombiner_ParallelWaveStepBAndBelowThreshold(t *testing.T) {
	t.Run("above_threshold_dispatches_parallel_step_b", func(t *testing.T) {
		if runtime.GOMAXPROCS(0) < 2 {
			prev := runtime.GOMAXPROCS(2)
			defer runtime.GOMAXPROCS(prev)
		}
		baseGoroutines := runtime.NumGoroutine()
		cache, backend := nativeBridgeFixture(t, true)
		w10_5_SeedSemanticRoot(t, cache, backend)

		var parallelCalls, seqCalls, standaloneCalls, tasksSeen, maxConcurrent atomic.Int64
		const m = 16
		const keysPerTxn = 4 // 16 * 4 = 64 >= cowNativeWaveParallelMinMutations

		txs := make([]backenddb.NativeConditionalTxn, m)
		pubs := make([]*backenddb.NativePreparedPublication, m)
		intents := make([]*backenddb.CommandWALIntent, m)
		for i := 0; i < m; i++ {
			tx, err := backend.BeginNativeConditionalTxn()
			if err != nil {
				t.Fatal(err)
			}
			txs[i] = tx
			pubs[i], _ = w28NewParallelPub(t, cache, tx, i, keysPerTxn, &parallelCalls, &seqCalls, &standaloneCalls, &tasksSeen, &maxConcurrent, nil)
			intents[i] = w10_5_NativeIntent(t, backend, fmt.Sprintf("w28-p-%02d", i))
		}

		// Hold writerMu briefly so all 16 commits queue into one wave.
		cache.cow.writerMu.Lock()
		var wg sync.WaitGroup
		errs := make([]error, m)
		start := make(chan struct{})
		for i := 0; i < m; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				defer txs[idx].Close()
				res, err := txs[idx].CommitNative(pubs[idx], intents[idx], false)
				if err != nil {
					errs[idx] = err
					return
				}
				if !res.LogicalInstalled {
					errs[idx] = fmt.Errorf("commit %d not logically installed", idx)
				}
			}(i)
		}
		close(start)
		deadline := time.Now().Add(2 * time.Second)
		for cache.cowCombiner.queued.Load() < m-1 && time.Now().Before(deadline) {
			runtime.Gosched()
		}
		cache.cow.writerMu.Unlock()
		wg.Wait()

		for i, err := range errs {
			if err != nil {
				t.Fatalf("member %d commit failed: %v", i, err)
			}
		}
		if parallelCalls.Load() == 0 {
			t.Fatalf("expected PrepareCombinedNativePrimaryBatchParallel to run, got parallel=%d seq=%d standalone=%d",
				parallelCalls.Load(), seqCalls.Load(), standaloneCalls.Load())
		}
		if tasksSeen.Load() < 2 {
			t.Fatalf("expected >=2 parallel collection tasks executed, got %d", tasksSeen.Load())
		}
		if p := cache.cow.waveWorkers.Load(); (p == nil || p.spawnedCount() == 0) && runtime.GOMAXPROCS(0) >= 2 {
			t.Fatalf("expected cowWaveWorkerPool workers to spawn for >=64-mutation wave")
		}
		if runtime.GOMAXPROCS(0) >= 2 && cache.cow.waveWorkersDispatches.Load() == 0 {
			t.Fatalf("expected native wave worker dispatches > 0 for gated >=64-mutation wave")
		}
		if got := cache.cowCombiner.nativeFallbacks.Load(); got != 0 {
			t.Fatalf("expected 0 native combiner fallbacks for gated wave, got %d", got)
		}
		if runtime.GOMAXPROCS(0) >= 2 && maxConcurrent.Load() < 2 {
			t.Fatalf("expected >=2 concurrent Step B tasks when GOMAXPROCS=%d, got maxConcurrent=%d", runtime.GOMAXPROCS(0), maxConcurrent.Load())
		}

		// Close DB and confirm zero leaked waveWorkers goroutines.
		if err := cache.Close(); err != nil {
			t.Fatalf("cache.Close: %v", err)
		}
		if got := waitForGoroutinesAtMost(t, baseGoroutines+4, 1*time.Second); got > baseGoroutines+4 {
			t.Fatalf("possible goroutine leak after Close: got=%d base=%d", got, baseGoroutines)
		}
	})

	t.Run("below_threshold_stays_inline_zero_workers", func(t *testing.T) {
		cache, backend := nativeBridgeFixture(t, true)
		w10_5_SeedSemanticRoot(t, cache, backend)

		var parallelCalls, seqCalls, standaloneCalls atomic.Int64
		const m = 4
		const keysPerTxn = 2 // 4 * 2 = 8 < 64

		txs := make([]backenddb.NativeConditionalTxn, m)
		pubs := make([]*backenddb.NativePreparedPublication, m)
		intents := make([]*backenddb.CommandWALIntent, m)
		for i := 0; i < m; i++ {
			tx, err := backend.BeginNativeConditionalTxn()
			if err != nil {
				t.Fatal(err)
			}
			txs[i] = tx
			pubs[i], _ = w28NewParallelPub(t, cache, tx, i, keysPerTxn, &parallelCalls, &seqCalls, &standaloneCalls, nil, nil, nil)
			intents[i] = w10_5_NativeIntent(t, backend, fmt.Sprintf("w28-s-%02d", i))
		}

		cache.cow.writerMu.Lock()
		var wg sync.WaitGroup
		errs := make([]error, m)
		for i := 0; i < m; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				defer txs[idx].Close()
				_, errs[idx] = txs[idx].CommitNative(pubs[idx], intents[idx], false)
			}(i)
		}
		deadline := time.Now().Add(2 * time.Second)
		for cache.cowCombiner.queued.Load() < m-1 && time.Now().Before(deadline) {
			runtime.Gosched()
		}
		cache.cow.writerMu.Unlock()
		wg.Wait()

		for i, err := range errs {
			if err != nil {
				t.Fatalf("small wave member %d failed: %v", i, err)
			}
		}
		if seqCalls.Load() == 0 || parallelCalls.Load() != 0 {
			t.Fatalf("below-threshold wave expected inline seq path: seq=%d parallel=%d standalone=%d",
				seqCalls.Load(), parallelCalls.Load(), standaloneCalls.Load())
		}
		if p := cache.cow.waveWorkers.Load(); p != nil {
			t.Fatalf("below-threshold wave allocated worker pool (%d workers), want nil", p.spawnedCount())
		}
	})
}

func TestNativeCOWFlatCombiner_ParallelWavePartialFailureZeroBudgetLeak(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		prev := runtime.GOMAXPROCS(2)
		defer runtime.GOMAXPROCS(prev)
	}
	cache, backend := nativeBridgeFixture(t, true)
	w10_5_SeedSemanticRoot(t, cache, backend)
	if err := cache.joinSemanticCleanupFrontier(); err != nil {
		t.Fatal(err)
	}
	baseStats := cache.cow.budget.Stats()

	var parallelCalls, seqCalls, standaloneCalls atomic.Int64
	var stateReleased atomic.Bool
	const m = 8
	const keysPerTxn = 8 // 8 * 8 = 64 >= threshold

	onParallelFail := func(runParallel func(tasks, work int, fn func(int))) (backenddb.NativeFinalizedPublication, error) {
		var ran atomic.Int64
		runParallel(2, 64, func(int) {
			ran.Add(1)
		})
		if ran.Load() != 2 {
			return backenddb.NativeFinalizedPublication{}, fmt.Errorf("expected 2 parallel tasks joined, got %d", ran.Load())
		}
		// Allocate a real COWBudget-charged state and return it ALONGSIDE ErrCOWCapacity
		// while task 0 (c.journal.PrepareEffects) succeeded in the same barrier.
		lease, err := cache.cow.budget.AdmitNativeBytes(uint64(unsafe.Sizeof(testSemanticState{})))
		if err != nil {
			return backenddb.NativeFinalizedPublication{}, err
		}
		st := newTestSemanticState(func() error { stateReleased.Store(true); return nil })
		st.refund = lease
		return backenddb.NativeFinalizedPublication{State: st}, memtable.ErrCOWCapacity
	}

	txs := make([]backenddb.NativeConditionalTxn, m)
	pubs := make([]*backenddb.NativePreparedPublication, m)
	intents := make([]*backenddb.CommandWALIntent, m)
	for i := 0; i < m; i++ {
		tx, err := backend.BeginNativeConditionalTxn()
		if err != nil {
			t.Fatal(err)
		}
		txs[i] = tx
		pubs[i], _ = w28NewParallelPub(t, cache, tx, i, keysPerTxn, &parallelCalls, &seqCalls, &standaloneCalls, nil, nil, onParallelFail)
		pubs[i].Reprepare.(*w28ParallelCombinablePlan).seqFail = memtable.ErrCOWCapacity
		intents[i] = w10_5_NativeIntent(t, backend, fmt.Sprintf("w28-fail-%02d", i))
	}

	cache.cow.writerMu.Lock()
	var wg sync.WaitGroup
	errs := make([]error, m)
	for i := 0; i < m; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			defer txs[idx].Close()
			res, err := txs[idx].CommitNative(pubs[idx], intents[idx], false)
			if err != nil {
				errs[idx] = err
				return
			}
			if !res.LogicalInstalled {
				errs[idx] = fmt.Errorf("fallback commit %d not installed", idx)
			}
		}(i)
	}
	deadline := time.Now().Add(2 * time.Second)
	for cache.cowCombiner.queued.Load() < m-1 && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	cache.cow.writerMu.Unlock()
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("fallback member %d failed: %v", i, err)
		}
	}
	if parallelCalls.Load() == 0 {
		t.Fatal("expected parallel Step B to run before failing back standalone")
	}
	if seqCalls.Load() != 0 {
		t.Fatalf("expected 0 serial Step B retries while failed parallel pendingState is handed to semanticCleanupLoop, got %d", seqCalls.Load())
	}
	if standaloneCalls.Load() != m {
		t.Fatalf("expected all %d members to fall back standalone pre-LSN, got %d", m, standaloneCalls.Load())
	}
	if err := cache.joinSemanticCleanupFrontier(); err != nil {
		t.Fatal(err)
	}
	if !stateReleased.Load() {
		t.Fatal("expected partial parallel pendingState to be released via semantic cleanup")
	}
	if gotEffects, _, _ := cache.cow.journal.State(); gotEffects != 1+m*keysPerTxn {
		t.Fatalf("journal effects = %d, want %d (seed + %d standalone fallbacks * %d effects, zero leaked prepared mutation)", gotEffects, 1+m*keysPerTxn, m, keysPerTxn)
	}
	budget := cache.cow.budget
	if err := cache.Checkpoint(); err != nil {
		t.Fatalf("checkpoint after fallback: %v", err)
	}
	if err := cache.joinSemanticCleanupFrontier(); err != nil {
		t.Fatalf("join cleanup after checkpoint: %v", err)
	}
	if err := cache.Close(); err != nil {
		t.Fatalf("close after parallel fallback: %v", err)
	}
	finalStats := budget.Stats()
	if finalStats.ReservedBytes != 0 || finalStats.DeferredBytes != 0 || finalStats.Sources != 0 || finalStats.Generations != 0 || finalStats.ExternalLeases != 0 {
		t.Fatalf("COWBudget leaked after parallel partial failure + Close: %+v (base=%+v)", finalStats, baseStats)
	}
}

func TestNativeCOWFlatCombiner_ParallelRetryWaitsForPendingStateRefund(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		prev := runtime.GOMAXPROCS(2)
		defer runtime.GOMAXPROCS(prev)
	}
	cache, backend := nativeBridgeFixture(t, true)
	w10_5_SeedSemanticRoot(t, cache, backend)
	if err := cache.joinSemanticCleanupFrontier(); err != nil {
		t.Fatal(err)
	}
	baseStats := cache.cow.budget.Stats()

	var parallelCalls, seqCalls, standaloneCalls atomic.Int64
	var stateReleased atomic.Bool
	var parallelGID, finishGID atomic.Uint64

	const m = 8
	const keysPerTxn = 8 // 8 * 8 = 64 >= threshold
	const refundBytes = uint64(64 << 10)

	onParallelFail := func(runParallel func(tasks, work int, fn func(int))) (backenddb.NativeFinalizedPublication, error) {
		parallelGID.Store(backenddb.CurrentGoroutineID())
		var ran atomic.Int64
		runParallel(2, 64, func(int) {
			ran.Add(1)
		})
		if ran.Load() != 2 {
			return backenddb.NativeFinalizedPublication{}, fmt.Errorf("expected 2 parallel tasks joined, got %d", ran.Load())
		}
		refundLease, err := cache.cow.budget.AcquireExternalValue(refundBytes)
		if err != nil {
			return backenddb.NativeFinalizedPublication{}, err
		}
		st := newTestSemanticState(func() error {
			finishGID.Store(backenddb.CurrentGoroutineID())
			refundLease.Close()
			stateReleased.Store(true)
			return nil
		})
		return backenddb.NativeFinalizedPublication{State: st}, memtable.ErrCOWCapacity
	}

	txs := make([]backenddb.NativeConditionalTxn, m)
	pubs := make([]*backenddb.NativePreparedPublication, m)
	intents := make([]*backenddb.CommandWALIntent, m)
	for i := 0; i < m; i++ {
		tx, err := backend.BeginNativeConditionalTxn()
		if err != nil {
			t.Fatal(err)
		}
		txs[i] = tx
		pubs[i], _ = w28NewParallelPub(t, cache, tx, i, keysPerTxn, &parallelCalls, &seqCalls, &standaloneCalls, nil, nil, onParallelFail)
		intents[i] = w10_5_NativeIntent(t, backend, fmt.Sprintf("w28-wait-refund-%02d", i))
	}

	cache.cow.writerMu.Lock()
	var wg sync.WaitGroup
	errs := make([]error, m)
	for i := 0; i < m; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			defer txs[idx].Close()
			res, err := txs[idx].CommitNative(pubs[idx], intents[idx], false)
			if err != nil {
				errs[idx] = err
				return
			}
			if !res.LogicalInstalled {
				errs[idx] = fmt.Errorf("member %d not installed", idx)
			}
		}(i)
	}
	deadline := time.Now().Add(2 * time.Second)
	for cache.cowCombiner.queued.Load() < m-1 && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	cache.cow.writerMu.Unlock()
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("member %d failed: %v", i, err)
		}
	}
	if parallelCalls.Load() == 0 {
		t.Fatal("expected parallel Step B attempt")
	}
	if seqCalls.Load() != 0 {
		t.Fatalf("expected 0 serial Step B retries while failed parallel pendingState awaits semanticCleanupLoop, got %d", seqCalls.Load())
	}
	if standaloneCalls.Load() != m {
		t.Fatalf("expected all %d members to fall back standalone pre-LSN, got %d", m, standaloneCalls.Load())
	}
	if err := cache.joinSemanticCleanupFrontier(); err != nil {
		t.Fatalf("join cleanup: %v", err)
	}
	if !stateReleased.Load() {
		t.Fatal("expected failed parallel pendingState to be released by semanticCleanupLoop")
	}
	if finishGID.Load() == 0 || finishGID.Load() == parallelGID.Load() {
		t.Fatalf("expected Finish() on guarded semanticCleanupLoop goroutine, got parallelGID=%d finishGID=%d", parallelGID.Load(), finishGID.Load())
	}
	budget := cache.cow.budget
	if err := cache.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	if err := cache.joinSemanticCleanupFrontier(); err != nil {
		t.Fatalf("join cleanup after checkpoint: %v", err)
	}
	if err := cache.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	finalStats := budget.Stats()
	if finalStats.ReservedBytes != 0 || finalStats.DeferredBytes != 0 || finalStats.Sources != 0 || finalStats.Generations != 0 || finalStats.ExternalLeases != 0 {
		t.Fatalf("COWBudget leaked after guarded cleanup handoff + Close: %+v (base=%+v)", finalStats, baseStats)
	}
}

func TestNativeCOWFlatCombiner_ParallelCapacityNilStateRetriesSerially(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		prev := runtime.GOMAXPROCS(2)
		defer runtime.GOMAXPROCS(prev)
	}
	cache, backend := nativeBridgeFixture(t, true)
	w10_5_SeedSemanticRoot(t, cache, backend)
	if err := cache.joinSemanticCleanupFrontier(); err != nil {
		t.Fatal(err)
	}
	baseStats := cache.cow.budget.Stats()

	var parallelCalls, seqCalls, standaloneCalls atomic.Int64
	const m = 8
	const keysPerTxn = 8

	onParallelFail := func(runParallel func(tasks, work int, fn func(int))) (backenddb.NativeFinalizedPublication, error) {
		var ran atomic.Int64
		runParallel(2, 64, func(int) {
			ran.Add(1)
		})
		if ran.Load() != 2 {
			return backenddb.NativeFinalizedPublication{}, fmt.Errorf("expected 2 parallel tasks joined, got %d", ran.Load())
		}
		return backenddb.NativeFinalizedPublication{}, memtable.ErrCOWCapacity
	}

	txs := make([]backenddb.NativeConditionalTxn, m)
	pubs := make([]*backenddb.NativePreparedPublication, m)
	intents := make([]*backenddb.CommandWALIntent, m)
	for i := 0; i < m; i++ {
		tx, err := backend.BeginNativeConditionalTxn()
		if err != nil {
			t.Fatal(err)
		}
		txs[i] = tx
		pubs[i], _ = w28NewParallelPub(t, cache, tx, i, keysPerTxn, &parallelCalls, &seqCalls, &standaloneCalls, nil, nil, onParallelFail)
		intents[i] = w10_5_NativeIntent(t, backend, fmt.Sprintf("w28-nil-retry-%02d", i))
	}

	cache.cow.writerMu.Lock()
	var wg sync.WaitGroup
	errs := make([]error, m)
	for i := 0; i < m; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			defer txs[idx].Close()
			res, err := txs[idx].CommitNative(pubs[idx], intents[idx], false)
			if err != nil {
				errs[idx] = err
				return
			}
			if !res.LogicalInstalled {
				errs[idx] = fmt.Errorf("member %d not installed", idx)
			}
		}(i)
	}
	deadline := time.Now().Add(2 * time.Second)
	for cache.cowCombiner.queued.Load() < m-1 && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	cache.cow.writerMu.Unlock()
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("member %d failed: %v", i, err)
		}
	}
	if parallelCalls.Load() == 0 {
		t.Fatal("expected parallel Step B attempt")
	}
	if seqCalls.Load() != 1 {
		t.Fatalf("expected 1 serial Step B retry when parallel returned nil State with ErrCOWCapacity, got %d", seqCalls.Load())
	}
	if standaloneCalls.Load() != 0 {
		t.Fatalf("expected combined serial retry to succeed without standalone fallback, got %d standalone calls", standaloneCalls.Load())
	}
	budget := cache.cow.budget
	if err := cache.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	if err := cache.joinSemanticCleanupFrontier(); err != nil {
		t.Fatalf("join cleanup: %v", err)
	}
	if err := cache.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	finalStats := budget.Stats()
	if finalStats.ReservedBytes != 0 || finalStats.DeferredBytes != 0 || finalStats.Sources != 0 || finalStats.Generations != 0 || finalStats.ExternalLeases != 0 {
		t.Fatalf("COWBudget leaked after nil-state serial retry + Close: %+v (base=%+v)", finalStats, baseStats)
	}
}

func TestNativeCOWFlatCombiner_ValidateDependenciesParallelThreshold(t *testing.T) {
	pool := newCOWWaveWorkerPool(4, defaultCOWWaveWorkerThreshold)
	defer pool.Close()

	s := acquireNativeWaveScratch()
	defer releaseNativeWaveScratch(s)
	s.stepBCache = &cowCache{waveWorkersEnabled: true}
	s.stepBCache.waveWorkers.Store(pool)

	// Below 512 deps: work/8 < 64 -> must remain inline with 0 spawned workers.
	var count atomic.Int64
	s.depRunFn(4, 500, func(int) { count.Add(1) })
	if count.Load() != 4 || pool.spawnedCount() != 0 {
		t.Fatalf("work=500 expected inline 4/0, got %d/%d", count.Load(), pool.spawnedCount())
	}

	// At 512 deps: work/8 == 64 -> spawns workers when GOMAXPROCS >= 2.
	count.Store(0)
	s.depRunFn(4, 512, func(int) { count.Add(1) })
	if count.Load() != 4 {
		t.Fatalf("work=512 executed %d, want 4", count.Load())
	}
	if runtime.GOMAXPROCS(0) >= 2 && pool.spawnedCount() == 0 {
		t.Fatal("work=512 expected worker fan-out")
	}
}

func TestNativeCOWFlatCombiner_ZeroAllocRecordAssigned(t *testing.T) {
	req := cowNativeCommandWALRequestPool.Get().(*cowNativeCommandWALRequest)
	if req.waveRecordAssignedFn == nil {
		t.Fatal("expected waveRecordAssignedFn bound in cowNativeCommandWALRequestPool.New")
	}
	bound := req.waveRecordAssignedFn
	allocs := testing.AllocsPerRun(100, func() {
		var member backenddb.NativeCommandWALWaveMember
		member.RecordAssigned = req.waveRecordAssignedFn
		if member.RecordAssigned == nil {
			panic("nil waveRecordAssignedFn")
		}
		regFn, appFn, waveAppFn, waveRecFn := req.registerFn, req.appendFn, req.waveAppendFn, req.waveRecordAssignedFn
		*req = cowNativeCommandWALRequest{registerFn: regFn, appendFn: appFn, waveAppendFn: waveAppFn, waveRecordAssignedFn: waveRecFn}
	})
	cowNativeCommandWALRequestPool.Put(req)
	if allocs != 0 {
		t.Fatalf("zero-alloc waveRecordAssignedFn binding allocated %.2f allocs/op, want 0", allocs)
	}
	_ = bound
}

// Verify err sentinel usage stays clean across platforms.
var _ = errors.Is

type w28DeferredSemanticState struct {
	*testSemanticState
	committed *atomic.Bool
	cancelled *atomic.Bool
}

func (s *w28DeferredSemanticState) CommitDeferredRoots() {
	s.committed.Store(true)
}

func (s *w28DeferredSemanticState) CancelDeferredRoots() {
	s.cancelled.Store(true)
}

var _ backenddb.NativeDeferredRootPublisher = (*w28DeferredSemanticState)(nil)

func TestNativeCOWFlatCombiner_DeferredRootsUnchangedOnPreLSNFailure(t *testing.T) {
	t.Run("happy_path_commits_deferred_roots", func(t *testing.T) {
		if runtime.GOMAXPROCS(0) < 2 {
			prev := runtime.GOMAXPROCS(2)
			defer runtime.GOMAXPROCS(prev)
		}
		cache, backend := nativeBridgeFixture(t, true)
		defer func() { _ = cache.Close() }()
		w10_5_SeedSemanticRoot(t, cache, backend)

		var parallelCalls, seqCalls, standaloneCalls atomic.Int64
		var committed, cancelled, released atomic.Bool
		const m = 8
		const keysPerTxn = 8

		onParallel := func(runParallel func(tasks, work int, fn func(int))) (backenddb.NativeFinalizedPublication, error) {
			runParallel(2, 64, func(int) {})
			lease, err := cache.cow.budget.AdmitNativeBytes(uint64(unsafe.Sizeof(testSemanticState{})))
			if err != nil {
				return backenddb.NativeFinalizedPublication{}, err
			}
			base := newTestSemanticState(func() error { released.Store(true); return nil })
			base.refund = lease
			return backenddb.NativeFinalizedPublication{State: &w28DeferredSemanticState{testSemanticState: base, committed: &committed, cancelled: &cancelled}}, nil
		}

		txs := make([]backenddb.NativeConditionalTxn, m)
		pubs := make([]*backenddb.NativePreparedPublication, m)
		intents := make([]*backenddb.CommandWALIntent, m)
		for i := 0; i < m; i++ {
			tx, err := backend.BeginNativeConditionalTxn()
			if err != nil {
				t.Fatal(err)
			}
			txs[i] = tx
			pubs[i], _ = w28NewParallelPub(t, cache, tx, i, keysPerTxn, &parallelCalls, &seqCalls, &standaloneCalls, nil, nil, onParallel)
			intents[i] = w10_5_NativeIntent(t, backend, fmt.Sprintf("w28-def-ok-%02d", i))
		}

		cache.cow.writerMu.Lock()
		var wg sync.WaitGroup
		errs := make([]error, m)
		for i := 0; i < m; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				defer txs[idx].Close()
				_, errs[idx] = txs[idx].CommitNative(pubs[idx], intents[idx], false)
			}(i)
		}
		deadline := time.Now().Add(2 * time.Second)
		for cache.cowCombiner.queued.Load() < m-1 && time.Now().Before(deadline) {
			runtime.Gosched()
		}
		cache.cow.writerMu.Unlock()
		wg.Wait()

		for i, err := range errs {
			if err != nil {
				t.Fatalf("member %d failed: %v", i, err)
			}
		}
		if !committed.Load() {
			t.Fatal("expected CommitDeferredRoots() to be invoked once wave passed WAL assignment")
		}
		if cancelled.Load() {
			t.Fatal("expected CancelDeferredRoots() NOT to run on committed wave")
		}
	})

	t.Run("zero_assignment_failure_cancels_without_commit", func(t *testing.T) {
		if runtime.GOMAXPROCS(0) < 2 {
			prev := runtime.GOMAXPROCS(2)
			defer runtime.GOMAXPROCS(prev)
		}
		cache, backend := nativeBridgeFixture(t, true)
		defer func() { _ = cache.Close() }()
		w10_5_SeedSemanticRoot(t, cache, backend)

		var parallelCalls, seqCalls, standaloneCalls atomic.Int64
		var committed, cancelled, released atomic.Bool
		const m = 8
		const keysPerTxn = 8

		onParallel := func(runParallel func(tasks, work int, fn func(int))) (backenddb.NativeFinalizedPublication, error) {
			runParallel(2, 64, func(int) {})
			lease, err := cache.cow.budget.AdmitNativeBytes(uint64(unsafe.Sizeof(testSemanticState{})))
			if err != nil {
				return backenddb.NativeFinalizedPublication{}, err
			}
			base := newTestSemanticState(func() error { released.Store(true); return nil })
			base.refund = lease
			return backenddb.NativeFinalizedPublication{State: &w28DeferredSemanticState{testSemanticState: base, committed: &committed, cancelled: &cancelled}}, memtable.ErrCOWCapacity
		}

		txs := make([]backenddb.NativeConditionalTxn, m)
		pubs := make([]*backenddb.NativePreparedPublication, m)
		intents := make([]*backenddb.CommandWALIntent, m)
		for i := 0; i < m; i++ {
			tx, err := backend.BeginNativeConditionalTxn()
			if err != nil {
				t.Fatal(err)
			}
			txs[i] = tx
			pubs[i], _ = w28NewParallelPub(t, cache, tx, i, keysPerTxn, &parallelCalls, &seqCalls, &standaloneCalls, nil, nil, onParallel)
			intents[i] = w10_5_NativeIntent(t, backend, fmt.Sprintf("w28-def-fail-%02d", i))
		}

		cache.cow.writerMu.Lock()
		var wg sync.WaitGroup
		errs := make([]error, m)
		for i := 0; i < m; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				defer txs[idx].Close()
				_, errs[idx] = txs[idx].CommitNative(pubs[idx], intents[idx], false)
			}(i)
		}
		deadline := time.Now().Add(2 * time.Second)
		for cache.cowCombiner.queued.Load() < m-1 && time.Now().Before(deadline) {
			runtime.Gosched()
		}
		cache.cow.writerMu.Unlock()
		wg.Wait()

		for i, err := range errs {
			if err != nil {
				t.Fatalf("fallback member %d failed: %v", i, err)
			}
		}
		if err := cache.joinSemanticCleanupFrontier(); err != nil {
			t.Fatal(err)
		}
		if committed.Load() {
			t.Fatal("expected CommitDeferredRoots() NOT to run on pre-LSN fallback")
		}
		if !cancelled.Load() {
			t.Fatal("expected CancelDeferredRoots() to run synchronously before pre-LSN fallback")
		}
		if !released.Load() {
			t.Fatal("expected deferred state to be released via semanticCleanupLoop")
		}
	})
}

func TestNativeCOWFlatCombiner_ParallelCapacityFallbackWaitsForRefundBeforeStandalone(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		prev := runtime.GOMAXPROCS(2)
		defer runtime.GOMAXPROCS(prev)
	}
	cache, backend := nativeBridgeFixture(t, true)
	defer func() { _ = cache.Close() }()
	w10_5_SeedSemanticRoot(t, cache, backend)

	var parallelCalls, seqCalls, standaloneCalls atomic.Int64
	cleanupEntered := make(chan struct{})
	releaseCleanup := make(chan struct{})
	var enteredOnce sync.Once
	var released atomic.Bool
	const m = 8
	const keysPerTxn = 8

	onParallel := func(runParallel func(tasks, work int, fn func(int))) (backenddb.NativeFinalizedPublication, error) {
		runParallel(2, 64, func(int) {})
		lease, err := cache.cow.budget.AdmitNativeBytes(128 << 10)
		if err != nil {
			return backenddb.NativeFinalizedPublication{}, err
		}
		state := newTestSemanticState(func() error {
			enteredOnce.Do(func() { close(cleanupEntered) })
			<-releaseCleanup
			released.Store(true)
			return nil
		})
		state.refund = lease
		return backenddb.NativeFinalizedPublication{State: state}, memtable.ErrCOWCapacity
	}

	txs := make([]backenddb.NativeConditionalTxn, m)
	pubs := make([]*backenddb.NativePreparedPublication, m)
	intents := make([]*backenddb.CommandWALIntent, m)
	for i := 0; i < m; i++ {
		tx, err := backend.BeginNativeConditionalTxn()
		if err != nil {
			t.Fatal(err)
		}
		txs[i] = tx
		pubs[i], _ = w28NewParallelPub(t, cache, tx, i, keysPerTxn, &parallelCalls, &seqCalls, &standaloneCalls, nil, nil, onParallel)
		intents[i] = w10_5_NativeIntent(t, backend, fmt.Sprintf("w28-wait-refund-%02d", i))
	}

	cache.cow.writerMu.Lock()
	var wg sync.WaitGroup
	errs := make([]error, m)
	for i := 0; i < m; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			defer txs[idx].Close()
			_, errs[idx] = txs[idx].CommitNative(pubs[idx], intents[idx], false)
		}(i)
	}
	deadline := time.Now().Add(2 * time.Second)
	for cache.cowCombiner.queued.Load() < m-1 && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	cache.cow.writerMu.Unlock()

	select {
	case <-cleanupEntered:
	case <-time.After(5 * time.Second):
		close(releaseCleanup)
		wg.Wait()
		t.Fatal("timed out waiting for semanticCleanupLoop to enter failed wave cleanup")
	}
	// While the failed wave's refund is blocked in semanticCleanupLoop:
	// 1. No member may wake and retry standalone yet.
	// 2. Every waiting fallback member must have released db.writeMu.RLock()
	//    so an exclusive db.writeMu.Lock() (e.g. Close()) succeeds promptly.
	time.Sleep(15 * time.Millisecond)
	if got := standaloneCalls.Load(); got != 0 {
		close(releaseCleanup)
		wg.Wait()
		t.Fatalf("expected 0 standalone retries while failed wave cleanup is blocked, got %d", got)
	}
	writeMuAcquired := make(chan struct{})
	go func() {
		cache.writeMu.Lock()
		cache.writeMu.Unlock()
		close(writeMuAcquired)
	}()
	select {
	case <-writeMuAcquired:
	case <-time.After(2 * time.Second):
		close(releaseCleanup)
		<-writeMuAcquired
		wg.Wait()
		t.Fatal("exclusive db.writeMu.Lock() blocked while fallback members waited on joinSemanticCleanupTarget")
	}

	close(releaseCleanup)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("member %d failed: %v", i, err)
		}
	}
	if !released.Load() {
		t.Fatal("expected failed wave state to be released before standalone retry")
	}
	if got := standaloneCalls.Load(); got != m {
		t.Fatalf("expected %d standalone retries, got %d", m, got)
	}
}

func TestNativeCOWFlatCombiner_CleanupCallbackBypassesWaveAdmission(t *testing.T) {
	cache, backend := nativeBridgeFixture(t, true)
	defer func() { _ = cache.Close() }()
	w10_5_SeedSemanticRoot(t, cache, backend)

	tx, err := backend.BeginNativeConditionalTxn()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Close()
	b := cache.NewBatch()
	defer b.Close()
	intent := w10_5_NativeIntent(t, backend, "w28-cleanup-bypass")
	req := &cowNativeCommandWALRequest{intent: intent}
	b.cowState.native = &cowNativeOwner{
		plan:          &backenddb.NativePreparedPublication{Reprepare: &w28ParallelCombinablePlan{}},
		commandWALReq: req,
	}
	defer func() { b.cowState.native = nil }()

	if err := cache.ownedCloseGuard.EnterCleanup(); err != nil {
		t.Fatalf("EnterCleanup: %v", err)
	}
	defer cache.ownedCloseGuard.LeaveCleanup()

	if gotReq, ok := b.eligibleForCOWFlatCombinerNative(false); ok || gotReq != nil {
		t.Fatalf("expected cleanup callback to bypass eligibleForCOWFlatCombinerNative, got ok=%v req=%v", ok, gotReq)
	}
	if err := cache.joinSemanticCleanupTarget(1); err != nil {
		t.Fatalf("expected cleanup callback joinSemanticCleanupTarget to return nil without waiting, got %v", err)
	}
}

func TestNativeCOWFlatCombiner_DrainCancelledWithSeqExact(t *testing.T) {
	cache, _ := nativeBridgeFixture(t, false)
	defer func() { _ = cache.Close() }()
	c := cache.cow

	// Case 1: cancelling a prepared cut with no semantic root returns seq 0
	// even if c.semanticEnqueued is non-zero.
	c.semanticMu.Lock()
	c.semanticEnqueued++
	c.semanticCompleted.Add(1)
	c.semanticMu.Unlock()

	empty := &cowPreparedCut{cache: c, next: &cowReadCut{}}
	seq, err := empty.drainCancelledWithSeq()
	if err != nil {
		t.Fatalf("empty drainCancelledWithSeq: %v", err)
	}
	if seq != 0 {
		t.Fatalf("expected seq=0 when no semantic record enqueued, got %d", seq)
	}

	// Case 2: cancelling a prepared cut owning a semantic state returns the
	// exact sequence assigned to that record.
	var released atomic.Bool
	st := newTestSemanticState(func() error { released.Store(true); return nil })
	withSem := &cowPreparedCut{cache: c, next: &cowReadCut{semanticRootSet: st}}
	seq, err = withSem.drainCancelledWithSeq()
	if err != nil {
		t.Fatalf("semantic drainCancelledWithSeq: %v", err)
	}
	if seq == 0 {
		t.Fatal("expected non-zero seq when semantic record enqueued")
	}
	if err := cache.joinSemanticCleanupTarget(seq); err != nil {
		t.Fatalf("joinSemanticCleanupTarget(%d): %v", seq, err)
	}
	if !released.Load() {
		t.Fatal("expected semantic state released by target seq")
	}
}
