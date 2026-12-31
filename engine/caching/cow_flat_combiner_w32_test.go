package caching

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/txnhistory"
)

func w32QueueReq(fc *cowFlatCombiner, req *cowCombinerReq) {
	req.next = nil
	if fc.tail == nil {
		fc.head = req
		fc.tail = req
	} else {
		fc.tail.next = req
		fc.tail = req
	}
	fc.queued.Add(1)
}

func w32MakeNativeQueueReq(deps, effects int, withPlan bool) *cowCombinerReq {
	var plan *backenddb.NativePreparedPublication
	if withPlan {
		plan = &backenddb.NativePreparedPublication{}
		if deps > 0 {
			plan.Dependencies = make([]txnhistory.Dependency, deps)
		}
		if effects > 0 {
			plan.Effects = make([]txnhistory.Effect, effects)
		}
	}
	b := &Batch{
		cowState: &cowBatchState{
			native: &cowNativeOwner{
				plan: plan,
			},
		},
	}
	return &cowCombinerReq{
		isNative:        true,
		b:               b,
		nativeReq:       &cowNativeCommandWALRequest{},
		nativeHasBridge: true,
		done:            make(chan struct{}, 1),
	}
}

func TestPopCompatibleNativeLockedRespectsDepsAndEffectsBudget(t *testing.T) {
	t.Run("deps_exact_boundary_and_fifo_stop", func(t *testing.T) {
		var fc cowFlatCombiner
		w1 := w32MakeNativeQueueReq(6, 0, true)
		w2 := w32MakeNativeQueueReq(4, 0, true)
		w3 := w32MakeNativeQueueReq(1, 0, true)
		w4 := w32MakeNativeQueueReq(0, 0, true)
		for _, r := range []*cowCombinerReq{w1, w2, w3, w4} {
			w32QueueReq(&fc, r)
		}

		leader := w32MakeNativeQueueReq(cowNativeFlatCombinerMaxGroupDeps-10, 0, true)
		dst := []*cowCombinerReq{leader}

		fc.mu.Lock()
		got := fc.popCompatibleNativeLocked(true, false, len(leader.b.cowState.native.plan.Dependencies), 0, dst)
		fc.mu.Unlock()

		if len(got) != 3 || got[0] != leader || got[1] != w1 || got[2] != w2 {
			t.Fatalf("expected [leader, w1, w2] at exact deps boundary, got len=%d", len(got))
		}
		if w1.next != nil || w2.next != nil {
			t.Fatal("expected popped requests to have cleared next pointers")
		}
		if fc.head != w3 || fc.head.next != w4 || fc.tail != w4 || w4.next != nil {
			t.Fatalf("expected FIFO queue intact starting at w3->w4, got head=%p next=%p tail=%p", fc.head, fc.head.next, fc.tail)
		}
		if q := fc.queued.Load(); q != 2 {
			t.Fatalf("expected queued=2, got %d", q)
		}
	})

	t.Run("effects_exact_boundary_and_fifo_stop", func(t *testing.T) {
		var fc cowFlatCombiner
		w1 := w32MakeNativeQueueReq(0, 6, true)
		w2 := w32MakeNativeQueueReq(0, 4, true)
		w3 := w32MakeNativeQueueReq(0, 1, true)
		w4 := w32MakeNativeQueueReq(0, 0, true)
		for _, r := range []*cowCombinerReq{w1, w2, w3, w4} {
			w32QueueReq(&fc, r)
		}

		leader := w32MakeNativeQueueReq(0, cowNativeFlatCombinerMaxGroupEffects-10, true)
		dst := []*cowCombinerReq{leader}

		fc.mu.Lock()
		got := fc.popCompatibleNativeLocked(true, false, 0, len(leader.b.cowState.native.plan.Effects), dst)
		fc.mu.Unlock()

		if len(got) != 3 || got[0] != leader || got[1] != w1 || got[2] != w2 {
			t.Fatalf("expected [leader, w1, w2] at exact effects boundary, got len=%d", len(got))
		}
		if w1.next != nil || w2.next != nil {
			t.Fatal("expected popped requests to have cleared next pointers")
		}
		if fc.head != w3 || fc.head.next != w4 || fc.tail != w4 || w4.next != nil {
			t.Fatalf("expected FIFO queue intact starting at w3->w4, got head=%p next=%p tail=%p", fc.head, fc.head.next, fc.tail)
		}
		if q := fc.queued.Load(); q != 2 {
			t.Fatalf("expected queued=2, got %d", q)
		}
	})

	t.Run("mixed_deps_and_effects_and_nil_plan", func(t *testing.T) {
		var fc cowFlatCombiner
		wNil := w32MakeNativeQueueReq(0, 0, false)
		wOver := w32MakeNativeQueueReq(2, 6, true)
		wZero := w32MakeNativeQueueReq(0, 0, true)
		for _, r := range []*cowCombinerReq{wNil, wOver, wZero} {
			w32QueueReq(&fc, r)
		}

		leader := w32MakeNativeQueueReq(cowNativeFlatCombinerMaxGroupDeps-2, cowNativeFlatCombinerMaxGroupEffects-5, true)
		dst := []*cowCombinerReq{leader}

		fc.mu.Lock()
		got := fc.popCompatibleNativeLocked(
			true,
			false,
			len(leader.b.cowState.native.plan.Dependencies),
			len(leader.b.cowState.native.plan.Effects),
			dst,
		)
		fc.mu.Unlock()

		if len(got) != 2 || got[0] != leader || got[1] != wNil {
			t.Fatalf("expected [leader, wNil], got len=%d", len(got))
		}
		if fc.head != wOver || fc.head.next != wZero || fc.tail != wZero {
			t.Fatalf("expected FIFO queue intact starting at wOver->wZero, got head=%p tail=%p", fc.head, fc.tail)
		}
		if q := fc.queued.Load(); q != 2 {
			t.Fatalf("expected queued=2, got %d", q)
		}
	})
}

func TestPopCompatibleNativeLockedLeaderExceedsBudgetLeavesQueueIntact(t *testing.T) {
	t.Run("leader_deps_over_budget", func(t *testing.T) {
		var fc cowFlatCombiner
		w1 := w32MakeNativeQueueReq(0, 0, true)
		w2 := w32MakeNativeQueueReq(0, 0, true)
		w32QueueReq(&fc, w1)
		w32QueueReq(&fc, w2)

		leader := w32MakeNativeQueueReq(1, 0, true)
		dst := []*cowCombinerReq{leader}

		fc.mu.Lock()
		got := fc.popCompatibleNativeLocked(true, false, cowNativeFlatCombinerMaxGroupDeps+1, 0, dst)
		fc.mu.Unlock()

		if len(got) != 1 || got[0] != leader {
			t.Fatalf("expected no waiters popped when leader deps exceed cap, got len=%d", len(got))
		}
		if fc.head != w1 || fc.head.next != w2 || fc.tail != w2 {
			t.Fatal("expected queued waiters completely untouched")
		}
		if q := fc.queued.Load(); q != 2 {
			t.Fatalf("expected queued=2, got %d", q)
		}
	})

	t.Run("leader_effects_over_budget", func(t *testing.T) {
		var fc cowFlatCombiner
		w1 := w32MakeNativeQueueReq(0, 0, true)
		w2 := w32MakeNativeQueueReq(0, 0, true)
		w32QueueReq(&fc, w1)
		w32QueueReq(&fc, w2)

		leader := w32MakeNativeQueueReq(0, 1, true)
		dst := []*cowCombinerReq{leader}

		fc.mu.Lock()
		got := fc.popCompatibleNativeLocked(true, false, 0, cowNativeFlatCombinerMaxGroupEffects+1, dst)
		fc.mu.Unlock()

		if len(got) != 1 || got[0] != leader {
			t.Fatalf("expected no waiters popped when leader effects exceed cap, got len=%d", len(got))
		}
		if fc.head != w1 || fc.head.next != w2 || fc.tail != w2 {
			t.Fatal("expected queued waiters completely untouched")
		}
		if q := fc.queued.Load(); q != 2 {
			t.Fatalf("expected queued=2, got %d", q)
		}
	})

	t.Run("leader_exact_budget_pops_zero_cost_only", func(t *testing.T) {
		var fc cowFlatCombiner
		w1 := w32MakeNativeQueueReq(0, 0, true)
		w2 := w32MakeNativeQueueReq(1, 0, true)
		w32QueueReq(&fc, w1)
		w32QueueReq(&fc, w2)

		leader := w32MakeNativeQueueReq(0, 0, true)
		dst := []*cowCombinerReq{leader}

		fc.mu.Lock()
		got := fc.popCompatibleNativeLocked(true, false, cowNativeFlatCombinerMaxGroupDeps, cowNativeFlatCombinerMaxGroupEffects, dst)
		fc.mu.Unlock()

		if len(got) != 2 || got[0] != leader || got[1] != w1 {
			t.Fatalf("expected [leader, w1] when leader is at exact budget, got len=%d", len(got))
		}
		if fc.head != w2 || fc.tail != w2 {
			t.Fatal("expected w2 to remain queued")
		}
		if q := fc.queued.Load(); q != 1 {
			t.Fatalf("expected queued=1, got %d", q)
		}
	})
}

func TestNativeWaveScratchRetainCapUpTo20480(t *testing.T) {
	if cowFlatCombinerMaxGroup != 32 {
		t.Fatalf("cowFlatCombinerMaxGroup = %d, want 32", cowFlatCombinerMaxGroup)
	}
	if cowFlatCombinerMaxGroupEntries != 20480 {
		t.Fatalf("cowFlatCombinerMaxGroupEntries = %d, want 20480", cowFlatCombinerMaxGroupEntries)
	}
	if cowNativeFlatCombinerMaxGroupDeps != 20480 {
		t.Fatalf("cowNativeFlatCombinerMaxGroupDeps = %d, want 20480", cowNativeFlatCombinerMaxGroupDeps)
	}
	if cowNativeFlatCombinerMaxGroupEffects != 20480 {
		t.Fatalf("cowNativeFlatCombinerMaxGroupEffects = %d, want 20480", cowNativeFlatCombinerMaxGroupEffects)
	}
	if cowNativeFlatCombinerMaxRetainCap != 20480 {
		t.Fatalf("cowNativeFlatCombinerMaxRetainCap = %d, want 20480", cowNativeFlatCombinerMaxRetainCap)
	}

	newScratch := func() *nativeWaveScratch {
		s := &nativeWaveScratch{
			pointFlags:   make(map[nativeWavePointKey]uint8, 16),
			primaryState: make(map[nativeWavePrimaryKey]nativeWavePrimaryState, 16),
		}
		s.inspectFn = s.inspectPrimaryKey
		s.finalDocFn = s.lookupFinalDoc
		s.depRunFn = s.runDepsParallel
		s.stepBRunFn = s.runStepBParallel
		return s
	}
	ns := txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}

	t.Run("retains_at_exact_20480", func(t *testing.T) {
		s := newScratch()
		for i := 0; i < cowNativeFlatCombinerMaxRetainCap; i++ {
			k := fmt.Sprintf("k-%d", i)
			s.pointFlags[nativeWavePointKey{ns: ns, key: k}] = nativeWavePointWrite
			s.primaryState[nativeWavePrimaryKey{incarnation: 1, key: k}] = nativeWavePrimaryState{}
		}
		s.combinedEffects = make([]txnhistory.Effect, 0, cowNativeFlatCombinerMaxRetainCap)
		s.preMembers[0].keys = make([]nativeWavePreRebaseKey, 0, cowNativeFlatCombinerMaxRetainCap)

		releaseNativeWaveScratch(s)

		if s.inspectFn == nil || s.finalDocFn == nil || s.depRunFn == nil || s.stepBRunFn == nil {
			t.Fatal("expected scratch at exact 20480 retain cap to be retained (not discarded)")
		}
		if len(s.pointFlags) != 0 || len(s.primaryState) != 0 || len(s.combinedEffects) != 0 || len(s.preMembers[0].keys) != 0 {
			t.Fatal("expected retained scratch maps and slices to be cleared to len 0")
		}
		if cap(s.combinedEffects) != cowNativeFlatCombinerMaxRetainCap {
			t.Fatalf("combinedEffects cap = %d, want %d", cap(s.combinedEffects), cowNativeFlatCombinerMaxRetainCap)
		}
		if cap(s.preMembers[0].keys) != cowNativeFlatCombinerMaxRetainCap {
			t.Fatalf("preMembers[0].keys cap = %d, want %d", cap(s.preMembers[0].keys), cowNativeFlatCombinerMaxRetainCap)
		}
	})

	t.Run("discards_slice_above_20480", func(t *testing.T) {
		s := newScratch()
		s.combinedEffects = make([]txnhistory.Effect, 0, cowNativeFlatCombinerMaxRetainCap+1)

		releaseNativeWaveScratch(s)

		if s.inspectFn != nil {
			t.Fatal("expected scratch with combinedEffects cap 20481 to be discarded")
		}
		reused := acquireNativeWaveScratch()
		if cap(reused.combinedEffects) > cowNativeFlatCombinerMaxRetainCap {
			t.Fatalf("oversized scratch was returned to pool: cap=%d > %d",
				cap(reused.combinedEffects), cowNativeFlatCombinerMaxRetainCap)
		}
		releaseNativeWaveScratch(reused)
	})

	t.Run("discards_map_above_20480", func(t *testing.T) {
		s := newScratch()
		for i := 0; i < cowNativeFlatCombinerMaxRetainCap+1; i++ {
			s.pointFlags[nativeWavePointKey{ns: ns, key: fmt.Sprintf("m-%d", i)}] = nativeWavePointWrite
		}

		releaseNativeWaveScratch(s)

		if s.inspectFn != nil {
			t.Fatal("expected scratch with pointFlags len 20481 to be discarded")
		}
	})
}

func TestW32_NativeFlatCombiner32Members512EffectsSingleWave(t *testing.T) {
	limits := memtable.DefaultCOWLimits()
	limits.MaxInFlightBytes = 512 << 20
	cache, backend := nativeBridgeFixtureWithLimits(t, true, limits)
	w10_5_SeedSemanticRoot(t, cache, backend)

	const (
		workers          = 32
		effectsPerMember = 512
	)
	if jCap := cache.cow.txnJournalCapacity(); jCap < workers*effectsPerMember {
		t.Fatalf("expected txnJournalCapacity >= %d for 32x512 wave test, got %d", workers*effectsPerMember, jCap)
	}

	var (
		combinedCalls   atomic.Int64
		standaloneCalls atomic.Int64
		ready           atomic.Int32
		start           = make(chan struct{})
		wg              sync.WaitGroup
		errCh           = make(chan error, workers)
		ns              = txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}
	)

	type w32Job struct {
		id     int
		tx     backenddb.NativeConditionalTxn
		pub    *backenddb.NativePreparedPublication
		intent *backenddb.CommandWALIntent
	}
	jobs := make([]w32Job, workers)
	for w := 0; w < workers; w++ {
		tx, err := backend.BeginNativeConditionalTxn()
		if err != nil {
			t.Fatal(err)
		}
		deps := make([]txnhistory.Dependency, effectsPerMember)
		effects := make([]txnhistory.Effect, effectsPerMember)
		for i := 0; i < effectsPerMember; i++ {
			k := []byte(fmt.Sprintf("w32-w%02d-k%04d", w, i))
			deps[i] = txnhistory.Dependency{Namespace: ns, Kind: txnhistory.PointEffect, Key: k}
			effects[i] = txnhistory.Effect{Namespace: ns, Kind: txnhistory.PointEffect, Key: k}
		}
		key := fmt.Sprintf("w32-primary-w%02d", w)
		pub, _ := w10_5_NewNativePub(t, cache, tx, key, nil, &combinedCalls, &standaloneCalls)
		pub.Dependencies = deps
		pub.Effects = effects
		intent := w10_5_NativeIntent(t, backend, key)
		jobs[w] = w32Job{id: w, tx: tx, pub: pub, intent: intent}
	}

	cache.cow.writerMu.Lock()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(job w32Job) {
			defer wg.Done()
			ready.Add(1)
			<-start
			res, err := job.tx.CommitNative(job.pub, job.intent, false)
			_ = job.tx.Close()
			if err != nil || !res.LogicalInstalled {
				errCh <- fmt.Errorf("worker %d commit failed: res=%+v err=%v", job.id, res, err)
			}
		}(jobs[w])
	}

	for ready.Load() < workers {
		time.Sleep(time.Millisecond)
	}
	close(start)

	deadline := time.Now().Add(5 * time.Second)
	for cache.cowCombiner.queued.Load() < workers-1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	queued := cache.cowCombiner.queued.Load()
	cache.cow.writerMu.Unlock()
	if queued != workers-1 {
		wg.Wait()
		t.Fatalf("expected %d followers queued before writerMu unlock, got %d", workers-1, queued)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	if fb := cache.cowCombiner.nativeFallbacks.Load(); fb != 0 {
		t.Fatalf("expected 0 nativeFallbacks for 32x512 wave, got %d", fb)
	}
	if groups := cache.cowCombiner.nativeGroups.Load(); groups != 1 {
		t.Fatalf("expected 1 native group wave for 32x512 commits, got %d", groups)
	}
	if cc := combinedCalls.Load(); cc != 1 {
		t.Fatalf("expected 1 combined prepare call, got %d", cc)
	}
	if sc := standaloneCalls.Load(); sc != 0 {
		t.Fatalf("expected 0 standalone prepare calls, got %d", sc)
	}
	if cache.cow.journal != nil {
		bStats := cache.cow.journal.BarrierStats()
		if bStats.EffectCapacity != 0 || bStats.ByteCapacity != 0 {
			t.Fatalf("expected 0 capacity barriers, got EffectCapacity=%d ByteCapacity=%d",
				bStats.EffectCapacity, bStats.ByteCapacity)
		}
	}
}
