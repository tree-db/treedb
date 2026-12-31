package caching

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/txnhistory"
)

type w10_5_CombinablePlan struct {
	cache          *cowCache
	incarnation    uint64
	key            []byte
	combinedFail   error
	combinedCalls  *atomic.Int64
	standaloneCall *atomic.Int64
}

var _ backenddb.NativePrimaryBatchCombinable = (*w10_5_CombinablePlan)(nil)

func (p *w10_5_CombinablePlan) CanCombineNativePrimaryBatch() bool { return true }

func (p *w10_5_CombinablePlan) InspectNativePrimaryBatch(latest backenddb.NativeSemanticState, visit func(incarnation uint64, key []byte) bool) bool {
	if latest == nil {
		return false
	}
	return visit(p.incarnation, p.key)
}

func (p *w10_5_CombinablePlan) PrepareNativePublication(_ backenddb.NativeSemanticState, _ *backenddb.Snapshot) (backenddb.NativeFinalizedPublication, error) {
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

func (p *w10_5_CombinablePlan) PrepareCombinedNativePrimaryBatch(_ backenddb.NativeSemanticState, _ *backenddb.Snapshot, _ []backenddb.NativePrimaryBatchCombinable) (backenddb.NativeFinalizedPublication, error) {
	if p.combinedCalls != nil {
		p.combinedCalls.Add(1)
	}
	if p.combinedFail != nil {
		return backenddb.NativeFinalizedPublication{}, p.combinedFail
	}
	lease, err := p.cache.budget.AdmitNativeBytes(uint64(unsafe.Sizeof(testSemanticState{})))
	if err != nil {
		return backenddb.NativeFinalizedPublication{}, err
	}
	st := newTestSemanticState(nil)
	st.refund = lease
	return backenddb.NativeFinalizedPublication{State: st}, nil
}

type w10_5_TestCustody struct {
	releases atomic.Int64
	record   rootpublication.SemanticCleanup
	lease    *memtable.COWExternalLease
}

func (c *w10_5_TestCustody) ReleaseNativeCustody() *rootpublication.SemanticCleanup {
	c.releases.Add(1)
	c.record.Work = c
	return &c.record
}

func (c *w10_5_TestCustody) FinishSemanticCleanup() (rootpublication.SemanticCleanupCompletion, error) {
	lease := c.lease
	c.lease = nil
	c.record.Work = nil
	return rootpublication.SemanticCleanupCompletion{Refund: lease}, nil
}

func w10_5_SeedSemanticRoot(t *testing.T, cache *DB, backend *backenddb.DB) {
	t.Helper()
	registerNativeBridgeTestCommand()
	tx, err := backend.BeginNativeConditionalTxn()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Close()
	plan := &w10_5_CombinablePlan{cache: cache.cow, incarnation: 1, key: []byte("seed")}
	pub := &backenddb.NativePreparedPublication{
		Basis:         tx.State(),
		StartSequence: tx.LogicalSequence(),
		Reprepare:     plan,
		Effects: []txnhistory.Effect{{
			Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1},
			Kind:      txnhistory.PointEffect,
			Key:       []byte("seed"),
		}},
	}
	res, err := tx.CommitNative(pub, w10_5_NativeIntent(t, backend, "seed"), false)
	if err != nil || !res.LogicalInstalled {
		t.Fatalf("seed semantic root failed: res=%+v err=%v", res, err)
	}
}

func w10_5_NativeIntent(t *testing.T, db *backenddb.DB, id string) *backenddb.CommandWALIntent {
	t.Helper()
	payload, err := commitlog.EncodeCollectionInsertBatchByIDPayload("w10_5_col", []commitlog.CollectionDocument{{
		ID:       []byte(id),
		Document: []byte(fmt.Sprintf(`{"id":%q}`, id)),
	}})
	if err != nil {
		t.Fatal(err)
	}
	intent, err := db.NewCommandWALIntent(
		commitlog.CommandKindCollectionInsertBatchByID,
		commitlog.CommandScopeCollection,
		commitlog.PayloadFormatCollectionInsertBatchByIDV1,
		payload,
	)
	if err != nil {
		t.Fatal(err)
	}
	return intent
}

func w10_5_NewNativePub(t *testing.T, cache *DB, tx backenddb.NativeConditionalTxn, key string, combinedFail error, combinedCalls, standaloneCalls *atomic.Int64) (*backenddb.NativePreparedPublication, *w10_5_TestCustody) {
	t.Helper()
	lease, err := cache.cow.budget.AcquireExternal(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(w10_5_TestCustody{}))))
	if err != nil {
		t.Fatal(err)
	}
	custody := &w10_5_TestCustody{lease: lease}
	plan := &w10_5_CombinablePlan{
		cache:          cache.cow,
		incarnation:    1,
		key:            []byte(key),
		combinedFail:   combinedFail,
		combinedCalls:  combinedCalls,
		standaloneCall: standaloneCalls,
	}
	pub := &backenddb.NativePreparedPublication{
		Basis:         tx.State(),
		StartSequence: tx.LogicalSequence(),
		Reprepare:     plan,
		Custody:       custody,
		Effects: []txnhistory.Effect{{
			Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1},
			Kind:      txnhistory.PointEffect,
			Key:       []byte(key),
		}},
	}
	return pub, custody
}

func TestW10_5_NativeFlatCombinerSolo1ZeroOverhead(t *testing.T) {
	cache, backend := nativeBridgeFixture(t, true)
	w10_5_SeedSemanticRoot(t, cache, backend)

	var combinedCalls, standaloneCalls atomic.Int64
	for i := 0; i < 8; i++ {
		tx, err := backend.BeginNativeConditionalTxn()
		if err != nil {
			t.Fatal(err)
		}
		key := fmt.Sprintf("solo-%d", i)
		pub, _ := w10_5_NewNativePub(t, cache, tx, key, nil, &combinedCalls, &standaloneCalls)
		res, err := tx.CommitNative(pub, w10_5_NativeIntent(t, backend, key), false)
		_ = tx.Close()
		if err != nil || !res.LogicalInstalled || !res.Assigned {
			t.Fatalf("solo commit %d failed: res=%+v err=%v", i, res, err)
		}
	}
	if combinedCalls.Load() != 0 {
		t.Fatalf("solo c=1 unexpectedly invoked combined prepare %d times", combinedCalls.Load())
	}
	if standaloneCalls.Load() != 8 {
		t.Fatalf("solo c=1 standalone prepare calls = %d, want 8", standaloneCalls.Load())
	}
	if g := cache.cowCombiner.nativeGroups.Load(); g != 0 {
		t.Fatalf("solo c=1 native_combiner_groups = %d, want 0", g)
	}
	if c := cache.cowCombiner.nativeCoalescedCommits.Load(); c != 0 {
		t.Fatalf("solo c=1 native_combiner_coalesced_commits = %d, want 0", c)
	}
	if f := cache.cowCombiner.nativeFallbacks.Load(); f != 0 {
		t.Fatalf("solo c=1 native_combiner_fallbacks = %d, want 0", f)
	}
}

func TestW10_5_NativeFlatCombinerPreLSNPressureFallbackAndZeroLeak(t *testing.T) {
	cache, backend := nativeBridgeFixture(t, true)
	w10_5_SeedSemanticRoot(t, cache, backend)

	var combinedCalls, standaloneCalls atomic.Int64
	const workers = 6

	// Hold writerMu briefly so all workers queue into db.cowCombiner together
	// and form one wave, then fail Step B with ErrCOWCapacity BEFORE any LSN.
	cache.cow.writerMu.Lock()
	var (
		wg        sync.WaitGroup
		ready     atomic.Int32
		results   = make([]backenddb.NativePublicationResult, workers)
		errs      = make([]error, workers)
		custodies = make([]*w10_5_TestCustody, workers)
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			tx, err := backend.BeginNativeConditionalTxn()
			if err != nil {
				errs[id] = err
				return
			}
			defer tx.Close()
			key := fmt.Sprintf("prelsn-%d", id)
			pub, cust := w10_5_NewNativePub(t, cache, tx, key, memtable.ErrCOWCapacity, &combinedCalls, &standaloneCalls)
			custodies[id] = cust
			ready.Add(1)
			results[id], errs[id] = tx.CommitNative(pub, w10_5_NativeIntent(t, backend, key), false)
		}(i)
	}

	deadline := time.Now().Add(5 * time.Second)
	for ready.Load() < workers || cache.cowCombiner.queued.Load() < workers-1 {
		if time.Now().After(deadline) {
			cache.cow.writerMu.Unlock()
			t.Fatalf("timed out waiting for workers to queue: ready=%d queued=%d", ready.Load(), cache.cowCombiner.queued.Load())
		}
		time.Sleep(time.Millisecond)
	}
	cache.cow.writerMu.Unlock()
	wg.Wait()

	if combinedCalls.Load() == 0 {
		t.Fatalf("expected Step B combined prepare to be attempted at least once")
	}
	if cache.cowCombiner.poisoned.Load() {
		t.Fatal("Step B pre-LSN ErrCOWCapacity must NOT poison combiner")
	}
	if cache.cowCombiner.nativeFallbacks.Load() == 0 {
		t.Fatal("expected native_combiner_fallbacks > 0 after Step B ErrCOWCapacity")
	}
	for i := 0; i < workers; i++ {
		if errs[i] != nil || !results[i].LogicalInstalled || !results[i].Assigned || results[i].Uncertain {
			t.Fatalf("worker %d fallback failed: res=%+v err=%v", i, results[i], errs[i])
		}
	}
	if standaloneCalls.Load() != workers {
		t.Fatalf("expected all %d workers to succeed on standalone fallback, got %d", workers, standaloneCalls.Load())
	}
	// Checkpoint + join semantic cleanup + Close and explicitly assert zero leaked COWBudget bytes/sources/generations.
	budget := cache.cow.budget
	if err := cache.Checkpoint(); err != nil {
		t.Fatalf("checkpoint after fallback: %v", err)
	}
	if err := cache.joinSemanticCleanupFrontier(); err != nil {
		t.Fatalf("join cleanup: %v", err)
	}
	for i, c := range custodies {
		if got := c.releases.Load(); got != 1 {
			t.Fatalf("custody %d releases=%d, want 1", i, got)
		}
	}
	if err := cache.Close(); err != nil {
		t.Fatalf("close after pre-LSN fallback: %v", err)
	}
	finalStats := budget.Stats()
	if finalStats.ReservedBytes != 0 || finalStats.Sources != 0 || finalStats.Generations != 0 || finalStats.ExternalLeases != 0 {
		t.Fatalf("COWBudget leaked after Checkpoint + joinSemanticCleanupFrontier + Close: %+v", finalStats)
	}
}

func TestW10_5_NativeFlatCombinerPostAssignPoisonAndPanicUnwind(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mode      string // "mid_err", "mid_panic", "after_assign_panic"
		wantCause error
	}{
		{name: "mid_step_c_append_error", mode: "mid_err", wantCause: errors.New("w10_5 injected mid-Step-C append error")},
		{name: "mid_step_c_append_panic", mode: "mid_panic"},
		{name: "post_assign_before_cut_swap_panic", mode: "after_assign_panic"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, backend := nativeBridgeFixture(t, true)
			w10_5_SeedSemanticRoot(t, cache, backend)

			switch tc.mode {
			case "mid_err":
				cache.cowCombiner.onNativeWaveMidAppendForTest = func(memberIdx int) error {
					if memberIdx == 1 {
						return tc.wantCause
					}
					return nil
				}
			case "mid_panic":
				cache.cowCombiner.onNativeWaveMidAppendForTest = func(memberIdx int) error {
					if memberIdx == 2 {
						panic("w10_5 injected mid-Step-C panic")
					}
					return nil
				}
			case "after_assign_panic":
				cache.cowCombiner.onWaveAfterAssignForTest = func(assignedCount int) {
					if assignedCount >= 2 {
						panic("w10_5 injected post-assign panic before cut swap")
					}
				}
			}

			const workers = 4
			cache.cow.writerMu.Lock()
			var (
				wg       sync.WaitGroup
				ready    atomic.Int32
				results  = make([]backenddb.NativePublicationResult, workers)
				errs     = make([]error, workers)
				panicked = make([]bool, workers)
			)
			for i := 0; i < workers; i++ {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					defer func() {
						if r := recover(); r != nil {
							panicked[id] = true
						}
					}()
					tx, err := backend.BeginNativeConditionalTxn()
					if err != nil {
						errs[id] = err
						return
					}
					defer tx.Close()
					key := fmt.Sprintf("poison-%s-%d", tc.mode, id)
					pub, _ := w10_5_NewNativePub(t, cache, tx, key, nil, nil, nil)
					ready.Add(1)
					results[id], errs[id] = tx.CommitNative(pub, w10_5_NativeIntent(t, backend, key), false)
				}(i)
			}

			deadline := time.Now().Add(5 * time.Second)
			for ready.Load() < workers || cache.cowCombiner.queued.Load() < workers-1 {
				if time.Now().After(deadline) {
					cache.cow.writerMu.Unlock()
					t.Fatalf("timed out waiting for workers to queue: ready=%d queued=%d", ready.Load(), cache.cowCombiner.queued.Load())
				}
				time.Sleep(time.Millisecond)
			}
			cache.cow.writerMu.Unlock()

			done := make(chan struct{})
			go func() {
				wg.Wait()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("workers deadlocked during post-assign poison/panic unwind")
			}

			if !cache.cowCombiner.poisoned.Load() {
				t.Fatal("expected combiner to be poisoned after post-assign Step C failure")
			}
			assignedUncertain := 0
			for i := 0; i < workers; i++ {
				if panicked[i] {
					continue
				}
				if errs[i] == nil {
					t.Fatalf("worker %d received false-ACK (err=nil, res=%+v) after post-assign failure", i, results[i])
				}
				if results[i].LogicalInstalled {
					t.Fatalf("worker %d unexpectedly reported LogicalInstalled=true: %+v", i, results[i])
				}
				if results[i].Assigned {
					if !results[i].Uncertain {
						t.Fatalf("assigned worker %d missing Uncertain=true: %+v", i, results[i])
					}
					assignedUncertain++
				}
			}
			if tc.mode == "mid_err" && assignedUncertain == 0 {
				t.Fatal("expected at least 1 assigned worker with Uncertain=true in mid_err mode")
			}

			// Verify db.Close() does NOT hang after poison/panic unwind.
			closeDone := make(chan error, 1)
			go func() {
				closeDone <- cache.Close()
			}()
			select {
			case <-closeDone:
			case <-time.After(10 * time.Second):
				t.Fatal("cache.Close() hung after post-assign poison/panic unwind")
			}
		})
	}
}

type w10_5_WaveBridge struct {
	mu                         sync.Mutex
	cache                      *DB
	wavePreLSNFail             error
	wavePreLSNFailOnce         atomic.Bool
	waveSeqFallbackFailMember0 atomic.Bool
	waveCalls                  atomic.Int64
	waveSawVectored            atomic.Bool
	standaloneSpareCalls       atomic.Int64
	standaloneNoSpareCalls     atomic.Int64
}

func (*w10_5_WaveBridge) NativeCommandWALCompletionBytes() uint64 {
	return uint64(unsafe.Sizeof(w10_5_WaveBridgeReq{}))
}

func (b *w10_5_WaveBridge) PrepareNativeCommandWAL(_ int, _ bool) (backenddb.NativeCommandWALCompletion, error) {
	return &w10_5_WaveBridgeReq{bridge: b}, nil
}

type w10_5_WaveBridgeReq struct {
	bridge      *w10_5_WaveBridge
	assignedLSN uint64
	consumed    bool
}

func (r *w10_5_WaveBridgeReq) RegisterNativeCommandWAL(appendFrame func(bool) (uint64, error)) error {
	if r.consumed {
		return backenddb.ErrClosed
	}
	r.consumed = true
	r.bridge.standaloneNoSpareCalls.Add(1)
	lsn, err := appendFrame(false)
	r.assignedLSN = lsn
	return err
}

func (r *w10_5_WaveBridgeReq) RegisterNativeCommandWALWithSpare(appendFrame func(bool) (uint64, error), spare rootpublication.AcceptedTicket) error {
	if r.consumed {
		return backenddb.ErrClosed
	}
	r.consumed = true
	r.bridge.standaloneSpareCalls.Add(1)
	if spare.Valid() {
		if err := spare.CancelAccepted(); err != nil {
			return err
		}
	}
	lsn, err := appendFrame(false)
	r.assignedLSN = lsn
	return err
}

func (r *w10_5_WaveBridgeReq) RegisterNativeCommandWALWaveWithGuard(
	members []backenddb.NativeCommandWALWaveMember,
	acquireGuard func() (*backenddb.CommandWALStagingGuardV1, error),
) (int, func(), error) {
	if acquireGuard != nil && len(members) > 0 && members[0].Intent != nil && members[0].SharesGuard {
		r.bridge.waveSawVectored.Store(true)
	}
	if r.bridge.waveSeqFallbackFailMember0.CompareAndSwap(true, false) && len(members) > 0 {
		r.bridge.waveCalls.Add(1)
		r.bridge.mu.Lock()
		if req, ok := members[0].Completion.(*w10_5_WaveBridgeReq); ok {
			req.consumed = true
		}
		// Simulate ErrCommandWaveFallback dropping into the sequential loop,
		// consuming member 0, and failing pre-LSN with ErrCOWUnsupported.
		saved := r.bridge.cache.cowCombiner.activeGroup
		r.bridge.cache.cowCombiner.activeGroup = nil
		lsn, err := members[0].AppendFrame(false)
		r.bridge.cache.cowCombiner.activeGroup = saved
		if lsn != 0 {
			return 1, func() { r.bridge.mu.Unlock() }, err
		}
		return 0, func() { r.bridge.mu.Unlock() }, err
	}
	return r.RegisterNativeCommandWALWave(members)
}

func (r *w10_5_WaveBridgeReq) RegisterNativeCommandWALWave(members []backenddb.NativeCommandWALWaveMember) (int, func(), error) {
	r.bridge.waveCalls.Add(1)
	r.bridge.mu.Lock()
	unlocked := false
	defer func() {
		if !unlocked {
			unlocked = true
			r.bridge.mu.Unlock()
		}
	}()
	if r.bridge.wavePreLSNFail != nil && r.bridge.wavePreLSNFailOnce.CompareAndSwap(false, true) {
		// Leave members[i].Spare untouched on assignedCount == 0 return.
		unlocked = true
		return 0, func() { r.bridge.mu.Unlock() }, r.bridge.wavePreLSNFail
	}
	assigned := 0
	for i := range members {
		lsn, err := members[i].AppendFrame(false)
		if lsn != 0 {
			assigned = i + 1
			if req, ok := members[i].Completion.(*w10_5_WaveBridgeReq); ok {
				req.assignedLSN = lsn
			}
		}
		if err != nil {
			if assigned > 0 {
				for k := range members {
					if members[k].Spare.Valid() {
						s := members[k].Spare
						members[k].Spare = rootpublication.AcceptedTicket{}
						_ = s.CancelAccepted()
					}
				}
			}
			unlocked = true
			return assigned, func() { r.bridge.mu.Unlock() }, err
		}
	}
	for k := range members {
		if members[k].Spare.Valid() {
			s := members[k].Spare
			members[k].Spare = rootpublication.AcceptedTicket{}
			_ = s.CancelAccepted()
		}
	}
	unlocked = true
	return assigned, func() { r.bridge.mu.Unlock() }, nil
}

func (r *w10_5_WaveBridgeReq) CompleteNativeCommandWAL(installErr error) (backenddb.NativeCommandWALCompletionResult, error) {
	if installErr != nil {
		return backenddb.NativeCommandWALCompletionResult{AssignedLSN: r.assignedLSN}, installErr
	}
	return backenddb.NativeCommandWALCompletionResult{
		AssignedLSN:       r.assignedLSN,
		WaitAttempted:     true,
		PhysicalCompleted: r.assignedLSN != 0,
	}, nil
}

func (*w10_5_WaveBridgeReq) ReleaseNativeCommandWAL() {}

func TestW10_5_NativeFlatCombinerBridgedWaveFaultsAndSparePreservation(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode string // "mid_err", "mid_panic", "after_assign_panic", "assigned0_spare_preserve"
	}{
		{name: "bridged_mid_step_c_error", mode: "mid_err"},
		{name: "bridged_mid_step_c_panic", mode: "mid_panic"},
		{name: "bridged_after_assign_panic", mode: "after_assign_panic"},
		{name: "bridged_assigned0_fallback_preserves_barrier_spare", mode: "assigned0_spare_preserve"},
		{name: "bridged_vectored_pre_lsn_reject_falls_back_standalone", mode: "vectored_pre_lsn_reject"},
		{name: "bridged_vectored_seq_fallback_member0_err_preserved", mode: "vectored_seq_fallback_member0_err"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, backend := nativeBridgeFixture(t, true)
			bridge := &w10_5_WaveBridge{cache: cache}
			if err := backend.BindNativeCommandWALCompletion(cache.cow.txnOwner, bridge); err != nil {
				t.Fatal(err)
			}
			w10_5_SeedSemanticRoot(t, cache, backend)

			switch tc.mode {
			case "mid_err":
				cache.cowCombiner.onNativeWaveMidAppendForTest = func(memberIdx int) error {
					if memberIdx == 1 {
						return errors.New("w10_5 bridged mid-Step-C error")
					}
					return nil
				}
			case "mid_panic":
				cache.cowCombiner.onNativeWaveMidAppendForTest = func(memberIdx int) error {
					if memberIdx == 2 {
						panic("w10_5 bridged mid-Step-C panic")
					}
					return nil
				}
			case "after_assign_panic":
				cache.cowCombiner.onWaveAfterAssignForTest = func(assignedCount int) {
					if assignedCount >= 2 {
						panic("w10_5 bridged post-assign panic")
					}
				}
			case "assigned0_spare_preserve":
				bridge.wavePreLSNFail = memtable.ErrCOWCapacity
			case "vectored_pre_lsn_reject":
				bridge.wavePreLSNFail = commitlog.ErrRecordTooLarge
			case "vectored_seq_fallback_member0_err":
				bridge.waveSeqFallbackFailMember0.Store(true)
			}

			const workers = 4
			cache.cow.writerMu.Lock()
			var (
				wg       sync.WaitGroup
				ready    atomic.Int32
				results  = make([]backenddb.NativePublicationResult, workers)
				errs     = make([]error, workers)
				panicked = make([]bool, workers)
			)
			for i := 0; i < workers; i++ {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					defer func() {
						if r := recover(); r != nil {
							panicked[id] = true
						}
					}()
					tx, err := backend.BeginNativeConditionalTxn()
					if err != nil {
						errs[id] = err
						return
					}
					defer tx.Close()
					key := fmt.Sprintf("bridged-%s-%d", tc.mode, id)
					pub, _ := w10_5_NewNativePub(t, cache, tx, key, nil, nil, nil)
					ready.Add(1)
					results[id], errs[id] = tx.CommitNative(pub, w10_5_NativeIntent(t, backend, key), true)
				}(i)
			}

			deadline := time.Now().Add(5 * time.Second)
			for ready.Load() < workers || cache.cowCombiner.queued.Load() < workers-1 {
				if time.Now().After(deadline) {
					cache.cow.writerMu.Unlock()
					t.Fatalf("timed out waiting for workers to queue: ready=%d queued=%d", ready.Load(), cache.cowCombiner.queued.Load())
				}
				time.Sleep(time.Millisecond)
			}
			cache.cow.writerMu.Unlock()

			done := make(chan struct{})
			go func() {
				wg.Wait()
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("bridged wave workers deadlocked")
			}

			if bridge.waveCalls.Load() == 0 {
				t.Fatal("expected RegisterNativeCommandWALWave to be called")
			}

			if tc.mode == "vectored_seq_fallback_member0_err" {
				if !bridge.waveSawVectored.Load() {
					t.Fatal("expected vectored wave (RegisterNativeCommandWALWaveWithGuard)")
				}
				if cache.cowCombiner.poisoned.Load() {
					t.Fatal("sequential pre-LSN failure on member 0 must NOT poison combiner")
				}
				member0Errs := 0
				committed := 0
				for i := 0; i < workers; i++ {
					if errs[i] != nil {
						if !errors.Is(errs[i], ErrCOWUnsupported) {
							t.Fatalf("worker %d got masked/unexpected err=%v, want ErrCOWUnsupported", i, errs[i])
						}
						member0Errs++
						continue
					}
					if !results[i].LogicalInstalled || !results[i].Assigned || results[i].Uncertain {
						t.Fatalf("worker %d fallback failed: res=%+v", i, results[i])
					}
					committed++
				}
				if member0Errs != 1 || committed != workers-1 {
					t.Fatalf("member0Errs=%d committed=%d, want 1 and %d", member0Errs, committed, workers-1)
				}
				if got := bridge.standaloneSpareCalls.Load(); got != workers-1 {
					t.Fatalf("standaloneSpareCalls=%d, want %d", got, workers-1)
				}
				if err := cache.Close(); err != nil {
					t.Fatalf("close after sequential fallback member0 err: %v", err)
				}
				return
			}

			if tc.mode == "assigned0_spare_preserve" || tc.mode == "vectored_pre_lsn_reject" {
				if tc.mode == "vectored_pre_lsn_reject" && !bridge.waveSawVectored.Load() {
					t.Fatal("expected vectored wave (RegisterNativeCommandWALWaveWithGuard)")
				}
				if cache.cowCombiner.poisoned.Load() {
					t.Fatalf("assignedCount==0 %v must NOT poison combiner", bridge.wavePreLSNFail)
				}
				for i := 0; i < workers; i++ {
					if errs[i] != nil || !results[i].LogicalInstalled || !results[i].Assigned || results[i].Uncertain {
						t.Fatalf("worker %d fallback failed: res=%+v err=%v", i, results[i], errs[i])
					}
				}
				if got := bridge.standaloneSpareCalls.Load(); got != workers {
					t.Fatalf("expected all %d fallback workers to retain pre-reserved barrierSpare (standaloneSpareCalls=%d, noSpare=%d)",
						workers, got, bridge.standaloneNoSpareCalls.Load())
				}
				if err := cache.Close(); err != nil {
					t.Fatalf("close after spare preservation: %v", err)
				}
				return
			}

			if !cache.cowCombiner.poisoned.Load() {
				t.Fatal("expected combiner to be poisoned after bridged post-assign failure")
			}
			assignedUncertain := 0
			for i := 0; i < workers; i++ {
				if panicked[i] {
					continue
				}
				if errs[i] == nil {
					t.Fatalf("worker %d received false-ACK (res=%+v)", i, results[i])
				}
				if results[i].LogicalInstalled {
					t.Fatalf("worker %d unexpectedly reported LogicalInstalled=true: %+v", i, results[i])
				}
				if results[i].Assigned {
					if !results[i].Uncertain {
						t.Fatalf("assigned worker %d missing Uncertain=true: %+v", i, results[i])
					}
					assignedUncertain++
				}
			}
			if assignedUncertain == 0 {
				t.Fatal("expected at least 1 assigned worker with Uncertain=true")
			}
			closeDone := make(chan error, 1)
			go func() { closeDone <- cache.Close() }()
			select {
			case <-closeDone:
			case <-time.After(10 * time.Second):
				t.Fatal("cache.Close() hung after bridged post-assign poison/panic unwind")
			}
		})
	}
}

func TestW10_5_NativeFlatCombinerDualFenceABvsBADeadlockFreedom(t *testing.T) {
	cache, backend := nativeBridgeFixture(t, true)
	w10_5_SeedSemanticRoot(t, cache, backend)

	var fenceA, fenceB sync.Mutex
	keyA := uintptr(unsafe.Pointer(&fenceA))
	keyB := uintptr(unsafe.Pointer(&fenceB))

	const (
		workers = 16
		iters   = 25
	)
	var (
		wg     sync.WaitGroup
		ready  atomic.Int32
		errCh  = make(chan error, workers)
		doneCh = make(chan struct{})
	)
	// Hold writerMu briefly until the initial mixed A+B workers queue together in
	// db.cowCombiner (matching TestW10_5_NativeFlatCombinerPreLSNPressureFallbackAndZeroLeak),
	// ensuring deterministic wave coalescing even on low-core/GOMAXPROCS=1 runners,
	// then run all remaining concurrent A+B vs B+A iterations unthrottled.
	cache.cow.writerMu.Lock()
	writerLocked := true
	defer func() {
		if writerLocked {
			cache.cow.writerMu.Unlock()
		}
	}()
	// Half of the workers carry fenceA, half carry fenceB; waves gather A+B and B+A
	// arrival orderings concurrently and must always acquire fences in ascending uintptr order.
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			useA := id%2 == 0
			for iter := 0; iter < iters; iter++ {
				// Alternate fence ownership across iterations to mix A+B and B+A waves.
				if iter%2 == 1 {
					useA = !useA
				}
				tx, err := backend.BeginNativeConditionalTxn()
				if err != nil {
					if iter == 0 {
						ready.Add(1)
					}
					errCh <- err
					return
				}
				key := fmt.Sprintf("dualfence-%02d-%04d", id, iter)
				pub, _ := w10_5_NewNativePub(t, cache, tx, key, nil, nil, nil)
				var bumped atomic.Int64
				if useA {
					pub.BeforeLogicalInstall = fenceA.Lock
					pub.AfterLogicalInstall = func(bool) { fenceA.Unlock() }
					pub.LogicalInstallFenceKey = keyA
					pub.AcquireLogicalInstallFence = fenceA.Lock
					pub.ReleaseLogicalInstallFence = fenceA.Unlock
				} else {
					pub.BeforeLogicalInstall = fenceB.Lock
					pub.AfterLogicalInstall = func(bool) { fenceB.Unlock() }
					pub.LogicalInstallFenceKey = keyB
					pub.AcquireLogicalInstallFence = fenceB.Lock
					pub.ReleaseLogicalInstallFence = fenceB.Unlock
				}
				pub.BumpLogicalInstallSeq = func(installed bool) {
					if installed {
						bumped.Add(1)
					}
				}
				if iter == 0 {
					ready.Add(1)
				}
				res, err := tx.CommitNative(pub, w10_5_NativeIntent(t, backend, key), false)
				_ = tx.Close()
				if err != nil || !res.LogicalInstalled {
					errCh <- fmt.Errorf("w=%d iter=%d err=%v res=%+v", id, iter, err, res)
					return
				}
				if bumped.Load() != 1 {
					// Solo path runs AfterLogicalInstall instead of BumpLogicalInstallSeq;
					// wave path runs BumpLogicalInstallSeq exactly once.
					if bumped.Load() > 1 {
						errCh <- fmt.Errorf("w=%d iter=%d double bump=%d", id, iter, bumped.Load())
						return
					}
				}
			}
		}(w)
	}
	queueDeadline := time.Now().Add(5 * time.Second)
	for ready.Load() < workers || cache.cowCombiner.queued.Load() < workers-1 {
		if len(errCh) > 0 || time.Now().After(queueDeadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	writerLocked = false
	cache.cow.writerMu.Unlock()

	go func() {
		wg.Wait()
		close(doneCh)
	}()
	select {
	case <-doneCh:
	case <-time.After(20 * time.Second):
		t.Fatal("deadlock detected in A+B vs B+A dual-fence concurrent wave commits")
	}
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if cache.cowCombiner.nativeGroups.Load() == 0 {
		t.Fatal("expected dual-fence commits to coalesce into native waves")
	}
}

func TestW10_5_NativeFlatCombinerJournalCapacityCapNoSpuriousBarrier(t *testing.T) {
	// Two individually-fitting point-effect commits (jCap/2 + 1 each) exceed
	// c.txnJournalCapacity() when combined into one wave; Step A's cumulative
	// cap must fall back cleanly pre-LSN so txnhistory never collapses into a
	// spurious CapacityBarrierEffect.
	cache, backend := nativeBridgeFixture(t, true)
	w10_5_SeedSemanticRoot(t, cache, backend)

	jCap := cache.cow.txnJournalCapacity()
	if jCap < 8 {
		t.Fatalf("unexpected tiny txnJournalCapacity=%d", jCap)
	}
	perTxnEffects := jCap/2 + 1
	if perTxnEffects > cowNativeFlatCombinerMaxGroupEffects {
		perTxnEffects = cowNativeFlatCombinerMaxGroupEffects/2 + 1
	}
	if perTxnEffects > jCap {
		t.Fatalf("test sizing bug: perTxnEffects=%d > jCap=%d", perTxnEffects, jCap)
	}

	// Hold writerMu briefly so both workers enqueue together into the SAME native
	// combiner wave; Step A's cumulative journal-capacity cap must reject the
	// second member (causing clean pre-LSN fallback for both) so txnhistory never
	// collapses into a spurious CapacityBarrierEffect, while both commits still
	// succeed individually without evicting each other's startSeq.
	const workers = 2
	var (
		ready atomic.Int32
		start = make(chan struct{})
		wg    sync.WaitGroup
		errCh = make(chan error, workers)
		ns    = txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: 1, Domain: 1, Interpretation: 1}
	)
	cache.cow.writerMu.Lock()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			tx, err := backend.BeginNativeConditionalTxn()
			if err != nil {
				errCh <- err
				return
			}
			effects := make([]txnhistory.Effect, perTxnEffects)
			for i := range effects {
				effects[i] = txnhistory.Effect{
					Namespace: ns,
					Kind:      txnhistory.PointEffect,
					Key:       []byte(fmt.Sprintf("cap-w%02d-k%04d", id, i)),
				}
			}
			key := fmt.Sprintf("cap-primary-w%02d", id)
			pub, _ := w10_5_NewNativePub(t, cache, tx, key, nil, nil, nil)
			pub.Effects = effects
			intent := w10_5_NativeIntent(t, backend, key)
			ready.Add(1)
			<-start
			res, err := tx.CommitNative(pub, intent, false)
			_ = tx.Close()
			if err != nil || !res.LogicalInstalled {
				errCh <- fmt.Errorf("worker %d commit failed: res=%+v err=%v", id, res, err)
			}
		}(w)
	}
	for ready.Load() < workers {
		time.Sleep(time.Millisecond)
	}
	close(start)
	// Wait until at least 1 follower reaches the combiner queue (leader + follower = 2).
	deadline := time.Now().Add(2 * time.Second)
	for cache.cowCombiner.queued.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cache.cow.writerMu.Unlock()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	if cache.cow.journal == nil {
		t.Fatal("expected COW txn journal to be active")
	}
	bStats := cache.cow.journal.BarrierStats()
	if bStats.EffectCapacity != 0 || bStats.ByteCapacity != 0 {
		t.Fatalf("expected ZERO spurious capacity barriers from wave combining, got EffectCapacity=%d ByteCapacity=%d",
			bStats.EffectCapacity, bStats.ByteCapacity)
	}
	if cache.cowCombiner.nativeFallbacks.Load() == 0 {
		t.Fatal("expected wave-cap pre-LSN fallbacks > 0 when combined effects exceed journal capacity")
	}

	// Verify releaseNativeWaveScratch discards oversized maps/slices instead of
	// pooling them.
	big := acquireNativeWaveScratch()
	for i := 0; i < cowNativeFlatCombinerMaxRetainCap+16; i++ {
		big.pointFlags[nativeWavePointKey{ns: ns, key: fmt.Sprintf("big-%d", i)}] = nativeWavePointWrite
	}
	big.combinedEffects = make([]txnhistory.Effect, cowNativeFlatCombinerMaxRetainCap+16)
	releaseNativeWaveScratch(big)
	reused := acquireNativeWaveScratch()
	if cap(reused.combinedEffects) > cowNativeFlatCombinerMaxRetainCap {
		t.Fatalf("oversized scratch was returned to pool: cap=%d > maxRetain=%d",
			cap(reused.combinedEffects), cowNativeFlatCombinerMaxRetainCap)
	}
	releaseNativeWaveScratch(reused)
}
