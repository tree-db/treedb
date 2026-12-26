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
	adopted        *atomic.Int64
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

func (p *w10_5_CombinablePlan) AdoptCombinedNativePrimaryBatch(_ backenddb.NativeSemanticState, _ []backenddb.NativePrimaryBatchCombinable) {
	if p.adopted != nil {
		p.adopted.Add(1)
	}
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

func w10_5_NewNativePub(t *testing.T, cache *DB, tx backenddb.NativeConditionalTxn, key string, combinedFail error, combinedCalls, standaloneCalls, adopted *atomic.Int64) (*backenddb.NativePreparedPublication, *w10_5_TestCustody) {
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
		adopted:        adopted,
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
		pub, _ := w10_5_NewNativePub(t, cache, tx, key, nil, &combinedCalls, &standaloneCalls, nil)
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

	var combinedCalls, standaloneCalls, adopted atomic.Int64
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
			pub, cust := w10_5_NewNativePub(t, cache, tx, key, memtable.ErrCOWCapacity, &combinedCalls, &standaloneCalls, &adopted)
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
	if adopted.Load() != 0 {
		t.Fatalf("Step B failure must never adopt combined custody, got %d", adopted.Load())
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
	// Checkpoint + join semantic cleanup and verify zero leaked custody/leases.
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
					if memberIdx == 1 {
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
					pub, _ := w10_5_NewNativePub(t, cache, tx, key, nil, nil, nil, nil)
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
