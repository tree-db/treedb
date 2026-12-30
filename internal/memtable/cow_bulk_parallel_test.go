package memtable

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/node"
)

func testParallelRunner(tasks, _ int, fn func(int)) {
	var wg sync.WaitGroup
	for i := 0; i < tasks; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			fn(idx)
		}(i)
	}
	wg.Wait()
}

func TestBuildCOWPrebuiltBulkParallelParity(t *testing.T) {
	for _, n := range []int{256, 512, 1024} {
		for _, emptyVal := range []bool{false, true} {
			name := fmt.Sprintf("n=%d/empty=%v", n, emptyVal)
			t.Run(name, func(t *testing.T) {
				entries := make([]COWMutation, n)
				for i := 0; i < n; i++ {
					k := []byte(fmt.Sprintf("k-%06d", i))
					var v []byte
					if !emptyVal {
						v = []byte(fmt.Sprintf("val-%06d-payload-0123456789abcdef", i))
					}
					entries[i] = COWMutation{
						Key:   k,
						Value: v,
						Flags: node.FlagInline,
					}
				}
				payloadCharge, sliceCharge, ok := MeasureCOWPrebuiltBulk(entries)
				if !ok {
					t.Fatalf("MeasureCOWPrebuiltBulk failed for %s", name)
				}
				seq := BuildCOWPrebuiltBulk(entries, payloadCharge)
				var calls atomic.Int64
				par := BuildCOWPrebuiltBulkParallel(entries, payloadCharge, func(tasks, work int, fn func(int)) {
					calls.Add(1)
					testParallelRunner(tasks, work, fn)
				})
				if par == nil {
					t.Fatal("BuildCOWPrebuiltBulkParallel returned nil")
				}
				if bytesToStringZeroCopy {
					if calls.Load() == 0 {
						t.Fatal("expected runParallel to be invoked when bytesToStringZeroCopy is true")
					}
				} else if calls.Load() != 0 {
					t.Fatalf("expected 0 runParallel calls when bytesToStringZeroCopy is false, got %d", calls.Load())
				}
				if par.minKey != seq.minKey || par.maxKey != seq.maxKey || par.sharedPrefix != seq.sharedPrefix {
					t.Fatalf("bounds mismatch: par=(%q,%q,%d) seq=(%q,%q,%d)",
						par.minKey, par.maxKey, par.sharedPrefix, seq.minKey, seq.maxKey, seq.sharedPrefix)
				}
				if par.logicalDelta != seq.logicalDelta {
					t.Fatalf("logicalDelta mismatch: par=%+v seq=%+v", par.logicalDelta, seq.logicalDelta)
				}
				if par.sliceCharge > sliceCharge {
					t.Fatalf("sliceCharge exceeded measured bound: got=%d max=%d", par.sliceCharge, sliceCharge)
				}
				if len(par.entries) != len(seq.entries) {
					t.Fatalf("entries len mismatch: par=%d seq=%d", len(par.entries), len(seq.entries))
				}
				for i := range seq.entries {
					if par.entries[i] != seq.entries[i] {
						t.Fatalf("entry[%d] mismatch: par=%+v seq=%+v", i, par.entries[i], seq.entries[i])
					}
				}
				if len(par.bloom.words) != len(seq.bloom.words) {
					t.Fatalf("bloom len mismatch: par=%d seq=%d", len(par.bloom.words), len(seq.bloom.words))
				}
				for i := range seq.bloom.words {
					if par.bloom.words[i] != seq.bloom.words[i] {
						t.Fatalf("bloom word[%d] mismatch: par=%#x seq=%#x", i, par.bloom.words[i], seq.bloom.words[i])
					}
				}
			})
		}
	}
}

func TestBuildCOWPrebuiltBulkParallelKeyArenaBoundary(t *testing.T) {
	// PRRT_kwDOWSOVKs7KYd4h: 256 distinct 16B keys with 1B inline values hits
	// key-arena rounding boundary validation.
	const n = 256
	entries := make([]COWMutation, n)
	for i := 0; i < n; i++ {
		entries[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("key-%012d", i)), // exact 16B
			Value: []byte{'x'},                         // exact 1B inline
			Flags: node.FlagInline,
		}
	}
	payloadCharge, sliceCharge, ok := MeasureCOWPrebuiltBulk(entries)
	if !ok {
		t.Fatal("MeasureCOWPrebuiltBulk failed")
	}
	seq := BuildCOWPrebuiltBulk(entries, payloadCharge)
	var calls atomic.Int64
	par := BuildCOWPrebuiltBulkParallel(entries, payloadCharge, func(tasks, work int, fn func(int)) {
		calls.Add(1)
		testParallelRunner(tasks, work, fn)
	})
	if par == nil {
		t.Fatal("BuildCOWPrebuiltBulkParallel returned nil")
	}
	if bytesToStringZeroCopy {
		// On the 256 x (16B key, 1B inline value) rounding boundary, the
		// key-arena validation rejects cleanly before calling make or runParallel.
		var directCalls atomic.Int64
		if pb := buildCOWPrebuiltBulkForPrepare(entries, payloadCharge, true, nil, func(tasks, work int, fn func(int)) {
			directCalls.Add(1)
			testParallelRunner(tasks, work, fn)
		}); pb != nil {
			if directCalls.Load() == 0 {
				t.Fatal("expected runParallel to be invoked when buildCOWPrebuiltBulkForPrepare succeeds")
			}
		} else if directCalls.Load() != 0 {
			t.Fatalf("expected 0 runParallel calls when arena validation rejects, got %d", directCalls.Load())
		}
	} else if calls.Load() != 0 {
		t.Fatalf("expected 0 runParallel calls under treedb_safe, got %d", calls.Load())
	}
	if par.sliceCharge > sliceCharge {
		t.Fatalf("sliceCharge exceeded bound: got=%d max=%d", par.sliceCharge, sliceCharge)
	}
	if len(par.entries) != len(seq.entries) {
		t.Fatalf("entries len mismatch: %d vs %d", len(par.entries), len(seq.entries))
	}
	for i := range seq.entries {
		if par.entries[i] != seq.entries[i] {
			t.Fatalf("entry[%d] mismatch", i)
		}
	}
}

func TestBuildCOWPrebuiltBulkForPrepare_BloomScratchAdmissionFallback(t *testing.T) {
	if !bytesToStringZeroCopy {
		return
	}
	const n = 256
	entries := make([]COWMutation, n)
	for i := 0; i < n; i++ {
		entries[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("bk-%013d", i)),
			Value: []byte("v"),
			Flags: node.FlagInline,
		}
	}
	payloadCharge, _, ok := MeasureCOWPrebuiltBulk(entries)
	if !ok {
		t.Fatal("MeasureCOWPrebuiltBulk failed")
	}
	limits := DefaultCOWLimits()
	limits.MaxGenerationBytes = 1024
	limits.MaxInFlightBytes = 1024 // smaller than 4 * Bloom bitset scratch
	limits.MaxTotalBytes = 1024
	limits.MaxRetiredBytes = 1024
	budget, err := NewCOWBudget(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer budget.Close()

	var called atomic.Int64
	pb := buildCOWPrebuiltBulkForPrepare(entries, payloadCharge, true, budget, func(tasks, work int, fn func(int)) {
		called.Add(1)
		testParallelRunner(tasks, work, fn)
	})
	if pb != nil {
		t.Fatal("expected nil fallback when worker-local Bloom scratch cannot be admitted")
	}
	if called.Load() != 0 {
		t.Fatalf("expected runner not to be called on scratch admission refusal, got %d", called.Load())
	}
	st := budget.Stats()
	if st.ReservedBytes != 0 || st.ExternalLeases != 0 {
		t.Fatalf("budget leaked on Bloom scratch admission refusal: %+v", st)
	}
}

func TestCOWWriterPrepare_RunParallelPanicRefundsBudget(t *testing.T) {
	if !bytesToStringZeroCopy {
		return
	}
	budget, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer budget.Close()

	w, err := NewCOWWriter(budget)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ret := w.Close()
		ret.Drain()
	}()

	// Seed >= cowBulkMinTreeEntries so the next sorted batch takes useBulk.
	seed := make([]COWMutation, cowBulkMinTreeEntries)
	for i := range seed {
		seed[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("a-%06d", i)),
			Value: []byte("seed-val-0123456789"),
			Flags: node.FlagInline,
		}
	}
	sp, err := w.Prepare(seed, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("seed Prepare: %v", err)
	}
	root := sp.Publish()
	defer func() {
		ret := root.Release()
		ret.Drain()
	}()

	batch := make([]COWMutation, cowBulkParallelMinEntries)
	for i := range batch {
		batch[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("z-%06d", i)),
			Value: []byte("bulk-val-0123456789"),
			Flags: node.FlagInline,
		}
	}

	before := budget.Stats()
	headroomBefore := budget.fastHeadroom.Load()

	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, _ = w.Prepare(batch, COWPrepareOptions{
			RunParallel: func(int, int, func(int)) {
				panic("injected bulk parallel panic")
			},
		})
	}()
	if recovered != "injected bulk parallel panic" {
		t.Fatalf("panic = %v, want injected bulk parallel panic", recovered)
	}

	after := budget.Stats()
	if after.ReservedBytes != before.ReservedBytes ||
		after.TotalBytes != before.TotalBytes ||
		after.HistoryBytes != before.HistoryBytes ||
		after.DeferredBytes != before.DeferredBytes ||
		after.ExternalLeases != before.ExternalLeases {
		t.Fatalf("COWBudget leaked after RunParallel panic:\nbefore=%+v\nafter =%+v", before, after)
	}
	budget.mu.Lock()
	wantHeadroom := budget.unallocatedHeadroomLocked()
	budget.mu.Unlock()
	if got := budget.fastHeadroom.Load(); got != wantHeadroom {
		t.Fatalf("fastHeadroom drifted after RunParallel panic: got=%d want=%d (before=%d)", got, wantHeadroom, headroomBefore)
	}

	// Verify writer remains usable after panic refund.
	okPrep, err := w.Prepare(batch, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("post-panic Prepare failed: %v", err)
	}
	ret := okPrep.Cancel()
	ret.Drain()
}

func TestCOWRootPrepareInto_ReleasesDeltaTailClaimOnFailAndCancel(t *testing.T) {
	limits := DefaultCOWLimits()
	budget, err := NewCOWBudget(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer budget.Close()

	w, err := NewCOWWriter(budget)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ret := w.Close()
		ret.Drain()
	}()

	// Seed >= cowBulkMinTreeEntries so L0 delta-tail append is eligible.
	seed := make([]COWMutation, cowBulkMinTreeEntries)
	for i := range seed {
		seed[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("a-%06d", i)),
			Value: []byte("seed-v"),
			Flags: node.FlagInline,
		}
	}
	sp, err := w.Prepare(seed, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("seed Prepare: %v", err)
	}
	baseRoot := sp.Publish()
	defer func() {
		ret := baseRoot.Release()
		ret.Drain()
	}()

	// Stage one strictly-greater key via baseRoot.PrepareAndPublish (transferDeltaTail=true)
	// to attach the L0 delta-tail backing onto rootWithTail.
	rootWithTail, err := baseRoot.PrepareAndPublish([]COWMutation{{Key: []byte("m-000001"), Value: []byte("v1"), Flags: node.FlagInline}}, COWPrepareOptions{}, false)
	if err != nil {
		t.Fatalf("tail alloc Prepare: %v", err)
	}
	defer func() {
		ret := rootWithTail.Release()
		ret.Drain()
	}()
	if len(rootWithTail.delta) == 0 || cap(rootWithTail.delta) <= len(rootWithTail.delta) {
		t.Fatalf("expected rootWithTail to have spare L0 deltaTail capacity: len=%d cap=%d", len(rootWithTail.delta), cap(rootWithTail.delta))
	}

	next := []COWMutation{{Key: []byte("z-000001"), Value: []byte("v2"), Flags: node.FlagInline}}

	// 1. Cancelled PrepareInto must return the delta-tail claim.
	var staged1 COWRootPrepared
	if err := rootWithTail.PrepareInto(&staged1, next, COWPrepareOptions{}, false); err != nil {
		t.Fatalf("PrepareInto #1: %v", err)
	}
	if !staged1.deltaTailClaimed {
		t.Fatal("expected PrepareInto #1 to claim L0 deltaTail")
	}
	staged1.Cancel()
	if rootWithTail.deltaTailClaimed.Load() {
		t.Fatal("expected Cancel() to release unpublished L0 deltaTail claim")
	}

	// 2. Failed PrepareInto (oversized value forcing ErrCOWCapacity) must also return the claim.
	huge := make([]byte, limits.MaxGenerationBytes+1)
	var stagedFail COWRootPrepared
	if err := rootWithTail.PrepareInto(&stagedFail, []COWMutation{{Key: []byte("z-000002"), Value: huge, Flags: node.FlagInline}}, COWPrepareOptions{}, false); err == nil {
		stagedFail.Cancel()
		t.Fatal("expected oversized PrepareInto to fail")
	}
	if rootWithTail.deltaTailClaimed.Load() {
		t.Fatal("expected failed PrepareInto to release unpublished L0 deltaTail claim")
	}

	// 3. Subsequent PrepareInto still claims the tail (zero new delta backing),
	// and Publish keeps the claim consumed.
	var staged2 COWRootPrepared
	if err := rootWithTail.PrepareInto(&staged2, next, COWPrepareOptions{}, false); err != nil {
		t.Fatalf("PrepareInto #2: %v", err)
	}
	if !staged2.deltaTailClaimed {
		t.Fatal("expected PrepareInto #2 to reclaim L0 deltaTail after fail+cancel")
	}
	pubRoot := staged2.Publish()
	defer func() {
		ret := pubRoot.Release()
		ret.Drain()
	}()
	if !rootWithTail.deltaTailClaimed.Load() {
		t.Fatal("expected Publish() to leave L0 deltaTail claim consumed")
	}
	if len(pubRoot.delta) == 0 || &pubRoot.delta[0] != &rootWithTail.delta[0] {
		t.Fatal("expected published child root to reuse parent's L0 deltaTail backing")
	}
}
