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

func cowBulkParTestAssertRunsEqual(t *testing.T, got, want *cowBulkRuns) {
	t.Helper()
	if (got == nil) != (want == nil) {
		t.Fatalf("bulk nil mismatch: got=%v want=%v", got != nil, want != nil)
	}
	if got == nil {
		return
	}
	if got.count != want.count || got.minKey != want.minKey || got.maxKey != want.maxKey {
		t.Fatalf("bulk header mismatch: got=(count=%d min=%q max=%q) want=(count=%d min=%q max=%q)",
			got.count, got.minKey, got.maxKey, want.count, want.minKey, want.maxKey)
	}
	if len(got.runs) != len(want.runs) {
		t.Fatalf("bulk run count mismatch: got=%d want=%d", len(got.runs), len(want.runs))
	}
	for r := range want.runs {
		gr, wr := got.runs[r], want.runs[r]
		if gr.minKey != wr.minKey || gr.maxKey != wr.maxKey || gr.sharedPrefix != wr.sharedPrefix || gr.tier != wr.tier || gr.rawInline != wr.rawInline {
			t.Fatalf("run[%d] meta mismatch: got=(min=%q max=%q sp=%d tier=%d raw=%v) want=(min=%q max=%q sp=%d tier=%d raw=%v)",
				r, gr.minKey, gr.maxKey, gr.sharedPrefix, gr.tier, gr.rawInline,
				wr.minKey, wr.maxKey, wr.sharedPrefix, wr.tier, wr.rawInline)
		}
		if len(gr.entries) != len(wr.entries) {
			t.Fatalf("run[%d] entries len mismatch: got=%d want=%d", r, len(gr.entries), len(wr.entries))
		}
		for i := range wr.entries {
			if gr.entries[i] != wr.entries[i] {
				t.Fatalf("run[%d].entries[%d] mismatch: got=%+v want=%+v", r, i, gr.entries[i], wr.entries[i])
			}
		}
		if len(gr.bloom.words) != len(wr.bloom.words) {
			t.Fatalf("run[%d] bloom len mismatch: got=%d want=%d", r, len(gr.bloom.words), len(wr.bloom.words))
		}
		for i := range wr.bloom.words {
			if gr.bloom.words[i] != wr.bloom.words[i] {
				t.Fatalf("run[%d] bloom word[%d] mismatch: got=%#x want=%#x", r, i, gr.bloom.words[i], wr.bloom.words[i])
			}
		}
	}
}

type cowBulkParTestSnapshot struct {
	deltaAdded      int
	logicalBytes    int64
	logicalOverflow bool
	charge          COWCharge
	bulk            *cowBulkRuns
}

func cowBulkParTestCapture(p *COWRootPrepared) cowBulkParTestSnapshot {
	return cowBulkParTestSnapshot{
		deltaAdded:      p.prep.deltaAdded,
		logicalBytes:    p.prep.logicalBytes,
		logicalOverflow: p.prep.logicalOverflow,
		charge:          p.prep.charge,
		bulk:            p.prep.bulk,
	}
}

func cowBulkParTestAssertParity(t *testing.T, seqSnap, parSnap cowBulkParTestSnapshot, seqRoot, parRoot *COWRoot, keys [][]byte) {
	t.Helper()
	if parSnap.deltaAdded != seqSnap.deltaAdded {
		t.Fatalf("deltaAdded mismatch: par=%d seq=%d", parSnap.deltaAdded, seqSnap.deltaAdded)
	}
	if parSnap.logicalBytes != seqSnap.logicalBytes || parSnap.logicalOverflow != seqSnap.logicalOverflow {
		t.Fatalf("logicalDelta mismatch: par=(%d,%v) seq=(%d,%v)",
			parSnap.logicalBytes, parSnap.logicalOverflow,
			seqSnap.logicalBytes, seqSnap.logicalOverflow)
	}
	if parSnap.charge != seqSnap.charge {
		t.Fatalf("charge mismatch: par=%+v seq=%+v", parSnap.charge, seqSnap.charge)
	}
	cowBulkParTestAssertRunsEqual(t, parSnap.bulk, seqSnap.bulk)
	if parRoot.Len() != seqRoot.Len() {
		t.Fatalf("root.Len mismatch: par=%d seq=%d", parRoot.Len(), seqRoot.Len())
	}
	for _, k := range keys {
		prec, pok := parRoot.Get(k)
		srec, sok := seqRoot.Get(k)
		if pok != sok || prec != srec {
			t.Fatalf("Get(%q) mismatch: par=(%+v,%v) seq=(%+v,%v)", k, prec, pok, srec, sok)
		}
	}
}

func cowBulkParTestMakeKey(i int) []byte {
	return []byte(fmt.Sprintf("k-%014d", i)) // exact 16B
}

func cowBulkParTestAppendRun(t *testing.T, root *COWRoot, entries []COWMutation, prebuilt *COWPrebuiltBulk) *COWRoot {
	t.Helper()
	next, err := root.PrepareAndPublish(entries, COWPrepareOptions{PrebuiltBulk: prebuilt}, false)
	if err != nil {
		t.Fatalf("append run failed: %v", err)
	}
	if next.bulk == nil {
		t.Fatalf("expected append run of len %d to use bulk path", len(entries))
	}
	ret := root.Release()
	ret.Drain()
	return next
}

func cowBulkParTestBuildPrebuilt(t *testing.T, entries []COWMutation, rawInline bool) *COWPrebuiltBulk {
	t.Helper()
	payload, _, ok := MeasureCOWPrebuiltBulk(entries)
	if !ok {
		t.Fatalf("MeasureCOWPrebuiltBulk failed for len=%d", len(entries))
	}
	if rawInline {
		return BuildCOWPrebuiltBulkOwnedValues(entries, payload, 0)
	}
	return BuildCOWPrebuiltBulk(entries, payload)
}

func TestCOWBulkBuildAppendParallel_ParityPrebuiltAndNonPrebuilt(t *testing.T) {
	runCases := func(t *testing.T, name string, baseRoot *COWRoot, batch []COWMutation, keys [][]byte, usePrebuilt, rawInline, expectRunner bool) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			var seqPB, parPB *COWPrebuiltBulk
			if usePrebuilt {
				seqPB = cowBulkParTestBuildPrebuilt(t, batch, rawInline)
				parPB = cowBulkParTestBuildPrebuilt(t, batch, rawInline)
			}

			var seqPrep COWRootPrepared
			if err := baseRoot.PrepareInto(&seqPrep, batch, COWPrepareOptions{PrebuiltBulk: seqPB}, false); err != nil {
				t.Fatalf("serial PrepareInto: %v", err)
			}
			seqSnap := cowBulkParTestCapture(&seqPrep)
			seqRoot := seqPrep.Publish()
			defer func() {
				ret := seqRoot.Release()
				ret.Drain()
			}()

			var calls atomic.Int64
			var parPrep COWRootPrepared
			if err := baseRoot.PrepareInto(&parPrep, batch, COWPrepareOptions{
				PrebuiltBulk: parPB,
				RunParallel: func(tasks, work int, fn func(int)) {
					calls.Add(1)
					testParallelRunner(tasks, work, fn)
				},
			}, false); err != nil {
				t.Fatalf("parallel PrepareInto: %v", err)
			}
			if expectRunner && calls.Load() == 0 {
				t.Fatal("expected RunParallel to be invoked for parallel lookupOlderPrev")
			}
			parSnap := cowBulkParTestCapture(&parPrep)
			parRoot := parPrep.Publish()
			defer func() {
				ret := parRoot.Release()
				ret.Drain()
			}()

			cowBulkParTestAssertParity(t, seqSnap, parSnap, seqRoot, parRoot, keys)
		})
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

	// Seed private tree with >= cowBulkMinTreeEntries sorted keys spanning
	// above the test batch so checkPrivate is active.
	seed := make([]COWMutation, cowBulkMinTreeEntries)
	var allKeys [][]byte
	for i := 0; i < cowBulkMinTreeEntries; i++ {
		k := cowBulkParTestMakeKey(i * 4)
		seed[i] = COWMutation{Key: k, Value: []byte(fmt.Sprintf("priv-%04d", i)), Flags: node.FlagInline}
		allKeys = append(allKeys, k)
	}
	sp, err := w.Prepare(seed, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("seed Prepare: %v", err)
	}
	baseRoot := sp.Publish()

	// Append 3 overlapping tier-0 runs (total < cowBulkTierFanout so compact == false).
	// Run 0 is rawInline (when zero-copy is enabled) to exercise prevRaw=true.
	run0 := make([]COWMutation, 64)
	for i := range run0 {
		k := cowBulkParTestMakeKey(i*4 + 1)
		run0[i] = COWMutation{Key: k, Value: []byte(fmt.Sprintf("r0-%04d-raw", i)), Flags: node.FlagInline}
		allKeys = append(allKeys, k)
	}
	baseRoot = cowBulkParTestAppendRun(t, baseRoot, run0, cowBulkParTestBuildPrebuilt(t, run0, true))

	// Run 1 overlaps some of run0 and some private keys.
	run1 := make([]COWMutation, 64)
	for i := range run1 {
		k := cowBulkParTestMakeKey(i*8 + 1)
		run1[i] = COWMutation{Key: k, Value: []byte(fmt.Sprintf("r1-%04d-longer-val", i)), Flags: node.FlagInline}
		allKeys = append(allKeys, k)
	}
	baseRoot = cowBulkParTestAppendRun(t, baseRoot, run1, cowBulkParTestBuildPrebuilt(t, run1, false))

	// Run 2 overlaps private + run0 + brand-new keys, including empty inline values.
	run2 := make([]COWMutation, 64)
	for i := range run2 {
		k := cowBulkParTestMakeKey(200 + i*2)
		var v []byte
		if i%3 != 0 {
			v = []byte(fmt.Sprintf("r2-%04d", i))
		}
		run2[i] = COWMutation{Key: k, Value: v, Flags: node.FlagInline}
		allKeys = append(allKeys, k)
	}
	baseRoot = cowBulkParTestAppendRun(t, baseRoot, run2, nil)
	defer func() {
		ret := baseRoot.Release()
		ret.Drain()
	}()

	// Batch of 320 sorted keys hitting private, run0 (rawInline), run1, run2, and brand-new keys.
	batch := make([]COWMutation, 320)
	for i := range batch {
		k := cowBulkParTestMakeKey(i)
		batch[i] = COWMutation{
			Key:   k,
			Value: []byte(fmt.Sprintf("batch-val-%06d-payload-0123456789", i)),
			Flags: node.FlagInline,
		}
		allKeys = append(allKeys, k)
	}
	// Include absent keys for negative lookup checks.
	allKeys = append(allKeys, cowBulkParTestMakeKey(999999), []byte("0000000000000000"))

	runCases(t, "prebuilt_explicit", baseRoot, batch, allKeys, true, false, true)
	runCases(t, "prebuilt_auto", baseRoot, batch, allKeys, false, false, true)
	runCases(t, "prebuilt_raw_inline", baseRoot, batch, allKeys, true, true, true)

	// Small 1B inline values with 16B keys force buildCOWPrebuiltBulkForPrepare to
	// return nil on the non-prebuilt path; also assert direct cowBulkBuildAppendParallel
	// parity with prebuilt=nil.
	tinyBatch := make([]COWMutation, 320)
	tinyKeys := make([][]byte, 0, len(allKeys)+len(tinyBatch))
	tinyKeys = append(tinyKeys, allKeys...)
	for i := range tinyBatch {
		k := cowBulkParTestMakeKey(i)
		tinyBatch[i] = COWMutation{Key: k, Value: []byte{byte('a' + i%26)}, Flags: node.FlagInline}
		tinyKeys = append(tinyKeys, k)
	}
	runCases(t, "non_prebuilt_tiny_prepare_into", baseRoot, tinyBatch, tinyKeys, false, false, true)

	t.Run("non_prebuilt_direct", func(t *testing.T) {
		plan, ok := cowBulkPlanAppend(baseRoot.bulk, len(batch))
		if !ok || plan.compact {
			t.Fatalf("expected non-compact bulk plan, got ok=%v compact=%v", ok, plan.compact)
		}
		payload, _, ok := MeasureCOWPrebuiltBulk(batch)
		if !ok {
			t.Fatal("MeasureCOWPrebuiltBulk failed")
		}
		seqBulk, seqAdded, seqDelta, seqCharge := cowBulkBuildAppend(
			baseRoot.tree, "", false, baseRoot.bulk, batch, plan, payload, false, nil,
		)
		defer seqBulk.release()

		var calls atomic.Int64
		parBulk, parAdded, parDelta, parCharge := cowBulkBuildAppendParallel(
			baseRoot.tree, "", false, baseRoot.bulk, batch, plan, payload, false, nil,
			func(tasks, work int, fn func(int)) {
				calls.Add(1)
				testParallelRunner(tasks, work, fn)
			},
		)
		defer parBulk.release()

		if calls.Load() == 0 {
			t.Fatal("expected runParallel to be invoked on direct non-prebuilt path")
		}
		if parAdded != seqAdded || parDelta != seqDelta || parCharge != seqCharge {
			t.Fatalf("direct parity mismatch: par=(%d,%+v,%d) seq=(%d,%+v,%d)",
				parAdded, parDelta, parCharge, seqAdded, seqDelta, seqCharge)
		}
		cowBulkParTestAssertRunsEqual(t, parBulk, seqBulk)
	})
}

func TestCOWBulkBuildAppendParallel_ParityCompact(t *testing.T) {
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

	// Seed private tree with keys spanning above the batch range so checkPrivate is true.
	seed := make([]COWMutation, cowBulkMinTreeEntries)
	var allKeys [][]byte
	for i := 0; i < cowBulkMinTreeEntries; i++ {
		k := cowBulkParTestMakeKey(i * 4)
		seed[i] = COWMutation{Key: k, Value: []byte(fmt.Sprintf("priv-%04d", i)), Flags: node.FlagInline}
		allKeys = append(allKeys, k)
	}
	sp, err := w.Prepare(seed, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("seed Prepare: %v", err)
	}
	baseRoot := sp.Publish()

	// Append 8 tier-0 runs -> compacts into oldRuns[0] (tier=1), which sits
	// OUTSIDE the next compaction tail (mergeStart=1, probeLimit=1).
	for r := 0; r < cowBulkTierFanout; r++ {
		run := make([]COWMutation, 64)
		for i := range run {
			k := cowBulkParTestMakeKey(i*6 + 1 + (r % 2))
			run[i] = COWMutation{Key: k, Value: []byte(fmt.Sprintf("t1-r%d-%04d", r, i)), Flags: node.FlagInline}
			allKeys = append(allKeys, k)
		}
		baseRoot = cowBulkParTestAppendRun(t, baseRoot, run, cowBulkParTestBuildPrebuilt(t, run, r == cowBulkTierFanout-1))
	}
	if len(baseRoot.bulk.runs) != 1 || baseRoot.bulk.runs[0].tier != 1 {
		t.Fatalf("expected single tier-1 run before building tail, got len=%d tier=%d",
			len(baseRoot.bulk.runs), baseRoot.bulk.runs[0].tier)
	}

	// Append 7 tier-0 tail runs so the next batch triggers plan.compact=true
	// with mergeStart=1 (oldRuns[0] probed via lookupOlderPrev / preProbedPrev,
	// oldRuns[1..7] merged in k-way merge and shadowing via shadowedTail).
	for r := 0; r < cowBulkTierFanout-1; r++ {
		run := make([]COWMutation, 64)
		for i := range run {
			k := cowBulkParTestMakeKey(i*5 + 2 + (r % 3))
			run[i] = COWMutation{Key: k, Value: []byte(fmt.Sprintf("tail-r%d-%04d-val", r, i)), Flags: node.FlagInline}
			allKeys = append(allKeys, k)
		}
		var pb *COWPrebuiltBulk
		if r == 2 {
			pb = cowBulkParTestBuildPrebuilt(t, run, true)
		}
		baseRoot = cowBulkParTestAppendRun(t, baseRoot, run, pb)
	}
	if len(baseRoot.bulk.runs) != cowBulkTierFanout {
		t.Fatalf("expected %d runs before compact trigger, got %d", cowBulkTierFanout, len(baseRoot.bulk.runs))
	}
	defer func() {
		ret := baseRoot.Release()
		ret.Drain()
	}()

	// Verify plan matches compact=true with mergeStart=1.
	batch := make([]COWMutation, 384)
	for i := range batch {
		k := cowBulkParTestMakeKey(i)
		batch[i] = COWMutation{
			Key:   k,
			Value: []byte(fmt.Sprintf("compact-val-%06d-0123456789abcdef", i)),
			Flags: node.FlagInline,
		}
		allKeys = append(allKeys, k)
	}
	allKeys = append(allKeys, cowBulkParTestMakeKey(999999))

	plan, ok := cowBulkPlanAppend(baseRoot.bulk, len(batch))
	if !ok || !plan.compact || plan.mergeStart != 1 {
		t.Fatalf("expected compact plan with mergeStart=1, got ok=%v compact=%v mergeStart=%d", ok, plan.compact, plan.mergeStart)
	}

	for _, tc := range []struct {
		name        string
		usePrebuilt bool
		rawInline   bool
	}{
		{name: "prebuilt_nil", usePrebuilt: false},
		{name: "prebuilt_non_disjoint", usePrebuilt: true, rawInline: false},
		{name: "prebuilt_raw_inline", usePrebuilt: true, rawInline: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var seqPB, parPB *COWPrebuiltBulk
			if tc.usePrebuilt {
				seqPB = cowBulkParTestBuildPrebuilt(t, batch, tc.rawInline)
				parPB = cowBulkParTestBuildPrebuilt(t, batch, tc.rawInline)
			}

			var seqPrep COWRootPrepared
			if err := baseRoot.PrepareInto(&seqPrep, batch, COWPrepareOptions{PrebuiltBulk: seqPB}, false); err != nil {
				t.Fatalf("serial compact PrepareInto: %v", err)
			}
			seqSnap := cowBulkParTestCapture(&seqPrep)
			seqRoot := seqPrep.Publish()
			defer func() {
				ret := seqRoot.Release()
				ret.Drain()
			}()

			var calls atomic.Int64
			var parPrep COWRootPrepared
			if err := baseRoot.PrepareInto(&parPrep, batch, COWPrepareOptions{
				PrebuiltBulk: parPB,
				RunParallel: func(tasks, work int, fn func(int)) {
					calls.Add(1)
					testParallelRunner(tasks, work, fn)
				},
			}, false); err != nil {
				t.Fatalf("parallel compact PrepareInto: %v", err)
			}
			if calls.Load() == 0 {
				t.Fatal("expected RunParallel to be invoked on compact path")
			}
			parSnap := cowBulkParTestCapture(&parPrep)
			parRoot := parPrep.Publish()
			defer func() {
				ret := parRoot.Release()
				ret.Drain()
			}()

			cowBulkParTestAssertParity(t, seqSnap, parSnap, seqRoot, parRoot, allKeys)
		})
	}

	t.Run("compact_panic_refunds_budget", func(t *testing.T) {
		before := budget.Stats()
		var recovered any
		func() {
			defer func() { recovered = recover() }()
			var staged COWRootPrepared
			_ = baseRoot.PrepareInto(&staged, batch, COWPrepareOptions{
				RunParallel: func(int, int, func(int)) {
					panic("injected compact parallel panic")
				},
			}, false)
		}()
		if recovered != "injected compact parallel panic" {
			t.Fatalf("panic = %v, want injected compact parallel panic", recovered)
		}
		after := budget.Stats()
		if after.ReservedBytes != before.ReservedBytes ||
			after.TotalBytes != before.TotalBytes ||
			after.HistoryBytes != before.HistoryBytes ||
			after.DeferredBytes != before.DeferredBytes ||
			after.ExternalLeases != before.ExternalLeases {
			t.Fatalf("COWBudget leaked after compact RunParallel panic:\nbefore=%+v\nafter =%+v", before, after)
		}
	})
}
