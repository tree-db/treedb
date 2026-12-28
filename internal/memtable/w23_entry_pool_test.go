package memtable

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"unsafe"

	btree "treedb.dev/internal/cowbtree"
	"treedb.dev/internal/node"
)

func TestW23_CowDeltaEntryBackingPool_ClassesSingleAllocAndClear(t *testing.T) {
	// Out-of-range requests must return nil (caller falls back to plain make).
	for _, n := range []int{-1, 0, cowDeltaEntryPoolMaxCap + 1, cowDeltaEntryPoolMaxCap * 2} {
		if cls := cowDeltaEntryPoolClass(n); cls != -1 {
			t.Fatalf("cowDeltaEntryPoolClass(%d) = %d, want -1", n, cls)
		}
		if b := acquireCowDeltaEntryBacking(n); b != nil {
			t.Fatalf("acquireCowDeltaEntryBacking(%d) = %p, want nil", n, b)
		}
	}

	// Verify all 14 power-of-2 classes [16 .. 131072].
	for cls := 0; cls < cowDeltaEntryPoolNumClasses; cls++ {
		wantCap := 1 << (cowDeltaEntryPoolMinShift + cls)
		minReq := 1
		if cls > 0 {
			minReq = (wantCap >> 1) + 1
		}
		for _, req := range []int{minReq, wantCap} {
			if got := cowDeltaEntryPoolClass(req); got != cls {
				t.Fatalf("cowDeltaEntryPoolClass(%d) = %d, want %d", req, got, cls)
			}
		}

		// Verify a fresh slab allocation (pool miss) is 1 single heap allocation.
		var sink *cowDeltaEntryBacking
		allocs := testing.AllocsPerRun(5, func() {
			sink = allocCowDeltaEntrySlab(cls)
		})
		if allocs > 1 {
			t.Fatalf("class %d (cap=%d): allocCowDeltaEntrySlab allocs=%.1f, want <= 1", cls, wantCap, allocs)
		}
		if len(sink.buf) != wantCap || cap(sink.buf) != wantCap || int(sink.classIdx) != cls || sink.owner == nil {
			t.Fatalf("class %d: unexpected slab metadata len=%d cap=%d cls=%d owner=%v", cls, len(sink.buf), cap(sink.buf), sink.classIdx, sink.owner)
		}
		if cowDeltaEntryBackingFromOwner(cls, sink.owner) != sink {
			t.Fatalf("class %d: owner round-trip mismatch", cls)
		}

		// Verify retain/release refcounting and clear(b.buf) before pool.Put.
		b := acquireCowDeltaEntryBacking(wantCap)
		if b == nil || b.refs.Load() != 1 {
			t.Fatalf("class %d: acquire refs=%v", cls, b)
		}
		b.buf[0] = cowDeltaEntry{key: "sentinel-key", value: cowValue("sentinel-val")}
		b.buf[wantCap-1] = cowDeltaEntry{key: "tail-key", value: cowValue("tail-val")}
		b.retain()
		if b.refs.Load() != 2 {
			t.Fatalf("class %d: refs=%d after retain, want 2", cls, b.refs.Load())
		}
		b.release()
		if b.refs.Load() != 1 {
			t.Fatalf("class %d: refs=%d after first release, want 1", cls, b.refs.Load())
		}
		if b.buf[0].key != "sentinel-key" || b.buf[wantCap-1].key != "tail-key" {
			t.Fatalf("class %d: release cleared buffer while refs > 0", cls)
		}
		b.release()
		if b.refs.Load() != 0 {
			t.Fatalf("class %d: refs=%d after final release, want 0", cls, b.refs.Load())
		}
		if b.buf[0] != (cowDeltaEntry{}) || b.buf[wantCap-1] != (cowDeltaEntry{}) {
			t.Fatalf("class %d: final release did not clear b.buf", cls)
		}
	}
}

func TestW23_CowDeltaEntryBacking_RefcountInvariantsAndChargeParity(t *testing.T) {
	priv := new(btree.Map[string, cowValue])

	// Verify cowDeltaL1Inline4 still fuses cleanly (size <= cowDeltaL1HeaderCharge(4)).
	if got, want := cowAllocation(uint64(unsafe.Sizeof(cowDeltaL1Inline4{}))), cowDeltaL1HeaderCharge(4); got > want {
		t.Fatalf("cowDeltaL1Inline4 charge %d > cowDeltaL1HeaderCharge(4) %d", got, want)
	}

	// Verify cowDeltaL1BuildMergeBatch cap==len, charge parity, and backing release.
	entries := w16MakeDeltaMutations(0, 63, 2)
	payload := w16AdmittedPayload(entries)
	plan := cowDeltaL1PlanMergeBatch(nil, nil, entries)
	l1, added, _, actual := cowDeltaL1BuildMergeBatch(priv, "", false, nil, nil, nil, entries, payload, true, plan)
	if added != 63 || actual > plan.nodeCharge {
		t.Fatalf("added=%d actual=%d planned=%d", added, actual, plan.nodeCharge)
	}
	if l1.refs.Load() != 1 {
		t.Fatalf("l1.refs=%d, want 1", l1.refs.Load())
	}
	sharedBacking := l1.chunks[0].backing
	if sharedBacking == nil {
		t.Fatalf("expected pooled backing on l1 chunks")
	}
	if got := sharedBacking.refs.Load(); int(got) != len(l1.chunks) {
		t.Fatalf("shared backing refs=%d, want %d (numChunks)", got, len(l1.chunks))
	}
	for ci, ch := range l1.chunks {
		if cap(ch.entries) != len(ch.entries) {
			t.Fatalf("chunk %d: cap=%d != len=%d", ci, cap(ch.entries), len(ch.entries))
		}
		if ch.backing != sharedBacking {
			t.Fatalf("chunk %d: expected coalesced backing", ci)
		}
	}

	// Partial merge touching only chunk 0 retains untouched chunks [1..3].
	patch := []COWMutation{
		{Key: []byte("k-000001"), Value: []byte("p1"), Flags: node.FlagInline},
		{Key: []byte("k-000003"), Value: []byte("p3"), Flags: node.FlagInline},
	}
	patchPayload := w16AdmittedPayload(patch)
	plan2 := cowDeltaL1PlanMergeBatch(l1, nil, patch)
	l1Next, _, _, actual2 := cowDeltaL1BuildMergeBatch(priv, "", false, nil, l1, nil, patch, patchPayload, false, plan2)
	if actual2 > plan2.nodeCharge {
		t.Fatalf("partial merge actual=%d > planned=%d", actual2, plan2.nodeCharge)
	}
	// sharedBacking should now have 4 (from l1) + 3 (untouched chunks in l1Next) = 7 refs.
	if got := sharedBacking.refs.Load(); got != 7 {
		t.Fatalf("shared backing refs after partial merge = %d, want 7", got)
	}
	l1.release()
	if got := sharedBacking.refs.Load(); got != 3 {
		t.Fatalf("shared backing refs after l1.release() = %d, want 3", got)
	}
	l1Next.release()
	if got := sharedBacking.refs.Load(); got != 0 {
		t.Fatalf("shared backing refs after l1Next.release() = %d, want 0", got)
	}

	// Verify cowBulkBuildAppend cap(merged)==plan.mergeMaxLen and surviving run retain/release.
	var bulk *cowBulkRuns
	var firstRunBacking *cowDeltaEntryBacking
	for batch := 0; batch < cowBulkTierFanout+1; batch++ {
		muts := w16MakeDeltaMutations(batch*100, cowBulkMinBatchEntries, 1)
		bPlan, ok := cowBulkPlanAppend(bulk, len(muts))
		if !ok {
			t.Fatalf("batch %d: cowBulkPlanAppend failed", batch)
		}
		bPayload := w16AdmittedPayload(muts)
		nextBulk, _, _, bActual := cowBulkBuildAppend(priv, "", false, bulk, muts, bPlan, bPayload, true, nil)
		if bActual > bPlan.nodeCharge {
			t.Fatalf("batch %d: bulk actual=%d > planned=%d", batch, bActual, bPlan.nodeCharge)
		}
		lastRun := &nextBulk.runs[len(nextBulk.runs)-1]
		if lastRun.entryBacking == nil {
			t.Fatalf("batch %d: expected pooled entryBacking", batch)
		}
		if cap(lastRun.entries) != bPlan.mergeMaxLen {
			t.Fatalf("batch %d: cap(entries)=%d != mergeMaxLen=%d", batch, cap(lastRun.entries), bPlan.mergeMaxLen)
		}
		if batch == 0 {
			firstRunBacking = lastRun.entryBacking
		}
		if bulk != nil {
			bulk.release()
		}
		bulk = nextBulk
	}
	// After tier-0 -> tier-1 compaction at batch == cowBulkTierFanout-1,
	// firstRunBacking was detached from bulk (and may have been immediately
	// recycled into sync.Pool and re-acquired by a later run). Once the final
	// compacted bulk is released, both backings must have refs == 0.
	finalBacking := bulk.runs[0].entryBacking
	if finalBacking == firstRunBacking {
		t.Fatalf("expected tier-1 compacted run to use a larger backing than tier-0 firstRunBacking")
	}
	bulk.release()
	if got := firstRunBacking.refs.Load(); got != 0 {
		t.Fatalf("compacted firstRunBacking refs after bulk.release = %d, want 0", got)
	}
	if got := finalBacking.refs.Load(); got != 0 {
		t.Fatalf("finalBacking refs = %d, want 0", got)
	}
}

func TestW23_EntryPool_AllLifecycleEdgesAndRace(t *testing.T) {
	limits := DefaultCOWLimits()
	limits.MaxTotalBytes = 512 << 20
	limits.MaxGenerationBytes = 256 << 20
	limits.MaxInFlightBytes = 128 << 20
	limits.MaxRetiredBytes = 256 << 20

	budget, writer := cowTestWriter(t, limits)

	// Seed the main B-tree with cowBulkMinTreeEntries keys so both bulk runs
	// and L1 batch merges activate.
	seed := make([]COWMutation, cowBulkMinTreeEntries)
	for i := range seed {
		seed[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("seed-%06d", i)),
			Value: []byte(fmt.Sprintf("sv-%06d", i)),
			Flags: node.FlagInline,
		}
	}
	cur := cowTestPublish(t, writer, seed)

	// Track pinned snapshots + expected spot-checks to prove zero use-after-recycle.
	type pinnedSnap struct {
		root    *COWRoot
		wantKey []byte
		wantVal string
	}
	var pinned []pinnedSnap
	pin := func(r *COWRoot, key []byte, val string) {
		if !r.RetainOwned() {
			t.Fatal("RetainOwned failed on live root")
		}
		pinned = append(pinned, pinnedSnap{root: r, wantKey: key, wantVal: val})
	}

	// 1. Bulk appends + geometric tier compaction via persistent writer,
	//    ephemeral PrepareAndPublish, and PrepareInto (both Publish & Cancel).
	for round := 0; round < cowBulkTierFanout+2; round++ {
		muts := make([]COWMutation, cowBulkMinBatchEntries)
		for i := range muts {
			k := fmt.Sprintf("bulk-%02d-%04d", round, i)
			v := fmt.Sprintf("bv-%02d-%04d", round, i)
			muts[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
		}
		if round%3 == 0 {
			// Persistent writer Publish + Cancel on an extra prepared batch.
			cancelMuts := []COWMutation{
				{Key: []byte(fmt.Sprintf("cancel-bulk-%02d-0000", round)), Value: []byte("cb"), Flags: node.FlagInline},
			}
			for i := 1; i < cowBulkMinBatchEntries; i++ {
				cancelMuts = append(cancelMuts, COWMutation{
					Key:   []byte(fmt.Sprintf("cancel-bulk-%02d-%04d", round, i)),
					Value: []byte("cb"),
					Flags: node.FlagInline,
				})
			}
			cp, err := writer.Prepare(cancelMuts, COWPrepareOptions{})
			if err != nil {
				t.Fatalf("round %d cancel Prepare: %v", round, err)
			}
			if cp.bulk == nil || cp.bulk == writer.bulk {
				t.Fatalf("round %d: expected newly allocated cp.bulk", round)
			}
			cancelledBulk := cp.bulk
			ret := cp.Cancel()
			ret.Drain()
			if cancelledBulk.refs.Load() != 0 {
				t.Fatalf("round %d: cancelled cp.bulk refs=%d, want 0", round, cancelledBulk.refs.Load())
			}

			next := cowTestPublish(t, writer, muts)
			cowTestRelease(cur)
			cur = next
		} else if round%3 == 1 {
			// Ephemeral COWRoot.PrepareAndPublish (transferDeltaTail == true).
			next, err := cur.PrepareAndPublish(muts, COWPrepareOptions{}, false)
			if err != nil {
				t.Fatalf("round %d PrepareAndPublish: %v", round, err)
			}
			// Sync persistent writer via ForkCOWWriter so both paths stay exercised.
			cowTestClose(writer)
			writer, err = ForkCOWWriter(next)
			if err != nil {
				t.Fatalf("round %d ForkCOWWriter: %v", round, err)
			}
			cowTestRelease(cur)
			cur = next
		} else {
			// Ephemeral COWRoot.PrepareInto -> Cancel, then PrepareInto -> Publish.
			var stagedCancel COWRootPrepared
			if err := cur.PrepareInto(&stagedCancel, muts, COWPrepareOptions{}, false); err != nil {
				t.Fatalf("round %d PrepareInto(cancel): %v", round, err)
			}
			stagedBulk := stagedCancel.prepared.bulk
			stagedCancel.Cancel()
			if stagedBulk != nil && stagedBulk != cur.bulk && stagedBulk.refs.Load() != 0 {
				t.Fatalf("round %d: cancelled PrepareInto bulk refs=%d, want 0", round, stagedBulk.refs.Load())
			}

			var stagedPub COWRootPrepared
			if err := cur.PrepareInto(&stagedPub, muts, COWPrepareOptions{}, false); err != nil {
				t.Fatalf("round %d PrepareInto(pub): %v", round, err)
			}
			next := stagedPub.Publish()
			cowTestClose(writer)
			var err error
			writer, err = ForkCOWWriter(next)
			if err != nil {
				t.Fatalf("round %d ForkCOWWriter(staged): %v", round, err)
			}
			cowTestRelease(cur)
			cur = next
		}
		if cur.bulk == nil {
			t.Fatalf("round %d: expected non-nil cur.bulk", round)
		}
		pin(cur, muts[0].Key, string(muts[0].Value))
	}

	// 2. Layer L1 merges (single-key and batch) on top of bulk runs via all paths.
	for round := 0; round < 6; round++ {
		// Batch of 40 keys -> L0 then L1 batch merge.
		muts := make([]COWMutation, 40)
		for i := range muts {
			k := fmt.Sprintf("l1-%02d-%04d", round, i)
			v := fmt.Sprintf("lv-%02d-%04d", round, i)
			muts[i] = COWMutation{Key: []byte(k), Value: []byte(v), Flags: node.FlagInline}
		}
		if round%2 == 0 {
			next, err := cur.PrepareAndPublish(muts, COWPrepareOptions{}, false)
			if err != nil {
				t.Fatalf("L1 round %d PrepareAndPublish: %v", round, err)
			}
			cowTestRelease(cur)
			cur = next
		} else {
			var staged COWRootPrepared
			if err := cur.PrepareInto(&staged, muts, COWPrepareOptions{}, false); err != nil {
				t.Fatalf("L1 round %d PrepareInto: %v", round, err)
			}
			next := staged.Publish()
			cowTestRelease(cur)
			cur = next
		}
		pin(cur, muts[0].Key, string(muts[0].Value))
	}
	if cur.l1 == nil || cur.bulk == nil {
		t.Fatalf("expected both l1 and bulk active on cur: l1=%v bulk=%v", cur.l1 != nil, cur.bulk != nil)
	}

	// 3. Test ForkCOWWriter + reconcileNodes error path on newly created p.l1
	//    and p.bulk (via prepare-level overrun check & Cancel).
	forked, err := ForkCOWWriter(cur)
	if err != nil {
		t.Fatalf("ForkCOWWriter: %v", err)
	}
	if forked.l1 != cur.l1 || forked.bulk != cur.bulk {
		t.Fatalf("forked writer did not inherit l1/bulk")
	}
	// Trigger a new L1 merge on forked (first fill L0 with 32 keys so the next
	// 40-key batch overflows L0 into batchUseL1), force reconcileNodes failure,
	// then Cancel.
	l0Fill := make([]COWMutation, 32)
	for i := range l0Fill {
		l0Fill[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("l0-fill-%04d", i)),
			Value: []byte("fv"),
			Flags: node.FlagInline,
		}
	}
	rFill := cowTestPublish(t, forked, l0Fill)
	cowTestRelease(rFill)

	l1Muts := make([]COWMutation, 40)
	for i := range l1Muts {
		l1Muts[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("l1-err-%04d", i)),
			Value: []byte("errv"),
			Flags: node.FlagInline,
		}
	}
	prepErr, err := forked.Prepare(l1Muts, COWPrepareOptions{})
	if err != nil {
		t.Fatalf("forked Prepare: %v", err)
	}
	newL1 := prepErr.l1
	if newL1 == nil || newL1 == forked.l1 {
		t.Fatalf("expected prepErr to allocate a new cowDeltaL1")
	}
	forked.mu.Lock()
	rErr := prepErr.reconcileNodes(prepErr.Charge().Nodes + 1)
	forked.mu.Unlock()
	if rErr == nil {
		t.Fatalf("expected reconcileNodes overrun error")
	}
	ret := prepErr.Cancel()
	ret.Drain()
	if newL1.refs.Load() != 0 {
		t.Fatalf("cancelled newL1 refs=%d, want 0", newL1.refs.Load())
	}

	// Flush-to-tree via physical Remove on forked writer must release forked.l1 and forked.bulk.
	flushed := cowTestPublish(t, forked, []COWMutation{{Key: []byte("seed-000000"), Remove: true}})
	if flushed.l1 != nil || flushed.bulk != nil || forked.l1 != nil || forked.bulk != nil {
		t.Fatalf("expected flush-to-tree to clear l1 and bulk")
	}
	cowTestRelease(flushed)
	cowTestClose(forked)

	// 4. Concurrent multi-reader stress while publishing/releasing newer snapshots.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 50; iter++ {
				snap := pinned[(id+iter)%len(pinned)]
				rec, ok := snap.root.Get(snap.wantKey)
				if !ok || rec.Value != snap.wantVal {
					t.Errorf("reader %d: key %q got (%q, %v), want %q", id, snap.wantKey, rec.Value, ok, snap.wantVal)
					return
				}
				if _, ok := snap.root.SeekGE(snap.wantKey, nil); !ok {
					t.Errorf("reader %d: SeekGE(%q) failed", id, snap.wantKey)
					return
				}
				if iter%10 == 0 {
					count := 0
					snap.root.ScanOwned(func(r COWRecord) bool {
						count++
						return count < 64
					})
					if count == 0 {
						t.Errorf("reader %d: ScanOwned returned 0 records", id)
						return
					}
				}
			}
		}(g)
	}

	// Concurrently churn ephemeral PrepareAndPublish + immediate Release on cur.
	wg.Add(1)
	go func() {
		defer wg.Done()
		base := cur
		if !base.RetainOwned() {
			t.Errorf("RetainOwned(cur) failed")
			return
		}
		defer cowTestRelease(base)
		for iter := 0; iter < 40; iter++ {
			muts := make([]COWMutation, 32)
			for i := range muts {
				muts[i] = COWMutation{
					Key:   []byte(fmt.Sprintf("churn-%02d-%04d", iter%5, i)),
					Value: bytes.Repeat([]byte{byte('a' + iter%26)}, 16),
					Flags: node.FlagInline,
				}
			}
			next, err := base.PrepareAndPublish(muts, COWPrepareOptions{}, false)
			if err != nil {
				t.Errorf("churn iter %d PrepareAndPublish: %v", iter, err)
				return
			}
			cowTestRelease(next)
		}
	}()
	wg.Wait()

	// Verify all pinned snapshots still hold exact uncorrupted values, then release everything.
	for i, snap := range pinned {
		rec, ok := snap.root.Get(snap.wantKey)
		if !ok || rec.Value != snap.wantVal {
			t.Fatalf("pinned[%d] corrupted: key=%q got=(%q,%v) want=%q", i, snap.wantKey, rec.Value, ok, snap.wantVal)
		}
		cowTestRelease(snap.root)
	}
	curBulk := cur.bulk
	curL1 := cur.l1
	cowTestRelease(cur)
	cowTestClose(writer)
	if curBulk != nil && curBulk.refs.Load() != 0 {
		t.Fatalf("leaked curBulk refs=%d, want 0", curBulk.refs.Load())
	}
	if curL1 != nil && curL1.refs.Load() != 0 {
		t.Fatalf("leaked curL1 refs=%d, want 0", curL1.refs.Load())
	}
	budget.Close()
	if stats := budget.Stats(); stats.TotalBytes != 0 {
		t.Fatalf("budget leaked bytes: %+v", stats)
	}
}

func BenchmarkW23_CowBulkBuildAppend_Pooled(b *testing.B) {
	priv := new(btree.Map[string, cowValue])
	muts := w16MakeDeltaMutations(0, 256, 1)
	payload := w16AdmittedPayload(muts)
	plan, ok := cowBulkPlanAppend(nil, len(muts))
	if !ok {
		b.Fatal("cowBulkPlanAppend failed")
	}
	// Warm the pool once.
	warm, _, _, _ := cowBulkBuildAppend(priv, "", false, nil, muts, plan, payload, true, nil)
	warm.release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, _, _, _ := cowBulkBuildAppend(priv, "", false, nil, muts, plan, payload, true, nil)
		got.release()
	}
}

func BenchmarkW23_CowDeltaL1BuildMergeBatch_Pooled(b *testing.B) {
	priv := new(btree.Map[string, cowValue])
	muts := w16MakeDeltaMutations(0, 63, 2)
	payload := w16AdmittedPayload(muts)
	plan := cowDeltaL1PlanMergeBatch(nil, nil, muts)
	// Warm the pool once.
	warm, _, _, _ := cowDeltaL1BuildMergeBatch(priv, "", false, nil, nil, nil, muts, payload, true, plan)
	warm.release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, _, _, _ := cowDeltaL1BuildMergeBatch(priv, "", false, nil, nil, nil, muts, payload, true, plan)
		got.release()
	}
}

func BenchmarkW23_COWRoot_PrepareAndPublish_BulkAndL1(b *testing.B) {
	limits := DefaultCOWLimits()
	limits.MaxTotalBytes = 1 << 30
	limits.MaxGenerationBytes = 512 << 20
	limits.MaxInFlightBytes = 256 << 20
	limits.MaxRetiredBytes = 512 << 20

	seed := make([]COWMutation, cowBulkMinTreeEntries)
	for i := range seed {
		seed[i] = COWMutation{
			Key:   []byte(fmt.Sprintf("seed-%06d", i)),
			Value: []byte("seedval"),
			Flags: node.FlagInline,
		}
	}
	newBase := func() (*COWBudget, *COWRoot) {
		budget, writer := cowTestWriter(b, limits)
		base := cowTestPublish(b, writer, seed)
		cowTestClose(writer)
		return budget, base
	}

	budget, base := newBase()
	bulkMuts := w16MakeDeltaMutations(10000, 128, 1)
	l1Muts := w16MakeDeltaMutations(50000, 48, 2)

	// Warm pools.
	if r, err := base.PrepareAndPublish(bulkMuts, COWPrepareOptions{}, false); err != nil {
		b.Fatal(err)
	} else {
		cowTestRelease(r)
	}
	if r, err := base.PrepareAndPublish(l1Muts, COWPrepareOptions{}, false); err != nil {
		b.Fatal(err)
	} else {
		cowTestRelease(r)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i%1024 == 0 {
			b.StopTimer()
			cowTestRelease(base)
			budget.Close()
			budget, base = newBase()
			b.StartTimer()
		}
		r1, err := base.PrepareAndPublish(bulkMuts, COWPrepareOptions{}, false)
		if err != nil {
			b.Fatal(err)
		}
		r2, err := r1.PrepareAndPublish(l1Muts, COWPrepareOptions{}, false)
		if err != nil {
			b.Fatal(err)
		}
		cowTestRelease(r1)
		cowTestRelease(r2)
	}
	b.StopTimer()
	cowTestRelease(base)
	budget.Close()
}
