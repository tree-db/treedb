package collections

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"unsafe"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

type w7_1381_countingAllocator struct {
	backenddb.NativeSemanticAllocator
	resizeAlloc     nativeResizableExternalAllocator
	admitCalls      atomic.Int64
	externCalls     atomic.Int64
	valExternCalls  atomic.Int64
	lastExternBytes atomic.Uint64
	maxExternBytes  uint64
	failAdmitAt     int64
}

func (a *w7_1381_countingAllocator) AdmitNativeBytes(n uint64) (*memtable.COWExternalLease, error) {
	call := a.admitCalls.Add(1)
	if a.failAdmitAt > 0 && call == a.failAdmitAt {
		return nil, memtable.ErrCOWCapacity
	}
	return a.NativeSemanticAllocator.AdmitNativeBytes(n)
}

func (a *w7_1381_countingAllocator) AcquireExternal(n uint64) (*memtable.COWExternalLease, error) {
	a.externCalls.Add(1)
	a.lastExternBytes.Store(n)
	if a.maxExternBytes > 0 && n > a.maxExternBytes {
		return nil, memtable.ErrCOWCapacity
	}
	return a.resizeAlloc.AcquireExternal(n)
}

func (a *w7_1381_countingAllocator) AcquireExternalValue(n uint64) (memtable.COWExternalLease, error) {
	a.valExternCalls.Add(1)
	if va, ok := a.NativeSemanticAllocator.(nativeExternalValueAllocator); ok {
		return va.AcquireExternalValue(n)
	}
	return memtable.COWExternalLease{}, memtable.ErrCOWClosed
}

func w7_1381_openFixture(tb testing.TB, metas []CollectionMeta) (*treedb.DB, *CollectionManager, []*Collection, nativeHNSWAdmissionBudget) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, tb.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	var budget nativeHNSWAdmissionBudget
	tb.Cleanup(func() {
		if budget == nil {
			return
		}
		if stats := budget.Stats(); stats.TotalBytes != 0 || stats.ReservedBytes != 0 || stats.DeferredBytes != 0 || stats.ExternalLeases != 0 {
			tb.Errorf("w7_1381 COW budget leaked after Close: %+v", stats)
		}
	})
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		if err := owner.Close(); err != nil {
			tb.Error(err)
		}
	})
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		tb.Fatal(err)
	}
	manager := NewCollectionManager(backend)
	tb.Cleanup(func() {
		if err := manager.Close(); err != nil {
			tb.Error(err)
		}
	})
	cols := make([]*Collection, len(metas))
	for i := range metas {
		meta := metas[i]
		if _, err := manager.CreateCollection(&meta); err != nil {
			tb.Fatal(err)
		}
		col, err := manager.OpenCollection(meta.Name)
		if err != nil {
			tb.Fatal(err)
		}
		cols[i] = col
	}
	if len(cols) != 0 {
		probe, err := cols[0].nativeJSON.Capture(cols[0].name)
		if err != nil {
			tb.Fatal(err)
		}
		budget = probe.capture.NativeAllocator().(nativeHNSWAdmissionBudget)
		if err := probe.Close(); err != nil {
			tb.Fatal(err)
		}
	}
	return owner, manager, cols, budget
}

func w7_1381_marshalDoc(tb testing.TB, field string, val int32) []byte {
	tb.Helper()
	doc, err := bson.Marshal(bson.D{{Key: field, Value: val}})
	if err != nil {
		tb.Fatal(err)
	}
	return doc
}

func w7_1381_shallowEngine(base *nativeEngineVersion, alloc backenddb.NativeSemanticAllocator) *nativeEngineVersion {
	return &nativeEngineVersion{
		names:           base.names,
		collections:     base.collections,
		pending:         base.pending,
		catalog:         base.catalog,
		inventory:       base.inventory,
		nextIncarnation: base.nextIncarnation,
		allocator:       alloc,
		maintenance:     base.maintenance,
		noPendingTyped:  base.noPendingTyped,
	}
}

func w7_1381_assertIsolatedBudgetZero(t *testing.T, label string, b *memtable.COWBudget, closed bool) {
	t.Helper()
	stats := b.Stats()
	wantTotal := stats.ControlBytes
	if closed {
		wantTotal = 0
	}
	if stats.TotalBytes != wantTotal || stats.HistoryBytes != 0 || stats.ReservedBytes != 0 ||
		stats.DeferredBytes != 0 || stats.RetiredBytes != 0 ||
		stats.ExternalBytes != 0 || stats.ExternalLeases != 0 ||
		stats.Generations != 0 || stats.Sources != 0 {
		t.Fatalf("%s isolated COW budget non-zero after release (closed=%t): %+v", label, closed, stats)
	}
}

func TestW7_1381_PrepareNativeMultiPrimaryUpdates_DualAndMultiBatches(t *testing.T) {
	if unsafe.Sizeof(nativeDualPrimaryBatchLease{}) >= unsafe.Sizeof(nativeMultiPrimaryBatchLease{}) {
		t.Fatalf("expected nativeDualPrimaryBatchLease (%d) < nativeMultiPrimaryBatchLease (%d)",
			unsafe.Sizeof(nativeDualPrimaryBatchLease{}), unsafe.Sizeof(nativeMultiPrimaryBatchLease{}))
	}
	if unsafe.Sizeof(nativeDualPrimaryVersionHolder{}) >= unsafe.Sizeof(nativeMultiPrimaryVersionHolder{}) {
		t.Fatalf("expected nativeDualPrimaryVersionHolder (%d) < nativeMultiPrimaryVersionHolder (%d)",
			unsafe.Sizeof(nativeDualPrimaryVersionHolder{}), unsafe.Sizeof(nativeMultiPrimaryVersionHolder{}))
	}

	for _, count := range []int{2, 3, 4} {
		t.Run(fmt.Sprintf("Count_%d", count), func(t *testing.T) {
			metas := make([]CollectionMeta, count)
			for i := 0; i < count; i++ {
				metas[i] = CollectionMeta{
					Name:    fmt.Sprintf("w7_c%d", i),
					Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
				}
			}
			owner, _, cols, _ := w7_1381_openFixture(t, metas)
			initDoc := w7_1381_marshalDoc(t, "bal", 100)
			for i := 0; i < count; i++ {
				if _, err := cols[i].Insert([]byte("k0"), initDoc); err != nil {
					t.Fatal(err)
				}
			}
			if err := owner.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			probe, err := cols[0].nativeJSON.Capture(metas[0].Name)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = probe.Close() }()
			coldBase := probe.capture.State().(*nativeEngineVersion)

			// Run against an isolated COWBudget so we can verify exact zero
			// InFlight (ReservedBytes+DeferredBytes) and TotalBytes after release.
			isoBudget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				isoBudget.Close()
				w7_1381_assertIsolatedBudgetZero(t, fmt.Sprintf("count=%d close", count), isoBudget, true)
			}()

			seedDoc := w7_1381_marshalDoc(t, "bal", 101)
			seedChanges := make([]nativeJSONPrimaryChange, count)
			for i := 0; i < count; i++ {
				c, _ := coldBase.names.Get(metas[i].Name)
				seedChanges[i] = nativeJSONPrimaryChange{
					collection: c,
					entries:    []memtable.COWMutation{{Key: []byte("k0"), Value: seedDoc, Flags: node.FlagInline}},
				}
			}
			warmBase, err := prepareNativeMultiPrimaryUpdates(w7_1381_shallowEngine(coldBase, isoBudget), seedChanges, false)
			if err != nil {
				t.Fatalf("seed warmBase failed: %v", err)
			}

			updDoc := w7_1381_marshalDoc(t, "bal", 202)
			changes := make([]nativeJSONPrimaryChange, count)
			for i := 0; i < count; i++ {
				c, _ := warmBase.names.Get(metas[i].Name)
				changes[i] = nativeJSONPrimaryChange{
					collection: c,
					entries:    []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}},
				}
			}

			counting := &w7_1381_countingAllocator{
				NativeSemanticAllocator: isoBudget,
				resizeAlloc:             isoBudget,
			}
			next, err := prepareNativeMultiPrimaryUpdates(w7_1381_shallowEngine(warmBase, counting), changes, false)
			if err != nil {
				_ = finishPrivateNative(warmBase.Release())
				t.Fatalf("warm prepareNativeMultiPrimaryUpdates failed: %v", err)
			}
			assertNativeEngineRefundIndependent(t, next)
			if counting.externCalls.Load() != 1 || counting.admitCalls.Load() != 0 {
				t.Fatalf("expected 1 batched AcquireExternal and 0 AdmitNativeBytes, got extern=%d admit=%d",
					counting.externCalls.Load(), counting.admitCalls.Load())
			}

			if count == 2 {
				slice, ok := next.refund.lease.(*nativeDualPrimaryLeaseSlice)
				if !ok || slice == nil || slice.parent == nil {
					t.Fatalf("count==2 expected *nativeDualPrimaryLeaseSlice, got %T", next.refund.lease)
				}
				batch := slice.parent
				batch.mu.Lock()
				if batch.preparing || batch.structRemaining != 0 || batch.mapRemaining != 0 || batch.liveBytes != batch.admittedBytes {
					batch.mu.Unlock()
					t.Fatalf("dual batch not trimmed cleanly: preparing=%t structRem=%d mapRem=%d live=%d admitted=%d",
						batch.preparing, batch.structRemaining, batch.mapRemaining, batch.liveBytes, batch.admittedBytes)
				}
				// 2 domain maps + 2 engine maps (names, collections; pending is shared) = 4 map slices.
				if batch.mapSliceCount != 4 {
					batch.mu.Unlock()
					t.Fatalf("dual batch mapSliceCount = %d, want 4", batch.mapSliceCount)
				}
				batch.mu.Unlock()
			} else {
				slice, ok := next.refund.lease.(*nativeMultiPrimaryLeaseSlice)
				if !ok || slice == nil || slice.parent == nil {
					t.Fatalf("count==%d expected *nativeMultiPrimaryLeaseSlice, got %T", count, next.refund.lease)
				}
				batch := slice.parent
				batch.mu.Lock()
				if batch.preparing || batch.structRemaining != 0 || batch.mapRemaining != 0 || batch.liveBytes != batch.admittedBytes {
					batch.mu.Unlock()
					t.Fatalf("multi batch not trimmed cleanly: preparing=%t structRem=%d mapRem=%d live=%d admitted=%d",
						batch.preparing, batch.structRemaining, batch.mapRemaining, batch.liveBytes, batch.admittedBytes)
				}
				// count domain maps + 2 engine maps (names, collections; pending is shared).
				if want := count + 2; batch.mapSliceCount != want {
					batch.mu.Unlock()
					t.Fatalf("multi batch mapSliceCount = %d, want %d", batch.mapSliceCount, want)
				}
				batch.mu.Unlock()
			}

			for i := 0; i < count; i++ {
				gotCol, ok := next.names.Get(metas[i].Name)
				if !ok {
					t.Fatalf("missing %s", metas[i].Name)
				}
				dom, ok := gotCol.domains.Get("primary")
				if !ok || dom == nil {
					t.Fatalf("missing primary domain on %s", metas[i].Name)
				}
				row, ok := dom.pending.Get([]byte("k0"))
				if !ok || string(row.Value) != string(updDoc) {
					t.Fatalf("updated doc mismatch on %s", metas[i].Name)
				}
			}

			// Verify partial retirement refund on count == 3 (multi batch lease) while 2 cols remain live.
			if count == 3 {
				c0, _ := next.names.Get(metas[0].Name)
				doc3 := w7_1381_marshalDoc(t, "bal", 303)
				next2, err := prepareNativeCollectionChanges(next, []nativeJSONPrimaryChange{
					{collection: c0, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: doc3, Flags: node.FlagInline}}},
				}, nil, false)
				if err != nil {
					_ = finishPrivateNative(next.Release())
					_ = finishPrivateNative(warmBase.Release())
					t.Fatalf("prepare next2 for partial retire failed: %v", err)
				}
				batch := next.refund.lease.(*nativeMultiPrimaryLeaseSlice).parent
				beforeDrop := isoBudget.Stats().ExternalBytes
				if err := finishPrivateNative(next.Release()); err != nil {
					_ = finishPrivateNative(next2.Release())
					_ = finishPrivateNative(warmBase.Release())
					t.Fatal(err)
				}
				afterDrop := isoBudget.Stats().ExternalBytes
				if afterDrop >= beforeDrop {
					t.Fatalf("expected immediate ExternalBytes refund on partial retire of count==3 multi batch: before=%d after=%d", beforeDrop, afterDrop)
				}
				batch.mu.Lock()
				// 2 collections (idx 1 and 2) still alive: each keeps colSlice + domainSlice + mapSlice = 6 refs.
				if batch.refs != 6 {
					batch.mu.Unlock()
					t.Fatalf("multi batch refs after partial retire = %d, want 6", batch.refs)
				}
				batch.mu.Unlock()
				if err := finishPrivateNative(next2.Release()); err != nil {
					_ = finishPrivateNative(warmBase.Release())
					t.Fatal(err)
				}
				batch.mu.Lock()
				if batch.refs != 0 || batch.lease != nil {
					batch.mu.Unlock()
					t.Fatalf("multi batch not closed after full release: refs=%d lease=%v", batch.refs, batch.lease)
				}
				batch.mu.Unlock()
			} else {
				if err := finishPrivateNative(next.Release()); err != nil {
					_ = finishPrivateNative(warmBase.Release())
					t.Fatal(err)
				}
			}

			if err := finishPrivateNative(warmBase.Release()); err != nil {
				t.Fatal(err)
			}
			w7_1381_assertIsolatedBudgetZero(t, fmt.Sprintf("count=%d post-release", count), isoBudget, false)
		})
	}
}

func TestW7_1381_PrepareNativeMultiPrimaryUpdates_TightBudgetAndPartialWarmUnwind(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "acct", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "xfer", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	}
	owner, _, cols, _ := w7_1381_openFixture(t, metas)
	initDoc := w7_1381_marshalDoc(t, "bal", 10)
	for _, c := range cols {
		if _, err := c.Insert([]byte("k0"), initDoc); err != nil {
			t.Fatal(err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture("acct")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	coldBase := probe.capture.State().(*nativeEngineVersion)

	// Isolated budget with tight MaxGenerationBytes so warm root #2 fails after warm root #1 succeeds.
	limits := memtable.DefaultCOWLimits()
	limits.MaxGenerationBytes = 64 << 10
	limits.MaxInFlightBytes = 128 << 10
	limits.MaxTotalBytes = 512 << 10
	limits.MaxRetiredBytes = 512 << 10
	isoBudget, err := memtable.NewCOWBudget(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		isoBudget.Close()
		w7_1381_assertIsolatedBudgetZero(t, "tight close", isoBudget, true)
	}()

	cA0, _ := coldBase.names.Get("acct")
	cB0, _ := coldBase.names.Get("xfer")
	seedDoc := w7_1381_marshalDoc(t, "bal", 11)
	warmBase, err := prepareNativeMultiPrimaryUpdates(w7_1381_shallowEngine(coldBase, isoBudget), []nativeJSONPrimaryChange{
		{collection: cA0, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: seedDoc, Flags: node.FlagInline}}},
		{collection: cB0, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: seedDoc, Flags: node.FlagInline}}},
	}, false)
	if err != nil {
		t.Fatalf("prepare warmBase failed: %v", err)
	}
	defer func() {
		if err := finishPrivateNative(warmBase.Release()); err != nil {
			t.Error(err)
		}
	}()

	wA, _ := warmBase.names.Get("acct")
	wB, _ := warmBase.names.Get("xfer")
	updDoc := w7_1381_marshalDoc(t, "bal", 22)

	// 1. Tight COW budget triggers ErrCOWCapacity on batched AcquireExternal ->
	//    unbatched fallback succeeds with exact zero leak.
	tightFallback := &w7_1381_countingAllocator{
		NativeSemanticAllocator: isoBudget,
		resizeAlloc:             isoBudget,
		maxExternBytes:          2048,
	}
	before := isoBudget.Stats()
	nextFB, err := prepareNativeMultiPrimaryUpdates(w7_1381_shallowEngine(warmBase, tightFallback), []nativeJSONPrimaryChange{
		{collection: wA, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
		{collection: wB, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
	}, false)
	if err != nil {
		t.Fatalf("tight fallback failed: %v", err)
	}
	if tightFallback.externCalls.Load() != 1 || tightFallback.admitCalls.Load() == 0 {
		t.Fatalf("expected 1 failed extern + fallback admits, got extern=%d admit=%d",
			tightFallback.externCalls.Load(), tightFallback.admitCalls.Load())
	}
	if err := finishPrivateNative(nextFB.Release()); err != nil {
		t.Fatal(err)
	}
	afterFB := isoBudget.Stats()
	if afterFB.ReservedBytes != before.ReservedBytes || afterFB.DeferredBytes != before.DeferredBytes ||
		afterFB.ExternalBytes != before.ExternalBytes || afterFB.ExternalLeases != before.ExternalLeases {
		t.Fatalf("tight fallback leaked in-flight/external bytes: before=%+v after=%+v", before, afterFB)
	}

	// 2. Partial warm root prepare failure: warm root #1 succeeds into warmStagingBuf[0],
	//    warm root #2 exceeds MaxGenerationBytes -> warmStagingBuf[0] must Cancel cleanly
	//    and staging lease must close with zero leaked COW bytes.
	oversized := make([]byte, 80<<10)
	beforePartial := isoBudget.Stats()
	for attempt := 0; attempt < 5; attempt++ {
		bad, err := prepareNativeMultiPrimaryUpdates(warmBase, []nativeJSONPrimaryChange{
			{collection: wA, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
			{collection: wB, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: oversized, Flags: node.FlagInline}}},
		}, false)
		if !errors.Is(err, memtable.ErrCOWCapacity) || bad != nil {
			if bad != nil {
				_ = finishPrivateNative(bad.Release())
			}
			t.Fatalf("attempt=%d expected (nil, ErrCOWCapacity), got (%v, %v)", attempt, bad, err)
		}
		after := isoBudget.Stats()
		if after.HistoryBytes != beforePartial.HistoryBytes ||
			after.ReservedBytes != beforePartial.ReservedBytes ||
			after.DeferredBytes != beforePartial.DeferredBytes ||
			after.TotalBytes != beforePartial.TotalBytes ||
			after.ExternalBytes != beforePartial.ExternalBytes ||
			after.ExternalLeases != beforePartial.ExternalLeases {
			t.Fatalf("attempt=%d partial warm root failure leaked COW bytes: before=%+v after=%+v", attempt, beforePartial, after)
		}
	}

	// 3. Failure AFTER both warm roots staged into warmStagingBuf[0..1] (on fallback
	//    map admission) must cancel both warmStagingBuf entries and close staging lease.
	probeAdmit := &w7_1381_countingAllocator{
		NativeSemanticAllocator: isoBudget,
		resizeAlloc:             isoBudget,
		maxExternBytes:          1, // force unbatched path
	}
	probeNext, err := prepareNativeMultiPrimaryUpdates(w7_1381_shallowEngine(warmBase, probeAdmit), []nativeJSONPrimaryChange{
		{collection: wA, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
		{collection: wB, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
	}, false)
	if err != nil {
		t.Fatalf("probe unbatched prepare failed: %v", err)
	}
	if err := finishPrivateNative(probeNext.Release()); err != nil {
		t.Fatal(err)
	}
	totalFallbackAdmits := probeAdmit.admitCalls.Load()
	if totalFallbackAdmits < 4 {
		t.Fatalf("expected >= 4 fallback AdmitNativeBytes calls, got %d", totalFallbackAdmits)
	}
	beforeMapFail := isoBudget.Stats()
	for failAt := int64(1); failAt <= totalFallbackAdmits; failAt++ {
		fa := &w7_1381_countingAllocator{
			NativeSemanticAllocator: isoBudget,
			resizeAlloc:             isoBudget,
			maxExternBytes:          1, // force unbatched path
			failAdmitAt:             failAt,
		}
		bad, err := prepareNativeMultiPrimaryUpdates(w7_1381_shallowEngine(warmBase, fa), []nativeJSONPrimaryChange{
			{collection: wA, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
			{collection: wB, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
		}, false)
		if !errors.Is(err, memtable.ErrCOWCapacity) {
			if bad != nil {
				_ = finishPrivateNative(bad.Release())
			}
			t.Fatalf("failAt=%d got err=%v want ErrCOWCapacity", failAt, err)
		}
		if bad != nil {
			if ferr := finishPrivateNative(bad.Release()); ferr != nil {
				t.Fatalf("failAt=%d finishPrivateNative: %v", failAt, ferr)
			}
		}
		after := isoBudget.Stats()
		if after.HistoryBytes != beforeMapFail.HistoryBytes ||
			after.ReservedBytes != beforeMapFail.ReservedBytes ||
			after.DeferredBytes != beforeMapFail.DeferredBytes ||
			after.TotalBytes != beforeMapFail.TotalBytes ||
			after.ExternalBytes != beforeMapFail.ExternalBytes ||
			after.ExternalLeases != beforeMapFail.ExternalLeases {
			t.Fatalf("failAt=%d map-fail unwind leaked COW bytes: before=%+v after=%+v", failAt, beforeMapFail, after)
		}
	}
}

func TestW7_1381_PrepareNativeMultiPrimaryUpdates_AllocReduction(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "alloc_a", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "alloc_b", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	}
	_, _, cols, _ := w7_1381_openFixture(t, metas)
	initDoc := w7_1381_marshalDoc(t, "balance", 100)
	updDoc := w7_1381_marshalDoc(t, "balance", 200)
	for _, c := range cols {
		if _, err := c.Insert([]byte("k0"), initDoc); err != nil {
			t.Fatal(err)
		}
	}
	probe, err := cols[0].nativeJSON.Capture("alloc_a")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	base := probe.capture.State().(*nativeEngineVersion)
	cA, _ := base.names.Get("alloc_a")
	cB, _ := base.names.Get("alloc_b")
	changes := []nativeJSONPrimaryChange{
		{collection: cA, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
		{collection: cB, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
	}

	// Warm the sync.Pool once, then assert steady-state allocs/op <= 18
	// (pre-Wave-7A baseline was 21 allocs/op, 5488 B/op).
	warm, err := prepareNativeMultiPrimaryUpdates(base, changes, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := finishPrivateNative(warm.Release()); err != nil {
		t.Fatal(err)
	}

	allocs := testing.AllocsPerRun(50, func() {
		next, err := prepareNativeMultiPrimaryUpdates(base, changes, false)
		if err != nil {
			t.Fatal(err)
		}
		if err := finishPrivateNative(next.Release()); err != nil {
			t.Fatal(err)
		}
	})
	if allocs > 18 {
		t.Fatalf("warm 2-collection prepareNativeMultiPrimaryUpdates allocs/op = %.2f, want <= 18", allocs)
	}
}

func w7_1381_benchPrepare2Collections(b *testing.B, totalCols int, postCheckpoint bool) {
	metas := make([]CollectionMeta, totalCols)
	for i := 0; i < totalCols; i++ {
		metas[i] = CollectionMeta{
			Name:    fmt.Sprintf("w7_col_%d", i),
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		}
	}
	owner, _, cols, _ := w7_1381_openFixture(b, metas)
	initDoc := w7_1381_marshalDoc(b, "balance", 100)
	updDoc := w7_1381_marshalDoc(b, "balance", 200)

	var (
		probe      *NativeJSONRead
		base       *nativeEngineVersion
		changes    []nativeJSONPrimaryChange
		refreshSeq int32
	)
	setupBase := func() {
		if probe != nil {
			if err := probe.Close(); err != nil {
				b.Fatal(err)
			}
			probe = nil
		}
		if err := owner.Checkpoint(); err != nil {
			b.Fatal(err)
		}
		if !postCheckpoint {
			refreshSeq++
			field := bsonSetInt32Field(b, "balance", 100+refreshSeq)
			for i := 0; i < totalCols; i++ {
				if matched, modified, err := cols[i].UpdateBSONSet([]byte("k0"), []BSONSetField{field}); err != nil || !matched || !modified {
					b.Fatalf("seed update w7_col_%d failed: matched=%t modified=%t err=%v", i, matched, modified, err)
				}
			}
		}
		var err error
		probe, err = cols[0].nativeJSON.Capture(cols[0].name)
		if err != nil {
			b.Fatal(err)
		}
		base = probe.capture.State().(*nativeEngineVersion)
		changes = make([]nativeJSONPrimaryChange, 2)
		for i := 0; i < 2; i++ {
			c, ok := base.names.Get(metas[i].Name)
			if !ok {
				b.Fatalf("missing %s", metas[i].Name)
			}
			changes[i] = nativeJSONPrimaryChange{
				collection: c,
				entries:    []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}},
			}
		}
	}
	for i := 0; i < totalCols; i++ {
		if _, err := cols[i].Insert([]byte("k0"), initDoc); err != nil {
			b.Fatal(err)
		}
	}
	setupBase()
	defer func() {
		if probe != nil {
			if err := probe.Close(); err != nil {
				b.Error(err)
			}
		}
	}()

	const refreshEvery = 32768
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !postCheckpoint && i > 0 && i%refreshEvery == 0 {
			b.StopTimer()
			setupBase()
			b.StartTimer()
		}
		next, err := prepareNativeMultiPrimaryUpdates(base, changes, false)
		if err != nil {
			if next != nil {
				_ = finishPrivateNative(next.Release())
			}
			b.Fatal(err)
		}
		if err := finishPrivateNative(next.Release()); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPrepareNativeMultiPrimaryUpdates_2Collections(b *testing.B) {
	b.Run("WarmSharedPending", func(b *testing.B) {
		w7_1381_benchPrepare2Collections(b, 2, false)
	})
	b.Run("ColdPostCheckpoint", func(b *testing.B) {
		w7_1381_benchPrepare2Collections(b, 2, true)
	})
	b.Run("WarmTwoOfThreeNonShared", func(b *testing.B) {
		w7_1381_benchPrepare2Collections(b, 3, false)
	})
}
