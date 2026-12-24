package collections

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/cowbtree"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

type w6c5CountingFailAllocator struct {
	backenddb.NativeSemanticAllocator
	calls  atomic.Int64
	failAt int64
}

func (a *w6c5CountingFailAllocator) AdmitNativeBytes(n uint64) (*memtable.COWExternalLease, error) {
	call := a.calls.Add(1)
	if a.failAt > 0 && call == a.failAt {
		return nil, memtable.ErrCOWCapacity
	}
	return a.NativeSemanticAllocator.AdmitNativeBytes(n)
}

type w6c5CountingFailValueAllocator struct {
	backenddb.NativeSemanticAllocator
	valAlloc    nativeExternalValueAllocator
	admitCalls  atomic.Int64
	valueCalls  atomic.Int64
	failAdmitAt int64
	failValueAt int64
}

func (a *w6c5CountingFailValueAllocator) AdmitNativeBytes(n uint64) (*memtable.COWExternalLease, error) {
	call := a.admitCalls.Add(1)
	if a.failAdmitAt > 0 && call == a.failAdmitAt {
		return nil, memtable.ErrCOWCapacity
	}
	return a.NativeSemanticAllocator.AdmitNativeBytes(n)
}

func (a *w6c5CountingFailValueAllocator) AcquireExternalValue(n uint64) (memtable.COWExternalLease, error) {
	call := a.valueCalls.Add(1)
	if a.failValueAt > 0 && call == a.failValueAt {
		return memtable.COWExternalLease{}, memtable.ErrCOWCapacity
	}
	return a.valAlloc.AcquireExternalValue(n)
}

func w6c5OpenFixture(tb testing.TB, metas []CollectionMeta) (*treedb.DB, *CollectionManager, []*Collection, nativeHNSWAdmissionBudget) {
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
		if stats := budget.Stats(); stats.TotalBytes != 0 || stats.ExternalLeases != 0 {
			tb.Errorf("COW budget leaked after Close: %+v", stats)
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

func w6c5MarshalDoc(tb testing.TB, key string, val int32) []byte {
	tb.Helper()
	doc, err := bson.Marshal(bson.D{{Key: key, Value: val}})
	if err != nil {
		tb.Fatal(err)
	}
	return doc
}

func w6c5ShallowEngine(base *nativeEngineVersion, alloc backenddb.NativeSemanticAllocator) *nativeEngineVersion {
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

func w6c5AssertBudgetEqual(t *testing.T, label string, before, after memtable.COWStats) {
	t.Helper()
	if after.ReservedBytes > before.ReservedBytes ||
		after.ExternalBytes > before.ExternalBytes ||
		after.ExternalLeases > before.ExternalLeases ||
		after.Sources > before.Sources ||
		after.Generations > before.Generations {
		t.Fatalf("%s COW budget leaked: before=%+v after=%+v", label, before, after)
	}
}

func w6c5AssertUnwindAtEveryAdmit(t *testing.T, base *nativeEngineVersion, budget nativeHNSWAdmissionBudget, changes []nativeJSONPrimaryChange, minCalls int64) {
	t.Helper()
	probeAlloc := &w6c5CountingFailAllocator{NativeSemanticAllocator: base.allocator}
	probeBase := w6c5ShallowEngine(base, probeAlloc)
	beforeClean := budget.Stats()
	cleanNext, err := prepareNativeCollectionChanges(probeBase, changes, nil, false)
	if err != nil {
		t.Fatalf("clean prepareNativeCollectionChanges failed: %v", err)
	}
	if err := finishPrivateNative(cleanNext.Release()); err != nil {
		t.Fatalf("clean finishPrivateNative failed: %v", err)
	}
	w6c5AssertBudgetEqual(t, "clean run", beforeClean, budget.Stats())
	totalCalls := probeAlloc.calls.Load()
	if totalCalls < minCalls {
		t.Fatalf("expected at least %d AdmitNativeBytes calls, got %d", minCalls, totalCalls)
	}
	for failAt := int64(1); failAt <= totalCalls; failAt++ {
		alloc := &w6c5CountingFailAllocator{NativeSemanticAllocator: base.allocator, failAt: failAt}
		failBase := w6c5ShallowEngine(base, alloc)
		before := budget.Stats()
		next, err := prepareNativeCollectionChanges(failBase, changes, nil, false)
		if !errors.Is(err, memtable.ErrCOWCapacity) {
			if next != nil {
				_ = finishPrivateNative(next.Release())
			}
			t.Fatalf("failAt=%d/%d: err=%v, want ErrCOWCapacity", failAt, totalCalls, err)
		}
		if next != nil {
			if ferr := finishPrivateNative(next.Release()); ferr != nil {
				t.Fatalf("failAt=%d/%d: finishPrivateNative failed: %v", failAt, totalCalls, ferr)
			}
		}
		w6c5AssertBudgetEqual(t, fmt.Sprintf("failAt=%d/%d", failAt, totalCalls), before, budget.Stats())
	}
}

func TestW6C5PrepareNativeMultiPrimaryUpdatesAndSharePending(t *testing.T) {
	cases := []struct {
		name            string
		totalCols       int
		updateCols      int
		postCheckpoint  bool
		seedPendingCols int // number of cols updated after checkpoint before capture
		wantSharePend   bool
		wantPendingLen  int
	}{
		{
			name:           "TwoOfTwo_PostCheckpoint_SharePending",
			totalCols:      2,
			updateCols:     2,
			postCheckpoint: true,
			wantSharePend:  true,
			wantPendingLen: 2,
		},
		{
			name:            "TwoOfTwo_OneAlreadyPending_SharePending",
			totalCols:       2,
			updateCols:      2,
			postCheckpoint:  true,
			seedPendingCols: 1,
			wantSharePend:   true,
			wantPendingLen:  2,
		},
		{
			name:           "TwoOfTwo_BothAlreadyPending_SharePending",
			totalCols:      2,
			updateCols:     2,
			postCheckpoint: false,
			wantSharePend:  true,
			wantPendingLen: 2,
		},
		{
			name:           "TwoOfThree_PostCheckpoint_NonShared",
			totalCols:      3,
			updateCols:     2,
			postCheckpoint: true,
			wantSharePend:  false,
			wantPendingLen: 2,
		},
		{
			name:            "TwoOfThree_ThirdAlreadyPending_NonShared",
			totalCols:       3,
			updateCols:      2,
			postCheckpoint:  true,
			seedPendingCols: 3, // seed col_2 (index 2) pending
			wantSharePend:   false,
			wantPendingLen:  3,
		},
		{
			name:           "ThreeOfThree_PostCheckpoint_SharePending",
			totalCols:      3,
			updateCols:     3,
			postCheckpoint: true,
			wantSharePend:  true,
			wantPendingLen: 3,
		},
		{
			name:           "FourOfFour_PostCheckpoint_SharePending",
			totalCols:      4,
			updateCols:     4,
			postCheckpoint: true,
			wantSharePend:  true,
			wantPendingLen: 4,
		},
		{
			name:           "TwoOfTwenty_BuilderFallback_NonShared",
			totalCols:      20,
			updateCols:     2,
			postCheckpoint: true,
			wantSharePend:  false,
			wantPendingLen: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			metas := make([]CollectionMeta, tc.totalCols)
			for i := 0; i < tc.totalCols; i++ {
				metas[i] = CollectionMeta{
					Name:    fmt.Sprintf("col_%02d", i),
					Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
				}
			}
			owner, _, cols, budget := w6c5OpenFixture(t, metas)
			initDoc := w6c5MarshalDoc(t, "v", 1)
			for i := 0; i < tc.totalCols; i++ {
				if _, err := cols[i].Insert([]byte("k0"), initDoc); err != nil {
					t.Fatal(err)
				}
			}
			if tc.postCheckpoint {
				if err := owner.Checkpoint(); err != nil {
					t.Fatal(err)
				}
			}
			if tc.seedPendingCols > 0 {
				idx := tc.seedPendingCols - 1
				if matched, modified, err := cols[idx].UpdateBSONSet([]byte("k0"), []BSONSetField{bsonSetInt32Field(t, "v", 2)}); err != nil || !matched || !modified {
					t.Fatalf("seed update col_%02d failed: matched=%t modified=%t err=%v", idx, matched, modified, err)
				}
			}

			probe, err := cols[0].nativeJSON.Capture(cols[0].name)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := probe.Close(); err != nil {
					t.Error(err)
				}
			}()
			base := probe.capture.State().(*nativeEngineVersion)

			updDoc := w6c5MarshalDoc(t, "v", 42)
			changes := make([]nativeJSONPrimaryChange, tc.updateCols)
			origGens := make([]uint64, tc.updateCols)
			for i := 0; i < tc.updateCols; i++ {
				c, ok := base.names.Get(metas[i].Name)
				if !ok {
					t.Fatalf("missing %s", metas[i].Name)
				}
				origGens[i] = c.documentGeneration
				changes[i] = nativeJSONPrimaryChange{
					collection: c,
					entries: []memtable.COWMutation{
						{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline},
					},
				}
			}

			before := budget.Stats()
			next, err := prepareNativeCollectionChanges(base, changes, nil, false)
			if err != nil {
				t.Fatalf("prepareNativeCollectionChanges failed: %v", err)
			}
			assertNativeEngineRefundIndependent(t, next)
			if got := (next.pending == next.collections); got != tc.wantSharePend {
				t.Fatalf("sharePending=%t want %t (collections=%d pending=%d)", got, tc.wantSharePend, next.collections.Len(), next.pending.Len())
			}
			if next.collections.Len() != tc.totalCols || next.names.Len() != tc.totalCols || next.pending.Len() != tc.wantPendingLen {
				t.Fatalf("unexpected lens: names=%d collections=%d pending=%d want %d/%d/%d",
					next.names.Len(), next.collections.Len(), next.pending.Len(), tc.totalCols, tc.totalCols, tc.wantPendingLen)
			}
			if next.noPendingTyped != base.noPendingTyped {
				t.Fatalf("noPendingTyped=%t want %t", next.noPendingTyped, base.noPendingTyped)
			}
			if next.preparation == nil || len(next.preparation.ownedCollections) != tc.updateCols {
				t.Fatalf("ownedCollections len=%d want %d", len(next.preparation.ownedCollections), tc.updateCols)
			}
			for i := 0; i < tc.updateCols; i++ {
				gotByName, ok := next.names.Get(metas[i].Name)
				if !ok {
					t.Fatalf("missing %s in next.names", metas[i].Name)
				}
				gotByID, ok := next.collections.Get(changes[i].collection.incarnation)
				if !ok || gotByID != gotByName || gotByID != next.preparation.ownedCollections[i] {
					t.Fatalf("collection %s mismatch across names/collections/ownedCollections", metas[i].Name)
				}
				gotPend, ok := next.pending.Get(changes[i].collection.incarnation)
				if !ok || gotPend != gotByID {
					t.Fatalf("collection %s missing or mismatched in next.pending", metas[i].Name)
				}
				if gotByID.documentGeneration != origGens[i]+1 {
					t.Fatalf("collection %s generation=%d want %d", metas[i].Name, gotByID.documentGeneration, origGens[i]+1)
				}
				dom, ok := gotByID.domains.Get("primary")
				if !ok || dom == nil {
					t.Fatalf("collection %s missing primary domain", metas[i].Name)
				}
				row, ok := dom.pending.Get([]byte("k0"))
				if !ok || string(row.Value) != string(updDoc) {
					t.Fatalf("collection %s updated doc mismatch", metas[i].Name)
				}
			}

			if err := finishPrivateNative(next.Release()); err != nil {
				t.Fatalf("finishPrivateNative failed: %v", err)
			}
			w6c5AssertBudgetEqual(t, tc.name, before, budget.Stats())
		})
	}

	t.Run("EmptyEntriesPreservesGeneration", func(t *testing.T) {
		owner, _, cols, budget := w6c5OpenFixture(t, []CollectionMeta{
			{Name: "a", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
			{Name: "b", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		})
		doc := w6c5MarshalDoc(t, "v", 1)
		if _, err := cols[0].Insert([]byte("k0"), doc); err != nil {
			t.Fatal(err)
		}
		if _, err := cols[1].Insert([]byte("k0"), doc); err != nil {
			t.Fatal(err)
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		probe, err := cols[0].nativeJSON.Capture("a")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = probe.Close() }()
		base := probe.capture.State().(*nativeEngineVersion)
		colA, _ := base.names.Get("a")
		colB, _ := base.names.Get("b")
		before := budget.Stats()
		next, err := prepareNativeCollectionChanges(base, []nativeJSONPrimaryChange{
			{collection: colA, entries: nil},
			{collection: colB, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: w6c5MarshalDoc(t, "v", 9), Flags: node.FlagInline}}},
		}, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		gotA, _ := next.collections.Get(colA.incarnation)
		gotB, _ := next.collections.Get(colB.incarnation)
		if gotA.documentGeneration != colA.documentGeneration {
			t.Fatalf("empty entries incremented generation: got %d want %d", gotA.documentGeneration, colA.documentGeneration)
		}
		if gotB.documentGeneration != colB.documentGeneration+1 {
			t.Fatalf("non-empty entries did not increment generation: got %d want %d", gotB.documentGeneration, colB.documentGeneration+1)
		}
		if err := finishPrivateNative(next.Release()); err != nil {
			t.Fatal(err)
		}
		w6c5AssertBudgetEqual(t, "empty entries", before, budget.Stats())
	})

	t.Run("AlienKeyInPendingPreventsSharePending", func(t *testing.T) {
		owner, _, cols, budget := w6c5OpenFixture(t, []CollectionMeta{
			{Name: "a", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
			{Name: "b", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		})
		doc := w6c5MarshalDoc(t, "v", 1)
		if _, err := cols[0].Insert([]byte("k0"), doc); err != nil {
			t.Fatal(err)
		}
		if _, err := cols[1].Insert([]byte("k0"), doc); err != nil {
			t.Fatal(err)
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		probe, err := cols[0].nativeJSON.Capture("a")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = probe.Close() }()
		base := probe.capture.State().(*nativeEngineVersion)
		colA, _ := base.names.Get("a")
		colB, _ := base.names.Get("b")

		// Synthesize a base.pending with Len() == 2 containing colA.incarnation
		// plus an alien key (999999) not among the two targets.
		admit := func(n uint64) (cowbtree.OwnedMapLease, error) { return base.allocator.AdmitNativeBytes(n) }
		b, err := cowbtree.NewOwnedMapBuilder[uint64, *nativeCollectionState](nil, 2, nativeCollectionLifetime{}, admit)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Set(colA.incarnation, colA); err != nil {
			b.Cancel().Complete()
			t.Fatal(err)
		}
		if err := b.Set(999999, colB); err != nil {
			b.Cancel().Complete()
			t.Fatal(err)
		}
		synthPending := b.Seal()
		defer func() {
			if synthPending.Release() {
				done, ferr := synthPending.Finish()
				done.Complete()
				if ferr != nil {
					t.Error(ferr)
				}
			}
		}()

		synthBase := w6c5ShallowEngine(base, base.allocator)
		synthBase.pending = synthPending
		before := budget.Stats()
		next, err := prepareNativeCollectionChanges(synthBase, []nativeJSONPrimaryChange{
			{collection: colA, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: doc, Flags: node.FlagInline}}},
			{collection: colB, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: doc, Flags: node.FlagInline}}},
		}, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		if next.pending == next.collections {
			t.Fatal("sharePending must be false when base.pending contains a non-target key")
		}
		if next.pending.Len() != 3 {
			t.Fatalf("next.pending.Len()=%d want 3", next.pending.Len())
		}
		if err := finishPrivateNative(next.Release()); err != nil {
			t.Fatal(err)
		}
		w6c5AssertBudgetEqual(t, "alien pending key", before, budget.Stats())
	})
}

func TestW6C5PrepareNativeMultiPrimarySingleBatchedAdmit(t *testing.T) {
	for _, count := range []int{2, 3, 4} {
		t.Run(fmt.Sprintf("Count_%d", count), func(t *testing.T) {
			metas := make([]CollectionMeta, count)
			for i := 0; i < count; i++ {
				metas[i] = CollectionMeta{
					Name:    fmt.Sprintf("c_%d", i),
					Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
				}
			}
			_, _, cols, budget := w6c5OpenFixture(t, metas)
			initDoc := w6c5MarshalDoc(t, "n", 1)
			for i := 0; i < count; i++ {
				if _, err := cols[i].Insert([]byte("k0"), initDoc); err != nil {
					t.Fatal(err)
				}
			}
			probe, err := cols[0].nativeJSON.Capture(cols[0].name)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = probe.Close() }()
			base := probe.capture.State().(*nativeEngineVersion)
			valAlloc, ok := base.allocator.(nativeExternalValueAllocator)
			if !ok {
				t.Fatal("expected production allocator to implement nativeExternalValueAllocator")
			}

			updDoc := w6c5MarshalDoc(t, "n", 2)
			changes := make([]nativeJSONPrimaryChange, count)
			for i := 0; i < count; i++ {
				c, _ := base.names.Get(metas[i].Name)
				changes[i] = nativeJSONPrimaryChange{
					collection: c,
					entries:    []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}},
				}
			}

			// Verify exactly 1 AcquireExternalValue and 0 AdmitNativeBytes calls.
			counting := &w6c5CountingFailValueAllocator{
				NativeSemanticAllocator: base.allocator,
				valAlloc:                valAlloc,
			}
			before := budget.Stats()
			next, err := prepareNativeCollectionChanges(w6c5ShallowEngine(base, counting), changes, nil, false)
			if err != nil {
				t.Fatalf("prepareNativeCollectionChanges failed: %v", err)
			}
			if got := counting.valueCalls.Load(); got != 1 {
				t.Fatalf("AcquireExternalValue calls=%d want 1", got)
			}
			if got := counting.admitCalls.Load(); got != 0 {
				t.Fatalf("AdmitNativeBytes fallback calls=%d want 0", got)
			}
			if err := finishPrivateNative(next.Release()); err != nil {
				t.Fatal(err)
			}
			w6c5AssertBudgetEqual(t, "batched clean", before, budget.Stats())

			// Inject ErrCOWCapacity on the single AcquireExternalValue call.
			failVal := &w6c5CountingFailValueAllocator{
				NativeSemanticAllocator: base.allocator,
				valAlloc:                valAlloc,
				failValueAt:             1,
			}
			before = budget.Stats()
			failNext, err := prepareNativeCollectionChanges(w6c5ShallowEngine(base, failVal), changes, nil, false)
			if !errors.Is(err, memtable.ErrCOWCapacity) {
				if failNext != nil {
					_ = finishPrivateNative(failNext.Release())
				}
				t.Fatalf("failValueAt=1 err=%v want ErrCOWCapacity", err)
			}
			if failNext != nil {
				if ferr := finishPrivateNative(failNext.Release()); ferr != nil {
					t.Fatal(ferr)
				}
			}
			w6c5AssertBudgetEqual(t, "batched failValueAt=1", before, budget.Stats())
		})
	}

	t.Run("BatchedWithFallbackAdmitFailureUnwindsCleanly", func(t *testing.T) {
		// 20 collections forces NewOwnedMapBuilder fallback for names/collections
		// while batch AcquireExternalValue already succeeded.
		metas := make([]CollectionMeta, 20)
		for i := 0; i < 20; i++ {
			metas[i] = CollectionMeta{
				Name:    fmt.Sprintf("big_%02d", i),
				Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
			}
		}
		owner, _, cols, budget := w6c5OpenFixture(t, metas)
		doc := w6c5MarshalDoc(t, "n", 1)
		for i := 0; i < 2; i++ {
			if _, err := cols[i].Insert([]byte("k0"), doc); err != nil {
				t.Fatal(err)
			}
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		probe, err := cols[0].nativeJSON.Capture("big_00")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = probe.Close() }()
		base := probe.capture.State().(*nativeEngineVersion)
		valAlloc := base.allocator.(nativeExternalValueAllocator)
		c0, _ := base.names.Get("big_00")
		c1, _ := base.names.Get("big_01")
		changes := []nativeJSONPrimaryChange{
			{collection: c0, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: doc, Flags: node.FlagInline}}},
			{collection: c1, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: doc, Flags: node.FlagInline}}},
		}

		// Measure fallback AdmitNativeBytes count, then fail each one.
		measure := &w6c5CountingFailValueAllocator{NativeSemanticAllocator: base.allocator, valAlloc: valAlloc}
		before := budget.Stats()
		cleanNext, err := prepareNativeCollectionChanges(w6c5ShallowEngine(base, measure), changes, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		if err := finishPrivateNative(cleanNext.Release()); err != nil {
			t.Fatal(err)
		}
		w6c5AssertBudgetEqual(t, "20col batched clean", before, budget.Stats())
		fallbackCalls := measure.admitCalls.Load()
		if measure.valueCalls.Load() != 1 || fallbackCalls < 2 {
			t.Fatalf("expected 1 valueCall and >=2 fallback admitCalls, got value=%d admit=%d", measure.valueCalls.Load(), fallbackCalls)
		}
		for failAt := int64(1); failAt <= fallbackCalls; failAt++ {
			fa := &w6c5CountingFailValueAllocator{
				NativeSemanticAllocator: base.allocator,
				valAlloc:                valAlloc,
				failAdmitAt:             failAt,
			}
			before = budget.Stats()
			next, err := prepareNativeCollectionChanges(w6c5ShallowEngine(base, fa), changes, nil, false)
			if !errors.Is(err, memtable.ErrCOWCapacity) {
				if next != nil {
					_ = finishPrivateNative(next.Release())
				}
				t.Fatalf("fallback failAt=%d err=%v want ErrCOWCapacity", failAt, err)
			}
			if next != nil {
				if ferr := finishPrivateNative(next.Release()); ferr != nil {
					t.Fatalf("fallback failAt=%d finishPrivateNative: %v", failAt, ferr)
				}
			}
			w6c5AssertBudgetEqual(t, fmt.Sprintf("20col fallback failAt=%d", failAt), before, budget.Stats())
		}
	})
}

func TestW6C5PrepareNativeMultiPrimaryCOWCapacityUnwindEverySite(t *testing.T) {
	t.Run("TwoOfThreeNonSharedWithMixedDomains", func(t *testing.T) {
		owner, _, cols, budget := w6c5OpenFixture(t, []CollectionMeta{
			{
				Name:    "c0",
				Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
				Indexes: []IndexDefinition{{Name: "idx_a", Field: "a", ValueType: IndexValueBSONOrderedV2}},
			},
			{Name: "c1", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
			{Name: "c2", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		})
		doc, err := bson.Marshal(bson.D{{Key: "a", Value: "x"}, {Key: "n", Value: int32(1)}})
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range cols {
			if _, err := c.Insert([]byte("k0"), doc); err != nil {
				t.Fatal(err)
			}
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		probe, err := cols[0].nativeJSON.Capture("c0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = probe.Close() }()
		base := probe.capture.State().(*nativeEngineVersion)
		c0, _ := base.names.Get("c0")
		c1, _ := base.names.Get("c1")
		updDoc, _ := bson.Marshal(bson.D{{Key: "a", Value: "x"}, {Key: "n", Value: int32(2)}})
		changes := []nativeJSONPrimaryChange{
			{collection: c0, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
			{collection: c1, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
		}
		w6c5AssertUnwindAtEveryAdmit(t, base, budget, changes, 10)
	})

	t.Run("FourCollectionsSharedPending", func(t *testing.T) {
		metas := make([]CollectionMeta, 4)
		for i := 0; i < 4; i++ {
			metas[i] = CollectionMeta{
				Name:    fmt.Sprintf("f_%d", i),
				Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
			}
		}
		owner, _, cols, budget := w6c5OpenFixture(t, metas)
		doc := w6c5MarshalDoc(t, "n", 1)
		for _, c := range cols {
			if _, err := c.Insert([]byte("k0"), doc); err != nil {
				t.Fatal(err)
			}
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		probe, err := cols[0].nativeJSON.Capture("f_0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = probe.Close() }()
		base := probe.capture.State().(*nativeEngineVersion)
		changes := make([]nativeJSONPrimaryChange, 4)
		for i := 0; i < 4; i++ {
			c, _ := base.names.Get(metas[i].Name)
			changes[i] = nativeJSONPrimaryChange{
				collection: c,
				entries:    []memtable.COWMutation{{Key: []byte("k0"), Value: doc, Flags: node.FlagInline}},
			}
		}
		w6c5AssertUnwindAtEveryAdmit(t, base, budget, changes, 16)
	})
}

func TestW6C5PrepareNativeConcurrentModificationAndFallbackNoLeak(t *testing.T) {
	owner, _, cols, budget := w6c5OpenFixture(t, []CollectionMeta{
		{
			Name:    "indexed",
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
			Indexes: []IndexDefinition{{Name: "idx_k", Field: "k", ValueType: IndexValueBSONOrderedV2}},
		},
		{
			Name:    "plain",
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		},
	})
	doc, err := bson.Marshal(bson.D{{Key: "k", Value: "v1"}, {Key: "n", Value: int32(1)}})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cols {
		if _, err := c.Insert([]byte("d0"), doc); err != nil {
			t.Fatal(err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	probe, err := cols[0].nativeJSON.Capture("indexed")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	base := probe.capture.State().(*nativeEngineVersion)
	colIdx, _ := base.names.Get("indexed")
	colPlain, _ := base.names.Get("plain")
	stalePlain := &nativeCollectionState{incarnation: colPlain.incarnation, schema: colPlain.schema}

	t.Run("FastPathConcurrentModificationOnSecondCollection", func(t *testing.T) {
		before := budget.Stats()
		next, err := prepareNativeCollectionChanges(base, []nativeJSONPrimaryChange{
			{collection: colIdx, entries: []memtable.COWMutation{{Key: []byte("d0"), Value: doc, Flags: node.FlagInline}}},
			{collection: stalePlain, entries: []memtable.COWMutation{{Key: []byte("d0"), Value: doc, Flags: node.FlagInline}}},
		}, nil, false)
		if !errors.Is(err, backenddb.ErrConcurrentModification) {
			if next != nil {
				_ = finishPrivateNative(next.Release())
			}
			t.Fatalf("err=%v want ErrConcurrentModification", err)
		}
		if next != nil {
			if ferr := finishPrivateNative(next.Release()); ferr != nil {
				t.Fatal(ferr)
			}
		}
		w6c5AssertBudgetEqual(t, "fastpath concurrent mod", before, budget.Stats())
	})

	t.Run("FastPathNilSecondCollection", func(t *testing.T) {
		before := budget.Stats()
		next, err := prepareNativeCollectionChanges(base, []nativeJSONPrimaryChange{
			{collection: colIdx, entries: []memtable.COWMutation{{Key: []byte("d0"), Value: doc, Flags: node.FlagInline}}},
			{collection: nil},
		}, nil, false)
		if !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
			if next != nil {
				_ = finishPrivateNative(next.Release())
			}
			t.Fatalf("err=%v want ErrNativeSemanticUnsupported", err)
		}
		if next != nil {
			if ferr := finishPrivateNative(next.Release()); ferr != nil {
				t.Fatal(ferr)
			}
		}
		w6c5AssertBudgetEqual(t, "fastpath nil col", before, budget.Stats())
	})

	// Collect secondary index domain name for mixed fallback tests.
	var secDomName string
	var secDomPolicy backenddb.OrderedRootStoragePolicy
	colIdx.domains.Scan(func(name string, d *nativeDomainState) bool {
		if name != "primary" {
			secDomName = name
			secDomPolicy = d.storagePolicy
			return false
		}
		return true
	})
	if secDomName == "" {
		t.Fatal("expected secondary domain on indexed collection")
	}

	t.Run("FallbackMixedConcurrentModificationAfterFirstPrepared", func(t *testing.T) {
		before := budget.Stats()
		next, err := prepareNativeCollectionChanges(base, []nativeJSONPrimaryChange{
			{
				collection: colIdx,
				entries:    []memtable.COWMutation{{Key: []byte("d0"), Value: doc, Flags: node.FlagInline}},
				additional: []nativeJSONDomainChange{{
					name:    secDomName,
					policy:  secDomPolicy,
					entries: []memtable.COWMutation{{Key: []byte("sk0"), Value: []byte("sv0"), Flags: node.FlagInline}},
				}},
			},
			{
				collection: stalePlain,
				entries:    []memtable.COWMutation{{Key: []byte("d0"), Value: doc, Flags: node.FlagInline}},
			},
		}, nil, false)
		if !errors.Is(err, backenddb.ErrConcurrentModification) {
			if next != nil {
				_ = finishPrivateNative(next.Release())
			}
			t.Fatalf("err=%v want ErrConcurrentModification", err)
		}
		if next == nil {
			t.Fatal("expected partial next state after col #1 prepared in fallback path")
		}
		if ferr := finishPrivateNative(next.Release()); ferr != nil {
			t.Fatalf("finishPrivateNative failed: %v", ferr)
		}
		w6c5AssertBudgetEqual(t, "fallback concurrent mod after col #1", before, budget.Stats())
	})

	t.Run("FallbackMixedPrimaryAndSecondaryHappyPath", func(t *testing.T) {
		before := budget.Stats()
		next, err := prepareNativeCollectionChanges(base, []nativeJSONPrimaryChange{
			{
				collection: colIdx,
				entries:    []memtable.COWMutation{{Key: []byte("d0"), Value: doc, Flags: node.FlagInline}},
				additional: []nativeJSONDomainChange{{
					name:    secDomName,
					policy:  secDomPolicy,
					entries: []memtable.COWMutation{{Key: []byte("sk0"), Value: []byte("sv0"), Flags: node.FlagInline}},
				}},
			},
			{
				collection: colPlain,
				entries:    []memtable.COWMutation{{Key: []byte("d0"), Value: doc, Flags: node.FlagInline}},
			},
		}, nil, false)
		if err != nil {
			t.Fatalf("mixed fallback failed: %v", err)
		}
		if next.collections.Len() != 2 || next.pending.Len() != 2 {
			t.Fatalf("unexpected mixed lens: collections=%d pending=%d", next.collections.Len(), next.pending.Len())
		}
		gotIdx, _ := next.collections.Get(colIdx.incarnation)
		secDom, ok := gotIdx.domains.Get(secDomName)
		if !ok || secDom == nil {
			t.Fatalf("missing secondary domain %s", secDomName)
		}
		if _, ok := secDom.pending.Get([]byte("sk0")); !ok {
			t.Fatal("missing secondary index mutation")
		}
		if err := finishPrivateNative(next.Release()); err != nil {
			t.Fatal(err)
		}
		w6c5AssertBudgetEqual(t, "mixed fallback happy", before, budget.Stats())
	})

	t.Run("DuplicateIncarnationFallback", func(t *testing.T) {
		before := budget.Stats()
		next, err := prepareNativeCollectionChanges(base, []nativeJSONPrimaryChange{
			{collection: colPlain, entries: []memtable.COWMutation{{Key: []byte("d0"), Value: doc, Flags: node.FlagInline}}},
			{collection: colPlain, entries: []memtable.COWMutation{{Key: []byte("d1"), Value: doc, Flags: node.FlagInline}}},
		}, nil, false)
		if err != nil {
			t.Fatalf("duplicate incarnation fallback failed: %v", err)
		}
		if err := finishPrivateNative(next.Release()); err != nil {
			t.Fatal(err)
		}
		w6c5AssertBudgetEqual(t, "duplicate incarnation", before, budget.Stats())
	})
}

func TestW6C5PrepareNativeDomainUpdateObservedWithAdmit(t *testing.T) {
	owner, _, cols, budget := w6c5OpenFixture(t, []CollectionMeta{
		{Name: "doms", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	})
	doc := w6c5MarshalDoc(t, "x", 1)
	if _, err := cols[0].Insert([]byte("d0"), doc); err != nil {
		t.Fatal(err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture("doms")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	base := probe.capture.State().(*nativeEngineVersion)
	oldDom, _ := probe.collection.domains.Get("primary")

	// Reject empty name and zero interpretation before COW work.
	if _, err := prepareNativeDomainUpdateObservedWithAdmit(nil, "", 0, 1, 0, nil, base.allocator, nil, false, false, nil); !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
		t.Fatalf("empty name err=%v want ErrNativeSemanticUnsupported", err)
	}
	if _, err := prepareNativeDomainUpdateObservedWithAdmit(nil, "primary", 0, 0, 0, nil, base.allocator, nil, false, false, nil); !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
		t.Fatalf("zero interpretation err=%v want ErrNativeSemanticUnsupported", err)
	}

	// Non-value allocator with nil admit: both clean and fault-injected unwind.
	before := budget.Stats()
	nonVal := &w6c5CountingFailAllocator{NativeSemanticAllocator: base.allocator}
	dom, err := prepareNativeDomainUpdateObservedWithAdmit(
		oldDom, "primary", oldDom.baseRoot, oldDom.interpretation, oldDom.storagePolicy,
		[]memtable.COWMutation{{Key: []byte("d0"), Value: doc, Flags: node.FlagInline}},
		nonVal, nil, false, false, nil,
	)
	if err != nil {
		t.Fatalf("clean non-value nil-admit failed: %v", err)
	}
	done, err := (nativeDomainLifetime{}).Release(dom)
	if err != nil {
		t.Fatal(err)
	}
	done.Complete()
	w6c5AssertBudgetEqual(t, "domain non-value clean", before, budget.Stats())

	// Fail on domain state AdmitNativeBytes after COWRoot prepared.
	failAlloc := &w6c5CountingFailAllocator{NativeSemanticAllocator: base.allocator, failAt: 1}
	before = budget.Stats()
	if badDom, err := prepareNativeDomainUpdateObservedWithAdmit(
		oldDom, "primary", oldDom.baseRoot, oldDom.interpretation, oldDom.storagePolicy,
		[]memtable.COWMutation{{Key: []byte("d0"), Value: doc, Flags: node.FlagInline}},
		failAlloc, nil, false, false, nil,
	); !errors.Is(err, memtable.ErrCOWCapacity) || badDom != nil {
		t.Fatalf("expected ErrCOWCapacity and nil domain, got dom=%v err=%v", badDom, err)
	}
	w6c5AssertBudgetEqual(t, "domain failAt=1 unwind", before, budget.Stats())
}

func TestW6C5PrepareNativeMultiPrimaryConcurrentRace(t *testing.T) {
	metas := make([]CollectionMeta, 4)
	for i := 0; i < 4; i++ {
		metas[i] = CollectionMeta{
			Name:    fmt.Sprintf("r_%d", i),
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		}
	}
	owner, _, cols, budget := w6c5OpenFixture(t, metas)
	doc := w6c5MarshalDoc(t, "bal", 10)
	for _, c := range cols {
		if _, err := c.Insert([]byte("k0"), doc); err != nil {
			t.Fatal(err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture("r_0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	base := probe.capture.State().(*nativeEngineVersion)
	baseCols := make([]*nativeCollectionState, 4)
	for i := 0; i < 4; i++ {
		baseCols[i], _ = base.names.Get(metas[i].Name)
	}
	staleCol := &nativeCollectionState{incarnation: baseCols[1].incarnation, schema: baseCols[1].schema}

	before := budget.Stats()
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			upd := w6c5MarshalDoc(t, "bal", int32(100+worker))
			for iter := 0; iter < 50; iter++ {
				nCols := 2 + ((worker + iter) % 3) // 2, 3, or 4
				changes := make([]nativeJSONPrimaryChange, nCols)
				for i := 0; i < nCols; i++ {
					changes[i] = nativeJSONPrimaryChange{
						collection: baseCols[i],
						entries:    []memtable.COWMutation{{Key: []byte("k0"), Value: upd, Flags: node.FlagInline}},
					}
				}
				if iter%11 == 0 {
					changes[1].collection = staleCol
					next, err := prepareNativeCollectionChanges(base, changes, nil, false)
					if !errors.Is(err, backenddb.ErrConcurrentModification) {
						if next != nil {
							_ = finishPrivateNative(next.Release())
						}
						errs <- fmt.Errorf("worker=%d iter=%d: got err=%v want ErrConcurrentModification", worker, iter, err)
						return
					}
					if next != nil {
						if ferr := finishPrivateNative(next.Release()); ferr != nil {
							errs <- ferr
							return
						}
					}
					continue
				}
				next, err := prepareNativeCollectionChanges(base, changes, nil, false)
				if err != nil {
					errs <- fmt.Errorf("worker=%d iter=%d nCols=%d: %w", worker, iter, nCols, err)
					return
				}
				if err := finishPrivateNative(next.Release()); err != nil {
					errs <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	w6c5AssertBudgetEqual(t, "concurrent race", before, budget.Stats())
}

func w6c5BenchMultiPrimary(b *testing.B, totalCols, updateCols int, postCheckpoint bool) {
	metas := make([]CollectionMeta, totalCols)
	for i := 0; i < totalCols; i++ {
		metas[i] = CollectionMeta{
			Name:    fmt.Sprintf("col_%d", i),
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		}
	}
	owner, _, cols, _ := w6c5OpenFixture(b, metas)
	initDoc := w6c5MarshalDoc(b, "balance", 100)
	updDoc := w6c5MarshalDoc(b, "balance", 200)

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
					b.Fatalf("seed update col_%d failed: matched=%t modified=%t err=%v", i, matched, modified, err)
				}
			}
		}
		var err error
		probe, err = cols[0].nativeJSON.Capture(cols[0].name)
		if err != nil {
			b.Fatal(err)
		}
		var ok bool
		base, ok = probe.capture.State().(*nativeEngineVersion)
		if !ok || base == nil {
			b.Fatal("expected nativeEngineVersion")
		}
		changes = make([]nativeJSONPrimaryChange, updateCols)
		for i := 0; i < updateCols; i++ {
			c, ok := base.names.Get(metas[i].Name)
			if !ok {
				b.Fatalf("missing collection %s", metas[i].Name)
			}
			changes[i] = nativeJSONPrimaryChange{
				collection: c,
				entries: []memtable.COWMutation{
					{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline},
				},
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
		next, err := prepareNativeCollectionChanges(base, changes, nil, false)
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

func BenchmarkPrepareNativeCollectionChanges_TwoPrimary(b *testing.B) {
	b.Run("SharedPending", func(b *testing.B) {
		w6c5BenchMultiPrimary(b, 2, 2, false)
	})
	b.Run("PostCheckpoint", func(b *testing.B) {
		w6c5BenchMultiPrimary(b, 2, 2, true)
	})
	b.Run("TwoOfFourNonShared", func(b *testing.B) {
		w6c5BenchMultiPrimary(b, 4, 2, true)
	})
	b.Run("ThreePrimary", func(b *testing.B) {
		w6c5BenchMultiPrimary(b, 3, 3, false)
	})
	b.Run("FourPrimary", func(b *testing.B) {
		w6c5BenchMultiPrimary(b, 4, 4, false)
	})
}
