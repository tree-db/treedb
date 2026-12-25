package collections

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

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
	resizeAlloc     nativeResizableExternalAllocator
	admitCalls      atomic.Int64
	externCalls     atomic.Int64
	valExternCalls  atomic.Int64
	lastValBytes    atomic.Uint64
	failAdmitAt     int64
	failExternAt    int64
	failValExternAt int64
	failExternErr   error
	maxExternBytes  uint64
}

func (a *w6c5CountingFailValueAllocator) AdmitNativeBytes(n uint64) (*memtable.COWExternalLease, error) {
	call := a.admitCalls.Add(1)
	if a.failAdmitAt > 0 && call == a.failAdmitAt {
		return nil, memtable.ErrCOWCapacity
	}
	return a.NativeSemanticAllocator.AdmitNativeBytes(n)
}

func (a *w6c5CountingFailValueAllocator) AcquireExternal(n uint64) (*memtable.COWExternalLease, error) {
	call := a.externCalls.Add(1)
	if a.failExternAt > 0 && call == a.failExternAt {
		if a.failExternErr != nil {
			return nil, a.failExternErr
		}
		return nil, memtable.ErrCOWCapacity
	}
	if a.maxExternBytes > 0 && n > a.maxExternBytes {
		return nil, memtable.ErrCOWCapacity
	}
	return a.resizeAlloc.AcquireExternal(n)
}

func (a *w6c5CountingFailValueAllocator) AcquireExternalValue(n uint64) (memtable.COWExternalLease, error) {
	call := a.valExternCalls.Add(1)
	a.lastValBytes.Store(n)
	if a.failValExternAt > 0 && call == a.failValExternAt {
		return memtable.COWExternalLease{}, memtable.ErrCOWCapacity
	}
	if va, ok := a.NativeSemanticAllocator.(nativeExternalValueAllocator); ok {
		return va.AcquireExternalValue(n)
	}
	return memtable.COWExternalLease{}, memtable.ErrCOWClosed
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
	if after.TotalBytes > before.TotalBytes ||
		after.HistoryBytes > before.HistoryBytes ||
		after.ReservedBytes > before.ReservedBytes ||
		after.DeferredBytes > before.DeferredBytes ||
		after.RetiredBytes > before.RetiredBytes ||
		after.ExternalBytes > before.ExternalBytes ||
		after.ExternalLeases > before.ExternalLeases ||
		after.Sources > before.Sources ||
		after.Generations > before.Generations {
		t.Fatalf("%s COW budget leaked: before=%+v after=%+v", label, before, after)
	}
}

// w6c5AssertNoLiveBudgetLeak asserts that a failed attempt against a live DB's
// shared COWBudget does not increase any budget counter. Unrelated background
// DB cleanup may asynchronously drop leases between samples, so *before is
// ratcheted downward per field after each check so subsequent loop iterations
// still catch even a 1-byte leak instead of masking it behind earlier drops.
func w6c5AssertNoLiveBudgetLeak(t *testing.T, label string, before *memtable.COWStats, after memtable.COWStats) {
	t.Helper()
	if after.HistoryBytes > before.HistoryBytes ||
		after.ReservedBytes > before.ReservedBytes ||
		after.DeferredBytes > before.DeferredBytes ||
		after.RetiredBytes > before.RetiredBytes ||
		after.TotalBytes > before.TotalBytes ||
		after.ExternalBytes > before.ExternalBytes ||
		after.ExternalLeases > before.ExternalLeases {
		t.Fatalf("%s leaked live COW budget: before=%+v after=%+v", label, *before, after)
	}
	before.HistoryBytes = min(before.HistoryBytes, after.HistoryBytes)
	before.ReservedBytes = min(before.ReservedBytes, after.ReservedBytes)
	before.DeferredBytes = min(before.DeferredBytes, after.DeferredBytes)
	before.RetiredBytes = min(before.RetiredBytes, after.RetiredBytes)
	before.TotalBytes = min(before.TotalBytes, after.TotalBytes)
	before.ExternalBytes = min(before.ExternalBytes, after.ExternalBytes)
	before.ExternalLeases = min(before.ExternalLeases, after.ExternalLeases)
}

// w6c5AssertBudgetExternalNoGrowth is used only after a *successful* publish
// against a warm live pending base whose shared generation legitimately retains
// the published successor's HistoryBytes until base itself is retired.
func w6c5AssertBudgetExternalNoGrowth(t *testing.T, label string, before, after memtable.COWStats) {
	t.Helper()
	if after.ReservedBytes > before.ReservedBytes ||
		after.ExternalBytes > before.ExternalBytes ||
		after.ExternalLeases > before.ExternalLeases ||
		after.Sources > before.Sources ||
		after.Generations > before.Generations {
		t.Fatalf("%s COW external budget leaked: before=%+v after=%+v", label, before, after)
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
			if !tc.postCheckpoint || tc.seedPendingCols > 0 {
				// Successful publish onto a warm live pending base legitimately
				// charges base's shared generation until base is closed.
				w6c5AssertBudgetExternalNoGrowth(t, tc.name, before, budget.Stats())
			} else {
				w6c5AssertBudgetEqual(t, tc.name, before, budget.Stats())
			}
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
			resizeAlloc, ok := base.allocator.(nativeResizableExternalAllocator)
			if !ok {
				t.Fatal("expected production allocator to implement nativeResizableExternalAllocator")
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

			// Verify exactly 1 AcquireExternal, 1 warm staging AcquireExternalValue,
			// and 0 AdmitNativeBytes calls.
			counting := &w6c5CountingFailValueAllocator{
				NativeSemanticAllocator: base.allocator,
				resizeAlloc:             resizeAlloc,
			}
			before := budget.Stats()
			next, err := prepareNativeCollectionChanges(w6c5ShallowEngine(base, counting), changes, nil, false)
			if err != nil {
				t.Fatalf("prepareNativeCollectionChanges failed: %v", err)
			}
			if got := counting.externCalls.Load(); got != 1 {
				t.Fatalf("AcquireExternal calls=%d want 1", got)
			}
			if got := counting.valExternCalls.Load(); got != 1 {
				t.Fatalf("warm staging AcquireExternalValue calls=%d want 1", got)
			}
			if got := counting.admitCalls.Load(); got != 0 {
				t.Fatalf("AdmitNativeBytes fallback calls=%d want 0", got)
			}
			if err := finishPrivateNative(next.Release()); err != nil {
				t.Fatal(err)
			}
			w6c5AssertBudgetExternalNoGrowth(t, "batched clean", before, budget.Stats())

			// Tight budget: when upfront AcquireExternal fails with ErrCOWCapacity,
			// preparation must fall back cleanly to the unbatched per-allocation
			// path and succeed with zero COW leak.
			tight := &w6c5CountingFailValueAllocator{
				NativeSemanticAllocator: base.allocator,
				resizeAlloc:             resizeAlloc,
				maxExternBytes:          4096, // below upfront batch reserve, above individual allocs
			}
			before = budget.Stats()
			fallbackNext, err := prepareNativeCollectionChanges(w6c5ShallowEngine(base, tight), changes, nil, false)
			if err != nil {
				t.Fatalf("tight-budget unbatched fallback failed: %v", err)
			}
			if tight.externCalls.Load() != 1 {
				t.Fatalf("expected 1 upfront AcquireExternal attempt, got %d", tight.externCalls.Load())
			}
			if tight.admitCalls.Load() == 0 {
				t.Fatal("expected unbatched fallback to use AdmitNativeBytes")
			}
			if fallbackNext.collections.Len() != count || fallbackNext.pending != fallbackNext.collections {
				t.Fatalf("unexpected fallback state: collections=%d shared=%t", fallbackNext.collections.Len(), fallbackNext.pending == fallbackNext.collections)
			}
			for i := 0; i < count; i++ {
				gotCol, ok := fallbackNext.names.Get(metas[i].Name)
				if !ok {
					t.Fatalf("fallback missing collection %s", metas[i].Name)
				}
				dom, ok := gotCol.domains.Get("primary")
				if !ok || dom == nil {
					t.Fatalf("fallback missing primary domain on %s", metas[i].Name)
				}
				row, ok := dom.pending.Get([]byte("k0"))
				if !ok || string(row.Value) != string(updDoc) {
					t.Fatalf("fallback doc mismatch on %s", metas[i].Name)
				}
			}
			if err := finishPrivateNative(fallbackNext.Release()); err != nil {
				t.Fatal(err)
			}
			w6c5AssertBudgetExternalNoGrowth(t, "tight-budget unbatched fallback", before, budget.Stats())

			// Non-ErrCOWCapacity errors from upfront AcquireExternal must
			// propagate unchanged without attempting unbatched fallback.
			closedExt := &w6c5CountingFailValueAllocator{
				NativeSemanticAllocator: base.allocator,
				resizeAlloc:             resizeAlloc,
				failExternAt:            1,
				failExternErr:           memtable.ErrCOWClosed,
			}
			before = budget.Stats()
			closedNext, err := prepareNativeCollectionChanges(w6c5ShallowEngine(base, closedExt), changes, nil, false)
			if !errors.Is(err, memtable.ErrCOWClosed) {
				if closedNext != nil {
					_ = finishPrivateNative(closedNext.Release())
				}
				t.Fatalf("failExternErr=ErrCOWClosed got err=%v want ErrCOWClosed", err)
			}
			if closedExt.admitCalls.Load() != 0 {
				t.Fatalf("expected 0 fallback AdmitNativeBytes on ErrCOWClosed, got %d", closedExt.admitCalls.Load())
			}
			if closedNext != nil {
				if ferr := finishPrivateNative(closedNext.Release()); ferr != nil {
					t.Fatal(ferr)
				}
			}
			w6c5AssertBudgetEqual(t, "batched failExternErr=ErrCOWClosed", before, budget.Stats())
		})
	}

	t.Run("BatchedWithFallbackAdmitFailureUnwindsCleanly", func(t *testing.T) {
		// 20 collections requires NewOwnedMapBuilder for names/collections, so
		// multi-primary skips the batch reservation up front and unwinds cleanly
		// across every unbatched AdmitNativeBytes site.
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
		resizeAlloc := base.allocator.(nativeResizableExternalAllocator)
		c0, _ := base.names.Get("big_00")
		c1, _ := base.names.Get("big_01")
		changes := []nativeJSONPrimaryChange{
			{collection: c0, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: doc, Flags: node.FlagInline}}},
			{collection: c1, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: doc, Flags: node.FlagInline}}},
		}

		// Measure unbatched AdmitNativeBytes count (0 batch AcquireExternal), then fail each one.
		measure := &w6c5CountingFailValueAllocator{NativeSemanticAllocator: base.allocator, resizeAlloc: resizeAlloc}
		before := budget.Stats()
		cleanNext, err := prepareNativeCollectionChanges(w6c5ShallowEngine(base, measure), changes, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		if err := finishPrivateNative(cleanNext.Release()); err != nil {
			t.Fatal(err)
		}
		w6c5AssertBudgetEqual(t, "20col unbatched clean", before, budget.Stats())
		fallbackCalls := measure.admitCalls.Load()
		if measure.externCalls.Load() != 0 || fallbackCalls < 6 {
			t.Fatalf("expected 0 externCalls and >=6 unbatched admitCalls for 20-col builder path, got extern=%d admit=%d", measure.externCalls.Load(), fallbackCalls)
		}
		for failAt := int64(1); failAt <= fallbackCalls; failAt++ {
			fa := &w6c5CountingFailValueAllocator{
				NativeSemanticAllocator: base.allocator,
				resizeAlloc:             resizeAlloc,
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

type w6c5TightCeilingAllocator struct {
	backenddb.NativeSemanticAllocator
	resizeAlloc             nativeResizableExternalAllocator
	budget                  nativeHNSWAdmissionBudget
	maxTotalBytes           uint64
	failWriterAt            int64
	forceRejectExtern       bool
	writerCalls             atomic.Int64
	externCalls             atomic.Int64
	admitCalls              atomic.Int64
	externCallsBeforeWriter atomic.Int64
	lastExternBytes         atomic.Uint64
	peakTotalBytes          atomic.Uint64
}

func (a *w6c5TightCeilingAllocator) recordPeak() {
	cur := a.budget.Stats().TotalBytes
	for {
		prev := a.peakTotalBytes.Load()
		if cur <= prev || a.peakTotalBytes.CompareAndSwap(prev, cur) {
			return
		}
	}
}

func (a *w6c5TightCeilingAllocator) NewNativeCOWWriter(sourceOwnerBytes uint64) (*memtable.COWWriter, error) {
	call := a.writerCalls.Add(1)
	if a.externCalls.Load() > 0 {
		a.externCallsBeforeWriter.Add(1)
	}
	if a.failWriterAt > 0 && call == a.failWriterAt {
		return nil, memtable.ErrCOWCapacity
	}
	leaseHeader := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
	if a.maxTotalBytes > 0 && a.budget.Stats().TotalBytes+sourceOwnerBytes+leaseHeader > a.maxTotalBytes {
		return nil, memtable.ErrCOWCapacity
	}
	w, err := a.NativeSemanticAllocator.NewNativeCOWWriter(sourceOwnerBytes)
	a.recordPeak()
	return w, err
}

func (a *w6c5TightCeilingAllocator) AcquireExternal(n uint64) (*memtable.COWExternalLease, error) {
	a.externCalls.Add(1)
	a.lastExternBytes.Store(n)
	if a.forceRejectExtern {
		return nil, memtable.ErrCOWCapacity
	}
	leaseHeader := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
	if a.maxTotalBytes > 0 && a.budget.Stats().TotalBytes+n+leaseHeader > a.maxTotalBytes {
		return nil, memtable.ErrCOWCapacity
	}
	l, err := a.resizeAlloc.AcquireExternal(n)
	a.recordPeak()
	return l, err
}

func (a *w6c5TightCeilingAllocator) AdmitNativeBytes(n uint64) (*memtable.COWExternalLease, error) {
	a.admitCalls.Add(1)
	need := memtable.COWAllocationCharge(n) + memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
	if a.maxTotalBytes > 0 && a.budget.Stats().TotalBytes+need > a.maxTotalBytes {
		return nil, memtable.ErrCOWCapacity
	}
	l, err := a.NativeSemanticAllocator.AdmitNativeBytes(n)
	a.recordPeak()
	return l, err
}

func TestW6C5PrepareNativeMultiPrimaryDeferredBatchDoesNotStarveRootPrepare(t *testing.T) {
	owner, _, cols, budget := w6c5OpenFixture(t, []CollectionMeta{
		{Name: "ta", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "tb", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	})
	initDoc := w6c5MarshalDoc(t, "v", 1)
	if _, err := cols[0].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if _, err := cols[1].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture("ta")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	base := probe.capture.State().(*nativeEngineVersion)
	resizeAlloc := base.allocator.(nativeResizableExternalAllocator)
	colA, _ := base.names.Get("ta")
	colB, _ := base.names.Get("tb")
	updDoc := w6c5MarshalDoc(t, "v", 77)
	changes := []nativeJSONPrimaryChange{
		{collection: colA, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
		{collection: colB, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
	}
	leaseHeader := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))

	// Measure batch reserve size and unbatched peak budget usage on this exact base.
	measureBatch := &w6c5TightCeilingAllocator{
		NativeSemanticAllocator: base.allocator,
		resizeAlloc:             resizeAlloc,
		budget:                  budget,
	}
	before := budget.Stats()
	nBatch, err := prepareNativeCollectionChanges(w6c5ShallowEngine(base, measureBatch), changes, nil, false)
	if err != nil {
		t.Fatalf("measure batch prepare: %v", err)
	}
	batchReserve := measureBatch.lastExternBytes.Load()
	batchPeak := max(measureBatch.peakTotalBytes.Load(), budget.Stats().TotalBytes)
	if err := finishPrivateNative(nBatch.Release()); err != nil {
		t.Fatal(err)
	}
	w6c5AssertBudgetEqual(t, "measure batch", before, budget.Stats())

	measureUnbatched := &w6c5TightCeilingAllocator{
		NativeSemanticAllocator: base.allocator,
		resizeAlloc:             resizeAlloc,
		budget:                  budget,
		forceRejectExtern:       true,
	}
	nUnbatched, err := prepareNativeCollectionChanges(w6c5ShallowEngine(base, measureUnbatched), changes, nil, false)
	if err != nil {
		t.Fatalf("measure unbatched prepare: %v", err)
	}
	unbatchedPeak := max(measureUnbatched.peakTotalBytes.Load(), budget.Stats().TotalBytes)
	if err := finishPrivateNative(nUnbatched.Release()); err != nil {
		t.Fatal(err)
	}
	w6c5AssertBudgetEqual(t, "measure unbatched", before, budget.Stats())

	// Choose a ceiling where:
	// 1. An upfront batch reservation alone WOULD have fit (before + batchReserve + leaseHeader <= ceil),
	// 2. Deferring the batch reservation until after primary root prepare lets roots
	//    succeed without starvation (externCallsBeforeWriter == 0, writerCalls == 2);
	//    if batchPeak > ceil, AcquireExternal falls back to unbatched admission, while
	//    with Wave 7A compact dual batch + SetSmallBatch, batchPeak <= unbatchedPeak
	//    so the deferred batch itself fits directly under ceil.
	ceil := unbatchedPeak + 512
	if before.TotalBytes+batchReserve+leaseHeader > ceil {
		t.Fatalf("expected upfront batch reserve (%d) to fit under ceil (%d) from baseline (%d)",
			batchReserve+leaseHeader, ceil, before.TotalBytes)
	}

	tight := &w6c5TightCeilingAllocator{
		NativeSemanticAllocator: base.allocator,
		resizeAlloc:             resizeAlloc,
		budget:                  budget,
		maxTotalBytes:           ceil,
	}
	before = budget.Stats()
	next, err := prepareNativeCollectionChanges(w6c5ShallowEngine(base, tight), changes, nil, false)
	if err != nil {
		if next != nil {
			_ = finishPrivateNative(next.Release())
		}
		t.Fatalf("deferred-batch tight-budget prepare failed: %v", err)
	}
	if tight.writerCalls.Load() != 2 {
		t.Fatalf("writerCalls=%d want 2 (roots must not be prepared twice)", tight.writerCalls.Load())
	}
	if tight.externCallsBeforeWriter.Load() != 0 {
		t.Fatalf("externCallsBeforeWriter=%d want 0 (batch reservation must not be held during root prepare)", tight.externCallsBeforeWriter.Load())
	}
	if tight.externCalls.Load() != 1 {
		t.Fatalf("externCalls=%d want 1", tight.externCalls.Load())
	}
	if batchPeak > ceil && tight.admitCalls.Load() == 0 {
		t.Fatal("expected unbatched fallback AdmitNativeBytes calls when deferred batch AcquireExternal exceeded ceil")
	}
	for _, name := range []string{"ta", "tb"} {
		gotCol, ok := next.names.Get(name)
		if !ok {
			t.Fatalf("missing %s in next.names", name)
		}
		dom, ok := gotCol.domains.Get("primary")
		if !ok || dom == nil {
			t.Fatalf("missing primary domain on %s", name)
		}
		row, ok := dom.pending.Get([]byte("k0"))
		if !ok || string(row.Value) != string(updDoc) {
			t.Fatalf("unexpected doc on %s", name)
		}
	}
	if err := finishPrivateNative(next.Release()); err != nil {
		t.Fatal(err)
	}
	w6c5AssertBudgetEqual(t, "deferred-batch tight ceiling", before, budget.Stats())

	// Also verify that if primary root #2 fails with ErrCOWCapacity, root #1 is
	// cleanly released and drained with zero batch/map admissions and zero leak.
	failRoot2 := &w6c5TightCeilingAllocator{
		NativeSemanticAllocator: base.allocator,
		resizeAlloc:             resizeAlloc,
		budget:                  budget,
		failWriterAt:            2,
	}
	before = budget.Stats()
	badNext, err := prepareNativeCollectionChanges(w6c5ShallowEngine(base, failRoot2), changes, nil, false)
	if !errors.Is(err, memtable.ErrCOWCapacity) {
		if badNext != nil {
			_ = finishPrivateNative(badNext.Release())
		}
		t.Fatalf("failWriterAt=2 err=%v want ErrCOWCapacity", err)
	}
	if badNext != nil {
		_ = finishPrivateNative(badNext.Release())
		t.Fatal("expected nil next when root #2 fails before engine preparation")
	}
	if failRoot2.externCalls.Load() != 0 || failRoot2.admitCalls.Load() != 0 {
		t.Fatalf("expected 0 extern/admit calls on root #2 failure, got extern=%d admit=%d",
			failRoot2.externCalls.Load(), failRoot2.admitCalls.Load())
	}
	w6c5AssertBudgetEqual(t, "root #2 failure unwind", before, budget.Stats())
}

func TestW6C5PrepareNativeMultiPrimaryEmptyPendingSkipsBatchUnderTightBudget(t *testing.T) {
	owner, _, cols, budget := w6c5OpenFixture(t, []CollectionMeta{
		{Name: "e0", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "e1", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "e2", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	})
	initDoc := w6c5MarshalDoc(t, "v", 1)
	for _, c := range cols {
		if _, err := c.Insert([]byte("k0"), initDoc); err != nil {
			t.Fatal(err)
		}
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture("e0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	base := probe.capture.State().(*nativeEngineVersion)
	if base.collections.Len() != 3 || base.pending.Len() != 0 {
		t.Fatalf("expected 3 collections and empty pending post-checkpoint, got collections=%d pending=%d",
			base.collections.Len(), base.pending.Len())
	}
	resizeAlloc := base.allocator.(nativeResizableExternalAllocator)
	c0, _ := base.names.Get("e0")
	c1, _ := base.names.Get("e1")
	updDoc := w6c5MarshalDoc(t, "v", 88)
	changes := []nativeJSONPrimaryChange{
		{collection: c0, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
		{collection: c1, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
	}

	// Measure exact unbatched peak budget when updating 2 of 3 collections with
	// an empty pending directory (where the first pending insertion requires a builder).
	measure := &w6c5TightCeilingAllocator{
		NativeSemanticAllocator: base.allocator,
		resizeAlloc:             resizeAlloc,
		budget:                  budget,
	}
	before := budget.Stats()
	nMeasure, err := prepareNativeCollectionChanges(w6c5ShallowEngine(base, measure), changes, nil, false)
	if err != nil {
		t.Fatalf("measure 2-of-3 empty pending failed: %v", err)
	}
	unbatchedPeak := max(measure.peakTotalBytes.Load(), budget.Stats().TotalBytes)
	if err := finishPrivateNative(nMeasure.Release()); err != nil {
		t.Fatal(err)
	}
	w6c5AssertBudgetEqual(t, "measure 2-of-3 empty pending", before, budget.Stats())

	// Under a tight ceiling just above unbatched peak, an upfront batch reserve
	// (~7 KiB) would have fit alone yet pushed the subsequent empty-pending
	// builder (~16.8 KiB) over the ceiling. Skipping batch admission up front
	// lets preparation succeed cleanly with zero COW leak.
	ceil := unbatchedPeak + 512
	tight := &w6c5TightCeilingAllocator{
		NativeSemanticAllocator: base.allocator,
		resizeAlloc:             resizeAlloc,
		budget:                  budget,
		maxTotalBytes:           ceil,
	}
	before = budget.Stats()
	next, err := prepareNativeCollectionChanges(w6c5ShallowEngine(base, tight), changes, nil, false)
	if err != nil {
		if next != nil {
			_ = finishPrivateNative(next.Release())
		}
		t.Fatalf("2-of-3 empty-pending tight-budget prepare failed: %v", err)
	}
	if tight.externCalls.Load() != 0 {
		t.Fatalf("externCalls=%d want 0 (empty pending requires builder, so batch reservation must be skipped)", tight.externCalls.Load())
	}
	if tight.writerCalls.Load() != 2 || tight.admitCalls.Load() == 0 {
		t.Fatalf("expected 2 writers and unbatched admit calls, got writers=%d admits=%d",
			tight.writerCalls.Load(), tight.admitCalls.Load())
	}
	if next.collections.Len() != 3 || next.pending.Len() != 2 || next.pending == next.collections {
		t.Fatalf("unexpected 2-of-3 result: collections=%d pending=%d shared=%t",
			next.collections.Len(), next.pending.Len(), next.pending == next.collections)
	}
	for _, name := range []string{"e0", "e1"} {
		gotCol, ok := next.names.Get(name)
		if !ok {
			t.Fatalf("missing %s", name)
		}
		dom, ok := gotCol.domains.Get("primary")
		if !ok || dom == nil {
			t.Fatalf("missing primary domain on %s", name)
		}
		row, ok := dom.pending.Get([]byte("k0"))
		if !ok || string(row.Value) != string(updDoc) {
			t.Fatalf("unexpected doc on %s", name)
		}
	}
	if err := finishPrivateNative(next.Release()); err != nil {
		t.Fatal(err)
	}
	w6c5AssertBudgetEqual(t, "2-of-3 empty-pending tight ceiling", before, budget.Stats())
}

func TestW6C5PrepareNativeMultiPrimaryWarmBaseFailedAdmissionZeroHistoryLeak(t *testing.T) {
	owner, _, cols, budget := w6c5OpenFixture(t, []CollectionMeta{
		{Name: "wa", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "wb", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	})
	initDoc := w6c5MarshalDoc(t, "v", 1)
	if _, err := cols[0].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if _, err := cols[1].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture("wa")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	coldBase := probe.capture.State().(*nativeEngineVersion)
	coldA, _ := coldBase.names.Get("wa")
	coldB, _ := coldBase.names.Get("wb")

	// Build a warm live pending base (both collections have active pending COWRoots)
	// on top of the quiet checkpointed base so HistoryBytes/TotalBytes are exact.
	seedDoc := w6c5MarshalDoc(t, "v", 10)
	warmBase, err := prepareNativeCollectionChanges(coldBase, []nativeJSONPrimaryChange{
		{collection: coldA, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: seedDoc, Flags: node.FlagInline}}},
		{collection: coldB, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: seedDoc, Flags: node.FlagInline}}},
	}, nil, false)
	if err != nil {
		t.Fatalf("prepare warmBase failed: %v", err)
	}
	defer func() {
		if err := finishPrivateNative(warmBase.Release()); err != nil {
			t.Error(err)
		}
	}()
	warmA, _ := warmBase.names.Get("wa")
	warmB, _ := warmBase.names.Get("wb")
	domA, _ := warmA.domains.Get("primary")
	domB, _ := warmB.domains.Get("primary")
	if domA == nil || domA.pending == nil || domB == nil || domB.pending == nil {
		t.Fatal("expected live pending COWRoots on warmBase")
	}

	updDoc := w6c5MarshalDoc(t, "v", 99)
	changes := []nativeJSONPrimaryChange{
		{collection: warmA, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
		{collection: warmB, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
	}

	// Measure how many structural/map AdmitNativeBytes calls occur on unbatched prepare.
	measureAlloc := &w6c5CountingFailAllocator{NativeSemanticAllocator: warmBase.allocator}
	nMeasure, err := prepareNativeCollectionChanges(w6c5ShallowEngine(warmBase, measureAlloc), changes, nil, false)
	if err != nil {
		t.Fatalf("measure warm prepare: %v", err)
	}
	if err := finishPrivateNative(nMeasure.Release()); err != nil {
		t.Fatal(err)
	}
	totalAdmits := measureAlloc.calls.Load()
	if totalAdmits < 8 {
		t.Fatalf("expected >= 8 AdmitNativeBytes calls on unbatched warm prepare, got %d", totalAdmits)
	}

	// 1. Repeatedly fail EVERY structural/map admission site on the warm live base.
	//    HistoryBytes and TotalBytes must return byte-for-byte to pre-attempt values
	//    immediately after cleanup (zero leak across repeated failures).
	for failAt := int64(1); failAt <= totalAdmits; failAt++ {
		before := budget.Stats()
		for repeat := 0; repeat < 3; repeat++ {
			failAlloc := &w6c5CountingFailAllocator{NativeSemanticAllocator: warmBase.allocator, failAt: failAt}
			next, err := prepareNativeCollectionChanges(w6c5ShallowEngine(warmBase, failAlloc), changes, nil, false)
			if !errors.Is(err, memtable.ErrCOWCapacity) {
				if next != nil {
					_ = finishPrivateNative(next.Release())
				}
				t.Fatalf("warm failAt=%d/%d repeat=%d err=%v want ErrCOWCapacity", failAt, totalAdmits, repeat, err)
			}
			if next != nil {
				if ferr := finishPrivateNative(next.Release()); ferr != nil {
					t.Fatalf("warm failAt=%d/%d repeat=%d finishPrivateNative: %v", failAt, totalAdmits, repeat, ferr)
				}
			}
			w6c5AssertNoLiveBudgetLeak(t, fmt.Sprintf("warm failAt=%d/%d repeat=%d", failAt, totalAdmits, repeat), &before, budget.Stats())
		}
	}

	// 2. Direct prepareNativeDomainUpdateObservedWithAdmit on warm live base:
	//    failing domain-state admission must not leak HistoryBytes or TotalBytes.
	before := budget.Stats()
	for repeat := 0; repeat < 3; repeat++ {
		failAlloc := &w6c5CountingFailAllocator{NativeSemanticAllocator: warmBase.allocator, failAt: 1}
		badDom, err := prepareNativeDomainUpdateObservedWithAdmit(
			domA, "primary", domA.baseRoot, domA.interpretation, domA.storagePolicy,
			[]memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}},
			failAlloc, nil, false, false, nil,
		)
		if !errors.Is(err, memtable.ErrCOWCapacity) || badDom != nil {
			t.Fatalf("direct warm domain fail repeat=%d got dom=%v err=%v", repeat, badDom, err)
		}
		w6c5AssertNoLiveBudgetLeak(t, fmt.Sprintf("direct warm domain fail repeat=%d", repeat), &before, budget.Stats())
	}

	// 3. Mixed warm + cold 2-collection batch where the cold root fails:
	//    warm root must not be published before cold root succeeds, so no
	//    COW budget counters increase over baseline.
	mixedBase, err := prepareNativeCollectionChanges(coldBase, []nativeJSONPrimaryChange{
		{collection: coldA, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: seedDoc, Flags: node.FlagInline}}},
	}, nil, false)
	if err != nil {
		t.Fatalf("prepare mixedBase: %v", err)
	}
	defer func() {
		if err := finishPrivateNative(mixedBase.Release()); err != nil {
			t.Error(err)
		}
	}()
	mixA, _ := mixedBase.names.Get("wa") // warm pending root
	mixB, _ := mixedBase.names.Get("wb") // cold (nil pending root)
	failCold := &w6c5TightCeilingAllocator{
		NativeSemanticAllocator: mixedBase.allocator,
		resizeAlloc:             mixedBase.allocator.(nativeResizableExternalAllocator),
		budget:                  budget,
		forceRejectExtern:       true,
		failWriterAt:            1,
	}
	before = budget.Stats()
	badMixed, err := prepareNativeCollectionChanges(w6c5ShallowEngine(mixedBase, failCold), []nativeJSONPrimaryChange{
		{collection: mixA, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
		{collection: mixB, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
	}, nil, false)
	if !errors.Is(err, memtable.ErrCOWCapacity) {
		if badMixed != nil {
			_ = finishPrivateNative(badMixed.Release())
		}
		t.Fatalf("mixed warm+cold failCold err=%v want ErrCOWCapacity", err)
	}
	if badMixed != nil {
		if ferr := finishPrivateNative(badMixed.Release()); ferr != nil {
			t.Fatal(ferr)
		}
	}
	w6c5AssertNoLiveBudgetLeak(t, "mixed warm+cold failCold", &before, budget.Stats())
}

func TestW6C5PrepareNativeMultiPrimaryColdRootsShedTemporarySequentially(t *testing.T) {
	owner, _, cols, _ := w6c5OpenFixture(t, []CollectionMeta{
		{Name: "ca", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "cb", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	})
	initDoc := w6c5MarshalDoc(t, "v", 1)
	if _, err := cols[0].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if _, err := cols[1].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture("ca")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	base := probe.capture.State().(*nativeEngineVersion)
	colA, _ := base.names.Get("ca")
	colB, _ := base.names.Get("cb")

	// Build two cold-root mutation batches whose per-root staging charge
	// (History + Temporary) is large enough (~50 KiB each) that sequential
	// cold Publish (shedding Temporary + ReservedBytes before root #2) fits
	// inside MaxInFlightBytes, whereas holding both cold COWPrepareds
	// simultaneously would exceed MaxInFlightBytes.
	const numRows = 256
	payload := make([]byte, 128)
	for i := range payload {
		payload[i] = 'a'
	}
	makeMuts := func(prefix string) []memtable.COWMutation {
		muts := make([]memtable.COWMutation, numRows)
		for i := 0; i < numRows; i++ {
			muts[i] = memtable.COWMutation{
				Key:   []byte(fmt.Sprintf("%s-%04d", prefix, i)),
				Value: payload,
				Flags: node.FlagInline,
			}
		}
		return muts
	}
	mutsA := makeMuts("a")
	mutsB := makeMuts("b")

	// Measure one cold root's exact COWCharge via a probe COWBudget.
	probeLimits := memtable.DefaultCOWLimits()
	probeBudget, err := memtable.NewCOWBudget(probeLimits)
	if err != nil {
		t.Fatal(err)
	}
	pw, err := probeBudget.NewNativeCOWWriter(nativePendingSourceCharge())
	if err != nil {
		probeBudget.Close()
		t.Fatal(err)
	}
	singleCharge, err := pw.Estimate(mutsA, memtable.COWPrepareOptions{})
	pwRet := pw.Close()
	pwRet.Drain()
	probeBudget.Close()
	if err != nil {
		t.Fatal(err)
	}
	singleTotal := singleCharge.Total()
	if singleTotal < 32<<10 {
		t.Fatalf("expected substantial single-root staging charge, got %+v", singleCharge)
	}

	// Set MaxInFlightBytes so 1 cold root + structural allocations fit cleanly,
	// while 2 overlapping unpublished cold roots (2 * singleTotal) cannot fit.
	tightLimits := memtable.DefaultCOWLimits()
	tightLimits.MaxInFlightBytes = singleTotal + (16 << 10)
	if tightLimits.MaxInFlightBytes >= 2*singleTotal {
		t.Fatalf("test setup error: MaxInFlightBytes (%d) must be < 2*singleTotal (%d)",
			tightLimits.MaxInFlightBytes, 2*singleTotal)
	}
	tightBudget, err := memtable.NewCOWBudget(tightLimits)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		tightBudget.Close()
		stats := tightBudget.Stats()
		if stats.TotalBytes != 0 || stats.ExternalLeases != 0 || stats.Generations != 0 {
			t.Errorf("tightBudget leaked: %+v", stats)
		}
	}()

	tightBase := w6c5ShallowEngine(base, tightBudget)
	before := tightBudget.Stats()
	next, err := prepareNativeCollectionChanges(tightBase, []nativeJSONPrimaryChange{
		{collection: colA, entries: mutsA},
		{collection: colB, entries: mutsB},
	}, nil, false)
	if err != nil {
		if next != nil {
			_ = finishPrivateNative(next.Release())
		}
		t.Fatalf("sequential cold-root prepare under tight MaxInFlightBytes (%d, singleTotal=%d) failed: %v",
			tightLimits.MaxInFlightBytes, singleTotal, err)
	}
	if err := finishPrivateNative(next.Release()); err != nil {
		t.Fatal(err)
	}
	w6c5AssertBudgetEqual(t, "sequential cold-root tight MaxInFlightBytes", before, tightBudget.Stats())
}

func TestW6C5PrepareNativeMultiPrimaryWarmSecondRootFailureZeroHistoryLeak(t *testing.T) {
	owner, _, cols, _ := w6c5OpenFixture(t, []CollectionMeta{
		{Name: "w1", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "w2", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	})
	initDoc := w6c5MarshalDoc(t, "v", 1)
	if _, err := cols[0].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if _, err := cols[1].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture("w1")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	coldBase := probe.capture.State().(*nativeEngineVersion)
	coldA, _ := coldBase.names.Get("w1")
	coldB, _ := coldBase.names.Get("w2")

	// Use an isolated COWBudget with tight MaxGenerationBytes so warm root #1
	// stages cleanly while warm root #2 fails with ErrCOWCapacity.
	limits := memtable.DefaultCOWLimits()
	limits.MaxGenerationBytes = 64 << 10
	limits.MaxInFlightBytes = 128 << 10
	limits.MaxTotalBytes = 512 << 10
	limits.MaxRetiredBytes = 512 << 10
	budget, err := memtable.NewCOWBudget(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		budget.Close()
		stats := budget.Stats()
		if stats.TotalBytes != 0 || stats.HistoryBytes != 0 || stats.ExternalLeases != 0 || stats.Generations != 0 {
			t.Errorf("isolated warm budget leaked: %+v", stats)
		}
	}()

	seedDoc := w6c5MarshalDoc(t, "v", 2)
	warmBase, err := prepareNativeCollectionChanges(w6c5ShallowEngine(coldBase, budget), []nativeJSONPrimaryChange{
		{collection: coldA, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: seedDoc, Flags: node.FlagInline}}},
		{collection: coldB, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: seedDoc, Flags: node.FlagInline}}},
	}, nil, false)
	if err != nil {
		t.Fatalf("prepare warmBase failed: %v", err)
	}
	defer func() {
		if err := finishPrivateNative(warmBase.Release()); err != nil {
			t.Error(err)
		}
	}()
	warmA, _ := warmBase.names.Get("w1")
	warmB, _ := warmBase.names.Get("w2")
	domA, _ := warmA.domains.Get("primary")
	domB, _ := warmB.domains.Get("primary")
	if domA == nil || domA.pending == nil || domB == nil || domB.pending == nil {
		t.Fatal("expected live warm pending COWRoots on warmBase")
	}

	smallUpd := w6c5MarshalDoc(t, "v", 9)
	oversizedVal := make([]byte, 80<<10) // exceeds MaxGenerationBytes (64 KiB)
	before := budget.Stats()
	for attempt := 0; attempt < 5; attempt++ {
		next, err := prepareNativeCollectionChanges(warmBase, []nativeJSONPrimaryChange{
			{collection: warmA, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: smallUpd, Flags: node.FlagInline}}},
			{collection: warmB, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: oversizedVal, Flags: node.FlagInline}}},
		}, nil, false)
		if !errors.Is(err, memtable.ErrCOWCapacity) {
			if next != nil {
				_ = finishPrivateNative(next.Release())
			}
			t.Fatalf("attempt=%d err=%v want ErrCOWCapacity", attempt, err)
		}
		if next != nil {
			if ferr := finishPrivateNative(next.Release()); ferr != nil {
				t.Fatalf("attempt=%d finishPrivateNative: %v", attempt, ferr)
			}
		}
		after := budget.Stats()
		if after.HistoryBytes != before.HistoryBytes ||
			after.TotalBytes != before.TotalBytes ||
			after.ReservedBytes != before.ReservedBytes ||
			after.ExternalBytes != before.ExternalBytes ||
			after.ExternalLeases != before.ExternalLeases {
			t.Fatalf("attempt=%d warm root #2 failure leaked HistoryBytes/TotalBytes: before=%+v after=%+v",
				attempt, before, after)
		}
	}
}

func TestW6C5PrepareNativeMultiPrimaryTwoWarmRootsFitUnderTightMaxInFlight(t *testing.T) {
	owner, _, cols, _ := w6c5OpenFixture(t, []CollectionMeta{
		{Name: "if1", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "if2", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	})
	initDoc := w6c5MarshalDoc(t, "v", 1)
	if _, err := cols[0].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if _, err := cols[1].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture("if1")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	coldBase := probe.capture.State().(*nativeEngineVersion)
	coldA, _ := coldBase.names.Get("if1")
	coldB, _ := coldBase.names.Get("if2")

	// Build two warm-root mutation batches (~45 KiB each) so each individual
	// warm root fits MaxInFlightBytes, their combined retained bytes fit
	// MaxTotalBytes/MaxGenerationBytes, while 2 * singleTotal exceeds MaxInFlightBytes.
	const numRows = 256
	payload := make([]byte, 128)
	for i := range payload {
		payload[i] = 'w'
	}
	makeMuts := func(prefix string) []memtable.COWMutation {
		muts := make([]memtable.COWMutation, numRows)
		for i := 0; i < numRows; i++ {
			muts[i] = memtable.COWMutation{
				Key:   []byte(fmt.Sprintf("%s-%04d", prefix, i)),
				Value: payload,
				Flags: node.FlagInline,
			}
		}
		return muts
	}
	mutsA := makeMuts("wa")
	mutsB := makeMuts("wb")

	// Measure one warm root's staging charge via an unconstrained probe budget.
	probeBudget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	pw, err := probeBudget.NewNativeCOWWriter(nativePendingSourceCharge())
	if err != nil {
		probeBudget.Close()
		t.Fatal(err)
	}
	singleCharge, err := pw.Estimate(mutsA, memtable.COWPrepareOptions{})
	pwRet := pw.Close()
	pwRet.Drain()
	probeBudget.Close()
	if err != nil {
		t.Fatal(err)
	}
	singleTotal := singleCharge.Total()
	if singleTotal < 32<<10 {
		t.Fatalf("expected substantial warm root charge, got %+v", singleCharge)
	}

	// Set MaxInFlightBytes strictly between singleTotal and 2*singleTotal while
	// MaxTotalBytes and MaxGenerationBytes comfortably hold both warm roots.
	limits := memtable.DefaultCOWLimits()
	limits.MaxInFlightBytes = singleTotal + (16 << 10)
	if limits.MaxInFlightBytes >= 2*singleTotal {
		t.Fatalf("test setup error: MaxInFlightBytes (%d) must be < 2*singleTotal (%d)",
			limits.MaxInFlightBytes, 2*singleTotal)
	}
	limits.MaxGenerationBytes = 4 * singleTotal
	limits.MaxTotalBytes = 16 * singleTotal
	limits.MaxRetiredBytes = 16 * singleTotal
	budget, err := memtable.NewCOWBudget(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		budget.Close()
		stats := budget.Stats()
		if stats.TotalBytes != 0 || stats.HistoryBytes != 0 || stats.ReservedBytes != 0 || stats.ExternalLeases != 0 || stats.Generations != 0 {
			t.Errorf("tight MaxInFlight warm budget leaked: %+v", stats)
		}
	}()

	seedDoc := w6c5MarshalDoc(t, "v", 2)
	warmBase, err := prepareNativeCollectionChanges(w6c5ShallowEngine(coldBase, budget), []nativeJSONPrimaryChange{
		{collection: coldA, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: seedDoc, Flags: node.FlagInline}}},
		{collection: coldB, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: seedDoc, Flags: node.FlagInline}}},
	}, nil, false)
	if err != nil {
		t.Fatalf("prepare warmBase failed: %v", err)
	}
	defer func() {
		if err := finishPrivateNative(warmBase.Release()); err != nil {
			t.Error(err)
		}
	}()
	warmA, _ := warmBase.names.Get("if1")
	warmB, _ := warmBase.names.Get("if2")

	next, err := prepareNativeCollectionChanges(warmBase, []nativeJSONPrimaryChange{
		{collection: warmA, entries: mutsA},
		{collection: warmB, entries: mutsB},
	}, nil, false)
	if err != nil {
		if next != nil {
			_ = finishPrivateNative(next.Release())
		}
		t.Fatalf("two warm roots under tight MaxInFlightBytes (%d, singleTotal=%d) failed: %v",
			limits.MaxInFlightBytes, singleTotal, err)
	}
	gotA, _ := next.names.Get("if1")
	gotB, _ := next.names.Get("if2")
	domA, _ := gotA.domains.Get("primary")
	domB, _ := gotB.domains.Get("primary")
	if _, ok := domA.pending.Get(mutsA[numRows-1].Key); !ok {
		t.Fatal("missing updated key on warm root A")
	}
	if _, ok := domB.pending.Get(mutsB[numRows-1].Key); !ok {
		t.Fatal("missing updated key on warm root B")
	}
	if err := finishPrivateNative(next.Release()); err != nil {
		t.Fatal(err)
	}
}

func TestW6C5PrepareNativeMultiPrimaryPartialRetirementRefundsImmediately(t *testing.T) {
	owner, _, cols, budget := w6c5OpenFixture(t, []CollectionMeta{
		{Name: "acct", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "xfer", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	})
	initDoc := w6c5MarshalDoc(t, "v", 1)
	if _, err := cols[0].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if _, err := cols[1].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture("acct")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	base := probe.capture.State().(*nativeEngineVersion)
	colA0, _ := base.names.Get("acct")
	colB0, _ := base.names.Get("xfer")

	baseline := budget.Stats()
	docSeed := w6c5MarshalDoc(t, "v", 5)
	seed, err := prepareNativeCollectionChanges(base, []nativeJSONPrimaryChange{
		{collection: colA0, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: docSeed, Flags: node.FlagInline}}},
		{collection: colB0, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: docSeed, Flags: node.FlagInline}}},
	}, nil, false)
	if err != nil {
		t.Fatalf("prepare seed failed: %v", err)
	}
	seedReleased := false
	defer func() {
		if !seedReleased && seed != nil {
			_ = finishPrivateNative(seed.Release())
		}
	}()
	colASeed, _ := seed.names.Get("acct")
	colBSeed, _ := seed.names.Get("xfer")

	// With both collections already having pending COWRoots, next1 opens no new
	// COWWriter sources, so ExternalBytes reflects the batch lease alone.
	before := budget.Stats()
	docA1 := w6c5MarshalDoc(t, "v", 10)
	docB1 := w6c5MarshalDoc(t, "v", 20)
	next1, err := prepareNativeCollectionChanges(seed, []nativeJSONPrimaryChange{
		{collection: colASeed, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: docA1, Flags: node.FlagInline}}},
		{collection: colBSeed, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: docB1, Flags: node.FlagInline}}},
	}, nil, false)
	if err != nil {
		t.Fatalf("prepare next1 failed: %v", err)
	}
	next1Released := false
	defer func() {
		if !next1Released && next1 != nil {
			_ = finishPrivateNative(next1.Release())
		}
	}()
	engineSlice, ok := next1.refund.lease.(*nativeDualPrimaryLeaseSlice)
	if !ok || engineSlice == nil || engineSlice.parent == nil {
		t.Fatalf("expected next1.refund.lease to be *nativeDualPrimaryLeaseSlice, got %T", next1.refund.lease)
	}
	batch := engineSlice.parent
	leaseHeaderCharge := uint64(0)
	batch.mu.Lock()
	if batch.lease != &batch.leaseStorage {
		leaseHeaderCharge = memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
	}

	// 1. Unused map reserve and temporary intermediate map copies must already
	//    be shrunk before prepareNativeCollectionChanges returns.
	if batch.preparing || batch.structRemaining != 0 || batch.mapRemaining != 0 {
		batch.mu.Unlock()
		t.Fatalf("batch still holds unassigned reserve after prepare: preparing=%t structRem=%d mapRem=%d",
			batch.preparing, batch.structRemaining, batch.mapRemaining)
	}
	if batch.liveBytes != batch.admittedBytes {
		batch.mu.Unlock()
		t.Fatalf("batch lease was not shrunk to liveBytes: live=%d admitted=%d", batch.liveBytes, batch.admittedBytes)
	}
	liveAfterNext1 := batch.liveBytes
	// Compute exact bytes owned by next1 engine + retired maps + A (everything except B + batch header).
	batchCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeDualPrimaryBatchLease{})))
	liveBExpected := batchCharge + batch.colSlices[1].charge + batch.domainSlices[1].charge + batch.mapSlices[1].charge
	retiredExpected := liveAfterNext1 - liveBExpected
	if retiredExpected == 0 {
		batch.mu.Unlock()
		t.Fatal("expected non-zero retired bytes for engine + A + engine maps")
	}
	batch.mu.Unlock()

	afterNext1 := budget.Stats()
	wantAfterNext1 := liveAfterNext1 + leaseHeaderCharge
	if got := afterNext1.ExternalBytes - before.ExternalBytes; got != wantAfterNext1 {
		t.Fatalf("afterNext1 ExternalBytes delta=%d want %d (liveBytes=%d + leaseHeader=%d)",
			got, wantAfterNext1, liveAfterNext1, leaseHeaderCharge)
	}

	// 2. Replace A in next2 while B from next1 remains live and shared in next2.
	colA1, ok := next1.names.Get("acct")
	if !ok {
		t.Fatal("missing acct in next1")
	}
	colB1, ok := next1.names.Get("xfer")
	if !ok {
		t.Fatal("missing xfer in next1")
	}
	docA2 := w6c5MarshalDoc(t, "v", 30)
	next2, err := prepareNativeCollectionChanges(next1, []nativeJSONPrimaryChange{
		{collection: colA1, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: docA2, Flags: node.FlagInline}}},
	}, nil, false)
	if err != nil {
		t.Fatalf("prepare next2 failed: %v", err)
	}
	next2Released := false
	defer func() {
		if !next2Released && next2 != nil {
			_ = finishPrivateNative(next2.Release())
		}
	}()
	colB2, ok := next2.names.Get("xfer")
	if !ok || colB2 != colB1 {
		t.Fatal("expected next2 to retain B from next1")
	}

	beforeRetireNext1 := budget.Stats()
	next1Released = true
	if err := finishPrivateNative(next1.Release()); err != nil {
		t.Fatalf("finishPrivateNative(next1) failed: %v", err)
	}
	afterRetireNext1 := budget.Stats()

	// Verify A's collection, A's domain, A's domain map, next1's engine holder,
	// and next1's names/collections maps were all refunded immediately while B stays live.
	batch.mu.Lock()
	gotRefs := batch.refs
	gotLive := batch.liveBytes
	gotAdmitted := batch.admittedBytes
	batch.mu.Unlock()
	if gotRefs != 3 {
		t.Fatalf("batch.refs after retiring next1+A while B live = %d, want 3 (colB, domB, colB.domains)", gotRefs)
	}
	if gotLive != liveBExpected || gotAdmitted != liveBExpected {
		t.Fatalf("batch live/admitted=%d/%d want %d", gotLive, gotAdmitted, liveBExpected)
	}
	extDrop := beforeRetireNext1.ExternalBytes - afterRetireNext1.ExternalBytes
	if extDrop != retiredExpected {
		t.Fatalf("ExternalBytes drop on retiring next1+A while B stays live = %d, want exact %d (before=%d after=%d)",
			extDrop, retiredExpected, beforeRetireNext1.ExternalBytes, afterRetireNext1.ExternalBytes)
	}

	// Verify B is still readable in next2.
	domB2, ok := colB2.domains.Get("primary")
	if !ok || domB2 == nil {
		t.Fatal("missing primary domain on live B in next2")
	}
	rowB, ok := domB2.pending.Get([]byte("k0"))
	if !ok || string(rowB.Value) != string(docB1) {
		t.Fatal("live B document corrupted after retiring next1+A")
	}

	// 3. Retire next2 and seed (releasing B too) and verify exact return to baseline.
	next2Released = true
	if err := finishPrivateNative(next2.Release()); err != nil {
		t.Fatalf("finishPrivateNative(next2) failed: %v", err)
	}
	batch.mu.Lock()
	if batch.refs != 0 || batch.lease != nil {
		batch.mu.Unlock()
		t.Fatalf("batch not fully closed after releasing B: refs=%d lease=%v", batch.refs, batch.lease)
	}
	batch.mu.Unlock()

	seedReleased = true
	if err := finishPrivateNative(seed.Release()); err != nil {
		t.Fatalf("finishPrivateNative(seed) failed: %v", err)
	}

	afterAll := budget.Stats()
	if afterAll.TotalBytes != baseline.TotalBytes ||
		afterAll.ReservedBytes != baseline.ReservedBytes ||
		afterAll.ExternalBytes != baseline.ExternalBytes ||
		afterAll.ExternalLeases != baseline.ExternalLeases ||
		afterAll.Sources != baseline.Sources ||
		afterAll.Generations != baseline.Generations {
		t.Fatalf("budget did not return cleanly to baseline: before=%+v after=%+v", baseline, afterAll)
	}
}

func TestW6C5PrepareNativeMultiPrimaryConcurrentPartialRetirementRace(t *testing.T) {
	owner, _, cols, budget := w6c5OpenFixture(t, []CollectionMeta{
		{Name: "pa", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "pb", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	})
	initDoc := w6c5MarshalDoc(t, "v", 1)
	if _, err := cols[0].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if _, err := cols[1].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probe, err := cols[0].nativeJSON.Capture("pa")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	base := probe.capture.State().(*nativeEngineVersion)
	colA0, _ := base.names.Get("pa")
	colB0, _ := base.names.Get("pb")
	doc1 := w6c5MarshalDoc(t, "v", 2)
	doc2 := w6c5MarshalDoc(t, "v", 3)

	before := budget.Stats()
	for iter := 0; iter < 100; iter++ {
		next1, err := prepareNativeCollectionChanges(base, []nativeJSONPrimaryChange{
			{collection: colA0, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: doc1, Flags: node.FlagInline}}},
			{collection: colB0, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: doc1, Flags: node.FlagInline}}},
		}, nil, false)
		if err != nil {
			t.Fatalf("iter=%d prepare next1: %v", iter, err)
		}
		colA1, _ := next1.names.Get("pa")
		next2, err := prepareNativeCollectionChanges(next1, []nativeJSONPrimaryChange{
			{collection: colA1, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: doc2, Flags: node.FlagInline}}},
		}, nil, false)
		if err != nil {
			_ = finishPrivateNative(next1.Release())
			t.Fatalf("iter=%d prepare next2: %v", iter, err)
		}

		// Concurrently retire next1 (engine + A) and next2 (B) from separate goroutines.
		var wg sync.WaitGroup
		wg.Add(2)
		var err1, err2 error
		go func() {
			defer wg.Done()
			err1 = finishPrivateNative(next1.Release())
		}()
		go func() {
			defer wg.Done()
			err2 = finishPrivateNative(next2.Release())
		}()
		wg.Wait()
		if err1 != nil || err2 != nil {
			t.Fatalf("iter=%d concurrent retire failed: err1=%v err2=%v", iter, err1, err2)
		}
	}
	w6c5AssertBudgetEqual(t, "concurrent partial retirement race", before, budget.Stats())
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
		// With SetSmallBatch, names + collections drop from 8 admits to 2 (1 engine + 4*3 per-col + 2 engine maps = 15).
		w6c5AssertUnwindAtEveryAdmit(t, base, budget, changes, 15)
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

func TestW6C5PrepareNativeDomainColdRootShedsPeakBeforeMetadataAdmit(t *testing.T) {
	entries := []memtable.COWMutation{
		{Key: []byte("k0"), Value: w6c5MarshalDoc(t, "n", 1), Flags: node.FlagInline},
	}
	domainName := "primary"
	metaCharge := nativeDomainStateCharge(domainName)

	// 1. Measure cold root peak vs retained footprint on a probe budget.
	probeBudget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	probeBefore := probeBudget.Stats()
	probeRoot, err := prepareNativeDomainRoot(nil, domainName, 0, 1, backenddb.OrderedRootStoragePolicy(0), entries, probeBudget, false, false, nil)
	if err != nil {
		t.Fatalf("probe prepareNativeDomainRoot failed: %v", err)
	}
	probeAfter := probeBudget.Stats()
	coldRetained := probeAfter.TotalBytes - probeBefore.TotalBytes
	coldPeak := probeAfter.PeakBytes - probeBefore.TotalBytes
	rret := probeRoot.Release()
	rret.Drain()
	probeBudget.Close()
	if coldPeak <= coldRetained {
		t.Fatalf("expected cold root peak (%d) > retained (%d)", coldPeak, coldRetained)
	}
	// Ensure metaCharge fits in the freed temporary margin (coldPeak - coldRetained)
	// so coldPeak + metaCharge > MaxTotalBytes while coldPeak <= MaxTotalBytes and
	// coldRetained + metaCharge <= MaxTotalBytes.
	if coldPeak-coldRetained <= metaCharge {
		t.Fatalf("test setup invariant: coldPeak-coldRetained=%d must exceed metaCharge=%d", coldPeak-coldRetained, metaCharge)
	}

	// 2. Pin headroom to coldPeak so admitting domain metadata BEFORE cold root
	//    preparation would exceed MaxTotalBytes, while shedding the cold peak
	//    first and admitting metadata afterward succeeds cleanly.
	limits := memtable.DefaultCOWLimits()
	limits.MaxTotalBytes = 4 << 20
	limits.MaxRetiredBytes = 4 << 20
	limits.MaxInFlightBytes = 4 << 20
	limits.MaxGenerationBytes = 4 << 20
	tightBudget, err := memtable.NewCOWBudget(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		tightBudget.Close()
		stats := tightBudget.Stats()
		if stats.TotalBytes != 0 || stats.HistoryBytes != 0 || stats.ReservedBytes != 0 || stats.DeferredBytes != 0 || stats.Generations != 0 {
			t.Errorf("tight cold-domain budget leaked after Close: %+v", stats)
		}
	}()
	baseStats := tightBudget.Stats()
	fillerLease, err := tightBudget.AcquireExternalValue(limits.MaxTotalBytes - baseStats.TotalBytes - coldPeak)
	if err != nil {
		t.Fatalf("AcquireExternalValue(filler) failed: %v", err)
	}
	defer fillerLease.Close()

	before := tightBudget.Stats()
	dom, err := prepareNativeDomainUpdateObservedWithAdmit(nil, domainName, 0, 1, backenddb.OrderedRootStoragePolicy(0), entries, tightBudget, nil, false, false, nil)
	if err != nil {
		t.Fatalf("cold prepareNativeDomainUpdateObservedWithAdmit under tight peak headroom failed: %v", err)
	}
	comp, rerr := (nativeDomainLifetime{}).Release(dom)
	if rerr != nil {
		t.Fatal(rerr)
	}
	comp.Complete()
	after := tightBudget.Stats()
	if after.HistoryBytes != before.HistoryBytes || after.ReservedBytes != before.ReservedBytes ||
		after.DeferredBytes != before.DeferredBytes || after.TotalBytes != before.TotalBytes {
		t.Fatalf("cold domain release leaked bytes: before=%+v after=%+v", before, after)
	}

	// 3. When domain metadata admission fails AFTER cold root publication,
	//    the private cold generation must release and refund 100% of bytes.
	failAlloc := &w6c5CountingFailAllocator{
		NativeSemanticAllocator: tightBudget,
		failAt:                  1,
	}
	before = tightBudget.Stats()
	domFail, err := prepareNativeDomainUpdateObservedWithAdmit(nil, domainName, 0, 1, backenddb.OrderedRootStoragePolicy(0), entries, failAlloc, nil, false, false, nil)
	if !errors.Is(err, memtable.ErrCOWCapacity) {
		if domFail != nil {
			comp, _ := (nativeDomainLifetime{}).Release(domFail)
			comp.Complete()
		}
		t.Fatalf("expected ErrCOWCapacity on cold metadata refusal, got err=%v", err)
	}
	after = tightBudget.Stats()
	if after.HistoryBytes != before.HistoryBytes || after.ReservedBytes != before.ReservedBytes ||
		after.DeferredBytes != before.DeferredBytes || after.TotalBytes != before.TotalBytes ||
		after.Generations != before.Generations {
		t.Fatalf("cold metadata refusal leaked private generation: before=%+v after=%+v", before, after)
	}
}

func TestW6C5PrepareNativeMultiPrimaryStagingBufferChargedBeforeAlloc(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "stg_a", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "stg_b", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	}
	db, _, cols, budget := w6c5OpenFixture(t, metas)
	initDoc := w6c5MarshalDoc(t, "n", 1)
	updDoc := w6c5MarshalDoc(t, "n", 2)
	for i := range cols {
		if _, err := cols[i].Insert([]byte("k0"), initDoc); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Warm batch (warmCount == 2): staging lease is admitted BEFORE allocation
	//    with exact 2 * sizeof(COWRootPrepared) charge, and refusal fails cleanly
	//    before touching roots or structural admissions.
	probe, err := cols[0].nativeJSON.Capture(cols[0].name)
	if err != nil {
		t.Fatal(err)
	}
	baseWarm := probe.capture.State().(*nativeEngineVersion)
	resizeAlloc := baseWarm.allocator.(nativeResizableExternalAllocator)
	colA, _ := baseWarm.names.Get("stg_a")
	colB, _ := baseWarm.names.Get("stg_b")
	changes := []nativeJSONPrimaryChange{
		{collection: colA, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
		{collection: colB, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
	}

	wantCharge := memtable.COWAllocationCharge(2 * uint64(unsafe.Sizeof(memtable.COWRootPrepared{})))
	warmCountAlloc := &w6c5CountingFailValueAllocator{
		NativeSemanticAllocator: baseWarm.allocator,
		resizeAlloc:             resizeAlloc,
	}
	before := budget.Stats()
	nextWarm, err := prepareNativeCollectionChanges(w6c5ShallowEngine(baseWarm, warmCountAlloc), changes, nil, false)
	if err != nil {
		t.Fatalf("warm multi-primary failed: %v", err)
	}
	if got := warmCountAlloc.valExternCalls.Load(); got != 1 {
		t.Fatalf("warm staging AcquireExternalValue calls=%d want 1", got)
	}
	if got := warmCountAlloc.lastValBytes.Load(); got != wantCharge {
		t.Fatalf("warm staging lease charge=%d want %d", got, wantCharge)
	}
	if err := finishPrivateNative(nextWarm.Release()); err != nil {
		t.Fatal(err)
	}
	w6c5AssertBudgetExternalNoGrowth(t, "warm staging clean", before, budget.Stats())

	// Fail the staging lease before warmStaging is allocated -> zero root or map work.
	failStaging := &w6c5CountingFailValueAllocator{
		NativeSemanticAllocator: baseWarm.allocator,
		resizeAlloc:             resizeAlloc,
		failValExternAt:         1,
	}
	before = budget.Stats()
	failNext, err := prepareNativeCollectionChanges(w6c5ShallowEngine(baseWarm, failStaging), changes, nil, false)
	if !errors.Is(err, memtable.ErrCOWCapacity) {
		if failNext != nil {
			_ = finishPrivateNative(failNext.Release())
		}
		t.Fatalf("failValExternAt=1 got err=%v want ErrCOWCapacity", err)
	}
	if failStaging.externCalls.Load() != 0 || failStaging.admitCalls.Load() != 0 {
		t.Fatalf("staging refusal should not attempt structural/map admissions: extern=%d admit=%d", failStaging.externCalls.Load(), failStaging.admitCalls.Load())
	}
	w6c5AssertBudgetEqual(t, "warm staging refusal", before, budget.Stats())
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}

	// 2. Cold batch (post-Checkpoint, warmCount == 0): zero staging lease admitted.
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	probeCold, err := cols[0].nativeJSON.Capture(cols[0].name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probeCold.Close() }()
	baseCold := probeCold.capture.State().(*nativeEngineVersion)
	colACold, _ := baseCold.names.Get("stg_a")
	colBCold, _ := baseCold.names.Get("stg_b")
	coldChanges := []nativeJSONPrimaryChange{
		{collection: colACold, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
		{collection: colBCold, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}}},
	}
	coldCountAlloc := &w6c5CountingFailValueAllocator{
		NativeSemanticAllocator: baseCold.allocator,
		resizeAlloc:             baseCold.allocator.(nativeResizableExternalAllocator),
	}
	before = budget.Stats()
	nextCold, err := prepareNativeCollectionChanges(w6c5ShallowEngine(baseCold, coldCountAlloc), coldChanges, nil, false)
	if err != nil {
		t.Fatalf("cold multi-primary failed: %v", err)
	}
	if got := coldCountAlloc.valExternCalls.Load(); got != 0 {
		t.Fatalf("cold batch (warmCount==0) should admit 0 staging leases, got %d", got)
	}
	if got := coldCountAlloc.externCalls.Load(); got != 1 || coldCountAlloc.admitCalls.Load() != 0 {
		t.Fatalf("cold batch expected 1 AcquireExternal and 0 AdmitNativeBytes, got extern=%d admit=%d", coldCountAlloc.externCalls.Load(), coldCountAlloc.admitCalls.Load())
	}
	if err := finishPrivateNative(nextCold.Release()); err != nil {
		t.Fatal(err)
	}
	w6c5AssertBudgetEqual(t, "cold multi-primary release", before, budget.Stats())
}

func TestW6C5PrepareNativeSinglePrimaryWarmFailedAdmissionZeroHistoryLeak(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "single_warm_a", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "single_warm_b", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	}
	_, _, cols, budget := w6c5OpenFixture(t, metas)
	initDoc := w6c5MarshalDoc(t, "n", 1)
	if _, err := cols[0].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if _, err := cols[1].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}

	probe, err := cols[0].nativeJSON.Capture(cols[0].name)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	base := probe.capture.State().(*nativeEngineVersion)
	colA, _ := base.names.Get("single_warm_a")
	oldDom, _ := colA.domains.Get("primary")
	if oldDom == nil || oldDom.pending == nil {
		t.Fatal("expected warm live pending primary domain on single_warm_a")
	}

	bigVal := make([]byte, 16<<10)
	for i := range bigVal {
		bigVal[i] = byte('m')
	}
	singleChange := []nativeJSONPrimaryChange{{
		collection: colA,
		entries:    []memtable.COWMutation{{Key: []byte("k1"), Value: bigVal, Flags: node.FlagInline}},
	}}

	// Measure total AdmitNativeBytes calls on a clean run through counting allocator.
	measure := &w6c5CountingFailAllocator{NativeSemanticAllocator: base.allocator}
	cleanNext, err := prepareNativeCollectionChanges(w6c5ShallowEngine(base, measure), singleChange, nil, false)
	if err != nil {
		t.Fatalf("clean single-primary warm prepare failed: %v", err)
	}
	if err := finishPrivateNative(cleanNext.Release()); err != nil {
		t.Fatal(err)
	}
	totalAdmits := measure.calls.Load()
	if totalAdmits < 7 {
		t.Fatalf("expected >= 7 AdmitNativeBytes sites on single-primary warm prepare, got %d", totalAdmits)
	}

	// Inject ErrCOWCapacity at EVERY AdmitNativeBytes site (including after
	// PrepareInto stages the 16 KiB warm root, up through final base.pending
	// SetSingle). HistoryBytes, ReservedBytes, DeferredBytes, RetiredBytes,
	// and TotalBytes must return byte-for-byte to baseline immediately!
	before := budget.Stats()
	for failAt := int64(1); failAt <= totalAdmits; failAt++ {
		reps := 1
		if failAt == totalAdmits {
			reps = 5
		}
		for rep := 0; rep < reps; rep++ {
			fa := &w6c5CountingFailAllocator{
				NativeSemanticAllocator: base.allocator,
				failAt:                  failAt,
			}
			failedNext, err := prepareNativeCollectionChanges(w6c5ShallowEngine(base, fa), singleChange, nil, false)
			if !errors.Is(err, memtable.ErrCOWCapacity) {
				if failedNext != nil {
					_ = finishPrivateNative(failedNext.Release())
				}
				t.Fatalf("failAt=%d rep=%d got err=%v want ErrCOWCapacity", failAt, rep, err)
			}
			if failedNext != nil {
				if ferr := finishPrivateNative(failedNext.Release()); ferr != nil {
					t.Fatal(ferr)
				}
			}
			w6c5AssertNoLiveBudgetLeak(t, fmt.Sprintf("single-primary warm failAt=%d rep=%d", failAt, rep), &before, budget.Stats())
		}
	}
}

func TestW6C5PrepareNativeDomainWarmRootStagesBeforeMetadataAdmitTightInFlight(t *testing.T) {
	// Use a 4 KiB domain name so domain metadata charge (~4.2 KiB) is large
	// enough to cleanly exceed a tight MaxInFlightBytes margin if held during
	// warm root preparation.
	domainName := "warm_" + strings.Repeat("d", 4096)
	metaCharge := nativeDomainStateCharge(domainName)
	stagingCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(stagedNativeWarmRoot{})))
	if metaCharge < 4096 {
		t.Fatalf("expected metaCharge >= 4096, got %d", metaCharge)
	}

	val := make([]byte, 32<<10)
	for i := range val {
		val[i] = byte('w')
	}
	seedMuts := []memtable.COWMutation{{Key: []byte("k0"), Value: []byte("seed"), Flags: node.FlagInline}}
	updMuts := []memtable.COWMutation{{Key: []byte("k1"), Value: val, Flags: node.FlagInline}}

	// 1. Measure the exact in-flight Prepare charge of updMuts on a warm base root.
	probeBudget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	probeBase, err := prepareNativeDomainUpdateObservedWithAdmit(nil, domainName, 0, 1, backenddb.OrderedRootStoragePolicy(0), seedMuts, probeBudget, nil, false, false, nil)
	if err != nil {
		probeBudget.Close()
		t.Fatal(err)
	}
	pw, err := memtable.ForkCOWWriter(probeBase.pending)
	if err != nil {
		t.Fatal(err)
	}
	estCharge, err := pw.Estimate(updMuts, memtable.COWPrepareOptions{})
	pwRet := pw.Close()
	pwRet.Drain()
	comp, _ := (nativeDomainLifetime{}).Release(probeBase)
	comp.Complete()
	probeBudget.Close()
	if err != nil {
		t.Fatal(err)
	}
	warmInFlight := estCharge.Total()

	// 2. Construct a budget whose MaxInFlightBytes fits:
	//    - stagingCharge + warmInFlight (warm root stages first, moves out of
	//      ReservedBytes into DeferredBytes, then admits metaCharge),
	//    - stagingCharge + metaCharge (after warm root moved to DeferredBytes),
	//    but does NOT fit stagingCharge + metaCharge + warmInFlight!
	//    (Also account for baseDom's own metaCharge already held in ReservedBytes.)
	tightInFlight := metaCharge + stagingCharge + warmInFlight + 1024
	if tightInFlight >= 2*metaCharge+stagingCharge+warmInFlight {
		t.Fatalf("setup invariant violated: tightInFlight=%d must be < %d", tightInFlight, 2*metaCharge+stagingCharge+warmInFlight)
	}
	limits := memtable.DefaultCOWLimits()
	limits.MaxInFlightBytes = tightInFlight
	limits.MaxTotalBytes = 8 << 20
	limits.MaxRetiredBytes = 8 << 20
	limits.MaxGenerationBytes = 8 << 20

	b, err := memtable.NewCOWBudget(limits)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		b.Close()
		stats := b.Stats()
		if stats.TotalBytes != 0 || stats.HistoryBytes != 0 || stats.ReservedBytes != 0 || stats.DeferredBytes != 0 || stats.Generations != 0 {
			t.Errorf("tight warm-domain budget leaked after Close: %+v", stats)
		}
	}()

	baseDom, err := prepareNativeDomainUpdateObservedWithAdmit(nil, domainName, 0, 1, backenddb.OrderedRootStoragePolicy(0), seedMuts, b, nil, false, false, nil)
	if err != nil {
		t.Fatalf("seed cold domain failed: %v", err)
	}
	defer func() {
		c, _ := (nativeDomainLifetime{}).Release(baseDom)
		c.Complete()
	}()

	// Verify warm prepare succeeds under tightInFlight (proving metadata is
	// NOT held in ReservedBytes concurrently with warm root PrepareInto).
	nextDom, err := prepareNativeDomainUpdateObservedWithAdmit(baseDom, domainName, 0, 1, backenddb.OrderedRootStoragePolicy(0), updMuts, b, nil, false, false, nil)
	if err != nil {
		t.Fatalf("warm prepareNativeDomainUpdateObservedWithAdmit under tight MaxInFlightBytes failed: %v", err)
	}
	if rec, ok := nextDom.pending.Get([]byte("k1")); !ok || len(rec.Value) != len(val) {
		t.Fatalf("updated warm domain missing k1: ok=%t len=%d", ok, len(rec.Value))
	}
	nextComp, _ := (nativeDomainLifetime{}).Release(nextDom)
	nextComp.Complete()

	// 3. When domain metadata admission fails AFTER warm PrepareInto stages,
	//    Cancel must restore HistoryBytes, ReservedBytes, DeferredBytes,
	//    RetiredBytes, and TotalBytes byte-for-byte while baseDom stays live.
	before := b.Stats()
	for rep := 0; rep < 5; rep++ {
		// Through w6c5CountingFailAllocator (non-value): call 1 = staging lease,
		// call 2 = domain metadata descriptor after PrepareInto succeeded.
		failMeta := &w6c5CountingFailAllocator{
			NativeSemanticAllocator: b,
			failAt:                  2,
		}
		badDom, err := prepareNativeDomainUpdateObservedWithAdmit(baseDom, domainName, 0, 1, backenddb.OrderedRootStoragePolicy(0), updMuts, failMeta, nil, false, false, nil)
		if !errors.Is(err, memtable.ErrCOWCapacity) || badDom != nil {
			if badDom != nil {
				c, _ := (nativeDomainLifetime{}).Release(badDom)
				c.Complete()
			}
			t.Fatalf("rep=%d expected ErrCOWCapacity on warm metadata refusal, got dom=%v err=%v", rep, badDom, err)
		}
		after := b.Stats()
		if after.HistoryBytes != before.HistoryBytes ||
			after.ReservedBytes != before.ReservedBytes ||
			after.DeferredBytes != before.DeferredBytes ||
			after.RetiredBytes != before.RetiredBytes ||
			after.TotalBytes != before.TotalBytes {
			t.Fatalf("rep=%d warm metadata refusal leaked bytes while baseDom stayed live: before=%+v after=%+v", rep, before, after)
		}
	}
}

func TestW6C5PrepareNativeNamedDomainWarmFailedMapAdmissionZeroHistoryLeak(t *testing.T) {
	metas := []CollectionMeta{
		{Name: "named_a", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "named_b", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
	}
	_, _, cols, budget := w6c5OpenFixture(t, metas)
	initDoc := w6c5MarshalDoc(t, "n", 1)
	if _, err := cols[0].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}
	if _, err := cols[1].Insert([]byte("k0"), initDoc); err != nil {
		t.Fatal(err)
	}

	probe, err := cols[0].nativeJSON.Capture("named_a")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = probe.Close() }()
	base := probe.capture.State().(*nativeEngineVersion)
	colA, _ := base.names.Get("named_a")

	// Seed a warm named domain "idx_warm" onto colA via prepareNativeCollectionChanges.
	seedNamed := []nativeNamedCollectionChange{{
		collection:       colA,
		sourceGeneration: colA.documentGeneration,
		domains: []nativeNamedDomainChange{{
			name:                   "idx_warm",
			expectedInterpretation: 0,
			entries:                []memtable.COWMutation{{Key: []byte("ik0"), Value: []byte("iv0"), Flags: node.FlagInline}},
		}},
	}}
	warmEngine, err := prepareNativeCollectionChanges(base, nil, seedNamed, false)
	if err != nil {
		t.Fatalf("seed named domain failed: %v", err)
	}
	defer func() {
		if err := finishPrivateNative(warmEngine.Release()); err != nil {
			t.Error(err)
		}
	}()
	warmColA, _ := warmEngine.names.Get("named_a")
	warmIdxDom, _ := warmColA.domains.Get("idx_warm")
	if warmIdxDom == nil || warmIdxDom.pending == nil {
		t.Fatal("expected warm live pending named domain idx_warm")
	}

	bigVal := make([]byte, 16<<10)
	for i := range bigVal {
		bigVal[i] = byte('n')
	}
	updNamed := []nativeNamedCollectionChange{{
		collection:       warmColA,
		sourceGeneration: warmColA.documentGeneration,
		domains: []nativeNamedDomainChange{{
			name:                   "idx_warm",
			expectedInterpretation: warmIdxDom.interpretation,
			entries:                []memtable.COWMutation{{Key: []byte("ik1"), Value: bigVal, Flags: node.FlagInline}},
		}},
	}}

	// Measure total AdmitNativeBytes sites on the generic named-domain path.
	measure := &w6c5CountingFailAllocator{NativeSemanticAllocator: warmEngine.allocator}
	cleanNext, err := prepareNativeCollectionChanges(w6c5ShallowEngine(warmEngine, measure), nil, updNamed, false)
	if err != nil {
		t.Fatalf("clean warm named-domain update failed: %v", err)
	}
	if err := finishPrivateNative(cleanNext.Release()); err != nil {
		t.Fatal(err)
	}
	totalAdmits := measure.calls.Load()
	if totalAdmits < 7 {
		t.Fatalf("expected >= 7 AdmitNativeBytes sites on warm named-domain update, got %d", totalAdmits)
	}

	// Inject ErrCOWCapacity at EVERY AdmitNativeBytes site (including all
	// domain/collection/engine map SetSingle calls after PrepareInto stages
	// the warm named-domain root). HistoryBytes, ReservedBytes, DeferredBytes,
	// RetiredBytes, and TotalBytes must return byte-for-byte to baseline!
	before := budget.Stats()
	for failAt := int64(1); failAt <= totalAdmits; failAt++ {
		reps := 1
		if failAt == totalAdmits {
			reps = 5
		}
		for rep := 0; rep < reps; rep++ {
			fa := &w6c5CountingFailAllocator{
				NativeSemanticAllocator: warmEngine.allocator,
				failAt:                  failAt,
			}
			failedNext, err := prepareNativeCollectionChanges(w6c5ShallowEngine(warmEngine, fa), nil, updNamed, false)
			if !errors.Is(err, memtable.ErrCOWCapacity) {
				if failedNext != nil {
					_ = finishPrivateNative(failedNext.Release())
				}
				t.Fatalf("named-domain failAt=%d rep=%d got err=%v want ErrCOWCapacity", failAt, rep, err)
			}
			if failedNext != nil {
				if ferr := finishPrivateNative(failedNext.Release()); ferr != nil {
					t.Fatal(ferr)
				}
			}
			w6c5AssertNoLiveBudgetLeak(t, fmt.Sprintf("named-domain failAt=%d rep=%d", failAt, rep), &before, budget.Stats())
		}
	}
}
