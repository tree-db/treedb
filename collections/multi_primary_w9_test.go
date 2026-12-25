package collections

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

type w9_1436_countingResizableValueAllocator struct {
	backenddb.NativeSemanticAllocator
	valResizeAlloc   nativeExternalResizableValueAllocator
	ptrResizeAlloc   nativeResizableExternalAllocator
	admitCalls       atomic.Int64
	ptrExternCalls   atomic.Int64
	valResizeCalls   atomic.Int64
	valExternCalls   atomic.Int64
	lastResizeBytes  atomic.Uint64
	maxResizeBytes   uint64
	failValResizeErr error
}

func (a *w9_1436_countingResizableValueAllocator) AdmitNativeBytes(n uint64) (*memtable.COWExternalLease, error) {
	a.admitCalls.Add(1)
	return a.NativeSemanticAllocator.AdmitNativeBytes(n)
}

func (a *w9_1436_countingResizableValueAllocator) AcquireExternal(n uint64) (*memtable.COWExternalLease, error) {
	a.ptrExternCalls.Add(1)
	return a.ptrResizeAlloc.AcquireExternal(n)
}

func (a *w9_1436_countingResizableValueAllocator) AcquireExternalValue(n uint64) (memtable.COWExternalLease, error) {
	a.valExternCalls.Add(1)
	if va, ok := a.NativeSemanticAllocator.(nativeExternalValueAllocator); ok {
		return va.AcquireExternalValue(n)
	}
	return memtable.COWExternalLease{}, memtable.ErrCOWClosed
}

func (a *w9_1436_countingResizableValueAllocator) AcquireExternalResizableValue(n uint64) (memtable.COWExternalLease, error) {
	a.valResizeCalls.Add(1)
	a.lastResizeBytes.Store(n)
	if a.failValResizeErr != nil {
		return memtable.COWExternalLease{}, a.failValResizeErr
	}
	if a.maxResizeBytes > 0 && n > a.maxResizeBytes {
		return memtable.COWExternalLease{}, memtable.ErrCOWCapacity
	}
	return a.valResizeAlloc.AcquireExternalResizableValue(n)
}

func w9_1436_marshalDoc(tb testing.TB, field string, val int64) []byte {
	tb.Helper()
	doc, err := bson.Marshal(bson.D{{Key: field, Value: val}})
	if err != nil {
		tb.Fatal(err)
	}
	return doc
}

func w9_1436_readBalance(tb testing.TB, raw []byte) int64 {
	tb.Helper()
	var doc struct {
		Bal int64 `bson:"bal"`
	}
	if err := bson.Unmarshal(raw, &doc); err != nil {
		tb.Fatalf("bson.Unmarshal: %v", err)
	}
	return doc.Bal
}

func TestW9_1436_PrepareMultiPrimary_EmbeddedResizableLeaseAndFusedHolder(t *testing.T) {
	if unsafe.Sizeof(nativeDualPrimaryBatchLease{}) >= unsafe.Sizeof(nativeMultiPrimaryBatchLease{}) {
		t.Fatalf("expected fused nativeDualPrimaryBatchLease (%d) < nativeMultiPrimaryBatchLease (%d)",
			unsafe.Sizeof(nativeDualPrimaryBatchLease{}), unsafe.Sizeof(nativeMultiPrimaryBatchLease{}))
	}

	for _, count := range []int{2, 3} {
		t.Run(fmt.Sprintf("Count_%d", count), func(t *testing.T) {
			metas := make([]CollectionMeta, count)
			for i := 0; i < count; i++ {
				metas[i] = CollectionMeta{
					Name:    fmt.Sprintf("w9_6_c%d", i),
					Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
				}
			}
			owner, _, cols, realBudget := w7_1381_openFixture(t, metas)
			initDoc := w9_1436_marshalDoc(t, "bal", 100)
			for i := 0; i < count; i++ {
				if _, err := cols[i].Insert([]byte("k0"), initDoc); err != nil {
					t.Fatal(err)
				}
			}

			// Verify real treedb.Open NativeAllocator() activates AcquireExternalResizableValue.
			probe, err := cols[0].nativeJSON.Capture(metas[0].Name)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = probe.Close() }()
			if _, ok := probe.capture.NativeAllocator().(nativeExternalResizableValueAllocator); !ok {
				t.Fatalf("real NativeAllocator (%T) does not satisfy nativeExternalResizableValueAllocator", probe.capture.NativeAllocator())
			}
			if _, ok := realBudget.(nativeExternalResizableValueAllocator); !ok {
				t.Fatalf("real budget (%T) does not satisfy nativeExternalResizableValueAllocator", realBudget)
			}

			// Exercise on an isolated COWBudget for exact byte & lease accounting.
			isoBudget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				isoBudget.Close()
				w7_1381_assertIsolatedBudgetZero(t, fmt.Sprintf("w9_6 count=%d close", count), isoBudget, true)
			}()

			if err := owner.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			coldProbe, err := cols[0].nativeJSON.Capture(metas[0].Name)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = coldProbe.Close() }()
			coldBase := coldProbe.capture.State().(*nativeEngineVersion)

			seedDoc := w9_1436_marshalDoc(t, "bal", 101)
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
			defer func() {
				if err := finishPrivateNative(warmBase.Release()); err != nil {
					t.Error(err)
				}
			}()

			updDoc := w9_1436_marshalDoc(t, "bal", 202)
			changes := make([]nativeJSONPrimaryChange, count)
			for i := 0; i < count; i++ {
				c, _ := warmBase.names.Get(metas[i].Name)
				changes[i] = nativeJSONPrimaryChange{
					collection: c,
					entries:    []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc, Flags: node.FlagInline}},
				}
			}

			counting := &w9_1436_countingResizableValueAllocator{
				NativeSemanticAllocator: isoBudget,
				valResizeAlloc:          isoBudget,
				ptrResizeAlloc:          isoBudget,
			}
			beforeStats := isoBudget.Stats()
			next, err := prepareNativeMultiPrimaryUpdates(w7_1381_shallowEngine(warmBase, counting), changes, false)
			if err != nil {
				t.Fatalf("prepareNativeMultiPrimaryUpdates failed: %v", err)
			}
			assertNativeEngineRefundIndependent(t, next)

			if counting.valResizeCalls.Load() != 1 || counting.ptrExternCalls.Load() != 0 || counting.admitCalls.Load() != 0 {
				_ = finishPrivateNative(next.Release())
				t.Fatalf("expected 1 AcquireExternalResizableValue, 0 AcquireExternal, 0 AdmitNativeBytes; got valResize=%d ptrExtern=%d admit=%d",
					counting.valResizeCalls.Load(), counting.ptrExternCalls.Load(), counting.admitCalls.Load())
			}

			var liveBytes uint64
			if count == 2 {
				slice, ok := next.refund.lease.(*nativeDualPrimaryLeaseSlice)
				if !ok || slice == nil || slice.parent == nil {
					_ = finishPrivateNative(next.Release())
					t.Fatalf("expected *nativeDualPrimaryLeaseSlice, got %T", next.refund.lease)
				}
				batch := slice.parent
				if uintptr(unsafe.Pointer(next)) != uintptr(unsafe.Pointer(batch)) {
					_ = finishPrivateNative(next.Release())
					t.Fatalf("expected next (%#x) fused at offset 0 of nativeDualPrimaryBatchLease (%#x)",
						uintptr(unsafe.Pointer(next)), uintptr(unsafe.Pointer(batch)))
				}
				batch.mu.Lock()
				if batch.lease != &batch.leaseStorage {
					batch.mu.Unlock()
					_ = finishPrivateNative(next.Release())
					t.Fatalf("expected embedded leaseStorage (%p), got %p", &batch.leaseStorage, batch.lease)
				}
				liveBytes = batch.liveBytes
				batch.mu.Unlock()
			} else {
				slice, ok := next.refund.lease.(*nativeMultiPrimaryLeaseSlice)
				if !ok || slice == nil || slice.parent == nil {
					_ = finishPrivateNative(next.Release())
					t.Fatalf("expected *nativeMultiPrimaryLeaseSlice, got %T", next.refund.lease)
				}
				batch := slice.parent
				if uintptr(unsafe.Pointer(next)) != uintptr(unsafe.Pointer(batch)) {
					_ = finishPrivateNative(next.Release())
					t.Fatalf("expected next (%#x) fused at offset 0 of nativeMultiPrimaryBatchLease (%#x)",
						uintptr(unsafe.Pointer(next)), uintptr(unsafe.Pointer(batch)))
				}
				batch.mu.Lock()
				if batch.lease != &batch.leaseStorage {
					batch.mu.Unlock()
					_ = finishPrivateNative(next.Release())
					t.Fatalf("expected embedded leaseStorage (%p), got %p", &batch.leaseStorage, batch.lease)
				}
				liveBytes = batch.liveBytes
				batch.mu.Unlock()
			}

			// Exact ExternalBytes delta must equal liveBytes with ZERO heap COWExternalLease header overhead.
			afterStats := isoBudget.Stats()
			if got := afterStats.ExternalBytes - beforeStats.ExternalBytes; got != liveBytes {
				_ = finishPrivateNative(next.Release())
				t.Fatalf("ExternalBytes delta=%d want exact liveBytes=%d (0 COWExternalLease header overhead)", got, liveBytes)
			}

			// Partial overwrite of collection 0 while remaining collections stay live must trigger
			// embedded lease Resize shrink immediately on releasing next.
			c0, _ := next.names.Get(metas[0].Name)
			updDoc2 := w9_1436_marshalDoc(t, "bal", 303)
			next2, err := prepareNativeCollectionChanges(next, []nativeJSONPrimaryChange{
				{collection: c0, entries: []memtable.COWMutation{{Key: []byte("k0"), Value: updDoc2, Flags: node.FlagInline}}},
			}, nil, false)
			if err != nil {
				_ = finishPrivateNative(next.Release())
				t.Fatalf("prepare next2 failed: %v", err)
			}
			extBeforeRetire := isoBudget.Stats().ExternalBytes
			if err := finishPrivateNative(next.Release()); err != nil {
				_ = finishPrivateNative(next2.Release())
				t.Fatalf("release next failed: %v", err)
			}
			extAfterRetire := isoBudget.Stats().ExternalBytes
			if extAfterRetire >= extBeforeRetire {
				_ = finishPrivateNative(next2.Release())
				t.Fatalf("expected embedded lease shrink on partial retirement: before=%d after=%d", extBeforeRetire, extAfterRetire)
			}
			if err := finishPrivateNative(next2.Release()); err != nil {
				t.Fatalf("release next2 failed: %v", err)
			}

			afterAll := isoBudget.Stats()
			if afterAll.ExternalBytes != beforeStats.ExternalBytes || afterAll.ExternalLeases != beforeStats.ExternalLeases {
				t.Fatalf("COWBudget leaked after partial+full retirement: before=%+v after=%+v", beforeStats, afterAll)
			}

			// Verify ErrCOWCapacity on AcquireExternalResizableValue falls back cleanly with 0 leak.
			tight := &w9_1436_countingResizableValueAllocator{
				NativeSemanticAllocator: isoBudget,
				valResizeAlloc:          isoBudget,
				ptrResizeAlloc:          isoBudget,
				maxResizeBytes:          1,
			}
			fbNext, err := prepareNativeMultiPrimaryUpdates(w7_1381_shallowEngine(warmBase, tight), changes, false)
			if err != nil {
				t.Fatalf("ErrCOWCapacity fallback failed: %v", err)
			}
			if tight.valResizeCalls.Load() != 1 || tight.admitCalls.Load() == 0 {
				_ = finishPrivateNative(fbNext.Release())
				t.Fatalf("expected 1 refused AcquireExternalResizableValue + unbatched admits, got valResize=%d admit=%d",
					tight.valResizeCalls.Load(), tight.admitCalls.Load())
			}
			if err := finishPrivateNative(fbNext.Release()); err != nil {
				t.Fatalf("release fallback next failed: %v", err)
			}

			// Verify non-capacity error on AcquireExternalResizableValue unwinds cleanly with 0 leak.
			beforeUnwind := isoBudget.Stats()
			sentinel := errors.New("w9_6_injected_closed")
			failClosed := &w9_1436_countingResizableValueAllocator{
				NativeSemanticAllocator: isoBudget,
				valResizeAlloc:          isoBudget,
				ptrResizeAlloc:          isoBudget,
				failValResizeErr:        sentinel,
			}
			badNext, err := prepareNativeMultiPrimaryUpdates(w7_1381_shallowEngine(warmBase, failClosed), changes, false)
			if !errors.Is(err, sentinel) || badNext != nil {
				if badNext != nil {
					_ = finishPrivateNative(badNext.Release())
				}
				t.Fatalf("expected (nil, sentinel), got (%v, %v)", badNext, err)
			}
			afterUnwind := isoBudget.Stats()
			if afterUnwind.ExternalBytes != beforeUnwind.ExternalBytes || afterUnwind.ExternalLeases != beforeUnwind.ExternalLeases ||
				afterUnwind.ReservedBytes != beforeUnwind.ReservedBytes || afterUnwind.HistoryBytes != beforeUnwind.HistoryBytes ||
				afterUnwind.TotalBytes != beforeUnwind.TotalBytes {
				t.Fatalf("COWBudget leaked after error unwind: before=%+v after=%+v", beforeUnwind, afterUnwind)
			}
		})
	}
}

func TestW9_1436_Concurrent1TxCommit64_DurabilityConflictAndReopen(t *testing.T) {
	dir := t.TempDir()
	openDB := func() (*treedb.DB, *CollectionManager) {
		opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
		opts.MemtableMode = "cow_btree"
		opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.BackgroundIndexVacuumInterval = -1
		opts.BackgroundStorageCompactionInterval = -1
		opts.DisableBackgroundPrune = true
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			_ = owner.Close()
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		return owner, NewCollectionManager(backend)
	}

	owner, mgr := openDB()
	for _, name := range []string{"acct", "xfer"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		}); err != nil {
			t.Fatalf("CreateCollection(%s): %v", name, err)
		}
	}
	acctCol, err := mgr.OpenCollection("acct")
	if err != nil {
		t.Fatal(err)
	}
	xferCol, err := mgr.OpenCollection("xfer")
	if err != nil {
		t.Fatal(err)
	}

	const workers = 64
	const disjointIters = 6
	const hotIters = 3

	// Seed per-worker accounts + one shared hot account + xfer seed doc.
	for w := 0; w < workers; w++ {
		if _, err := acctCol.Insert([]byte(fmt.Sprintf("w%02d", w)), w9_1436_marshalDoc(t, "bal", 1000)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := acctCol.Insert([]byte("hot"), w9_1436_marshalDoc(t, "bal", 0)); err != nil {
		t.Fatal(err)
	}
	if _, err := xferCol.Insert([]byte("seed"), w9_1436_marshalDoc(t, "bal", 0)); err != nil {
		t.Fatal(err)
	}

	var (
		wg        sync.WaitGroup
		conflicts atomic.Int64
		errCh     = make(chan error, workers*2)
	)

	// Phase 1: c=64 concurrent disjoint 1-tx dual-primary commits (acct + xfer).
	ctx := context.Background()
	startDisjoint := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-startDisjoint
			acctID := []byte(fmt.Sprintf("w%02d", worker))
			for iter := 1; iter <= disjointIters; iter++ {
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
				if err != nil {
					errCh <- fmt.Errorf("w=%d iter=%d Begin: %w", worker, iter, err)
					return
				}
				cur, err := tx.Get("acct", acctID)
				if err != nil {
					_ = tx.Abort()
					errCh <- fmt.Errorf("w=%d iter=%d Get: %w", worker, iter, err)
					return
				}
				bal := w9_1436_readBalance(t, cur)
				if _, err := tx.Replace("acct", acctID, w9_1436_marshalDoc(t, "bal", bal+10)); err != nil {
					_ = tx.Abort()
					errCh <- fmt.Errorf("w=%d iter=%d Replace acct: %w", worker, iter, err)
					return
				}
				xferID := []byte(fmt.Sprintf("d_%02d_%02d", worker, iter))
				if _, err := tx.Insert("xfer", xferID, w9_1436_marshalDoc(t, "bal", int64(iter))); err != nil {
					_ = tx.Abort()
					errCh <- fmt.Errorf("w=%d iter=%d Insert xfer: %w", worker, iter, err)
					return
				}
				if err := tx.Commit(ctx); err != nil {
					errCh <- fmt.Errorf("w=%d iter=%d Commit: %w", worker, iter, err)
					return
				}
			}
		}(w)
	}
	close(startDisjoint)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Phase 2: c=64 contended dual-primary commits on shared "hot" key exercising ErrTxnConflict + retry.
	errCh2 := make(chan error, workers*2)
	startHot := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-startHot
			for iter := 1; iter <= hotIters; iter++ {
				xferID := []byte(fmt.Sprintf("h_%02d_%02d", worker, iter))
				for {
					tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
					if err != nil {
						errCh2 <- fmt.Errorf("hot w=%d iter=%d Begin: %w", worker, iter, err)
						return
					}
					cur, err := tx.Get("acct", []byte("hot"))
					if err != nil {
						_ = tx.Abort()
						errCh2 <- fmt.Errorf("hot w=%d iter=%d Get: %w", worker, iter, err)
						return
					}
					bal := w9_1436_readBalance(t, cur)
					if _, err := tx.Replace("acct", []byte("hot"), w9_1436_marshalDoc(t, "bal", bal+1)); err != nil {
						_ = tx.Abort()
						errCh2 <- fmt.Errorf("hot w=%d iter=%d Replace acct: %w", worker, iter, err)
						return
					}
					if _, err := tx.Insert("xfer", xferID, w9_1436_marshalDoc(t, "bal", 1)); err != nil {
						_ = tx.Abort()
						errCh2 <- fmt.Errorf("hot w=%d iter=%d Insert xfer: %w", worker, iter, err)
						return
					}
					err = tx.Commit(ctx)
					if err == nil {
						break
					}
					if errors.Is(err, ErrTxnConflict) {
						conflicts.Add(1)
						continue
					}
					errCh2 <- fmt.Errorf("hot w=%d iter=%d Commit: %w", worker, iter, err)
					return
				}
			}
		}(w)
	}
	close(startHot)
	wg.Wait()
	close(errCh2)
	for err := range errCh2 {
		t.Fatal(err)
	}
	if conflicts.Load() == 0 {
		t.Logf("note: 0 ErrTxnConflict observed under c=%d hot contention", workers)
	}

	// Verify exact COWBudget drains to 0 on Close, then reopen from CommandWAL without Checkpoint.
	probe, err := acctCol.nativeJSON.Capture("acct")
	if err != nil {
		t.Fatal(err)
	}
	budget := probe.capture.NativeAllocator().(nativeHNSWAdmissionBudget)
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatalf("owner.Close: %v", err)
	}
	if stats := budget.Stats(); stats.TotalBytes != 0 || stats.ReservedBytes != 0 || stats.ExternalBytes != 0 || stats.ExternalLeases != 0 {
		t.Fatalf("COWBudget leaked after Close: %+v", stats)
	}

	// Reopen and verify full CommandWAL durability across all disjoint + contended dual-primary commits.
	owner2, mgr2 := openDB()
	defer func() {
		_ = mgr2.Close()
		_ = owner2.Close()
	}()
	acct2, err := mgr2.OpenCollection("acct")
	if err != nil {
		t.Fatalf("reopen acct: %v", err)
	}
	xfer2, err := mgr2.OpenCollection("xfer")
	if err != nil {
		t.Fatalf("reopen xfer: %v", err)
	}
	for w := 0; w < workers; w++ {
		raw, err := acct2.Get([]byte(fmt.Sprintf("w%02d", w)))
		if err != nil {
			t.Fatalf("reopen acct w%02d: %v", w, err)
		}
		want := int64(1000 + disjointIters*10)
		if got := w9_1436_readBalance(t, raw); got != want {
			t.Fatalf("reopen acct w%02d bal=%d want %d", w, got, want)
		}
		for iter := 1; iter <= disjointIters; iter++ {
			xraw, err := xfer2.Get([]byte(fmt.Sprintf("d_%02d_%02d", w, iter)))
			if err != nil {
				t.Fatalf("reopen xfer d_%02d_%02d: %v", w, iter, err)
			}
			if got := w9_1436_readBalance(t, xraw); got != int64(iter) {
				t.Fatalf("reopen xfer d_%02d_%02d bal=%d want %d", w, iter, got, iter)
			}
		}
		for iter := 1; iter <= hotIters; iter++ {
			if _, err := xfer2.Get([]byte(fmt.Sprintf("h_%02d_%02d", w, iter))); err != nil {
				t.Fatalf("reopen xfer h_%02d_%02d: %v", w, iter, err)
			}
		}
	}
	hotRaw, err := acct2.Get([]byte("hot"))
	if err != nil {
		t.Fatalf("reopen acct hot: %v", err)
	}
	if got, want := w9_1436_readBalance(t, hotRaw), int64(workers*hotIters); got != want {
		t.Fatalf("reopen acct hot bal=%d want %d", got, want)
	}
}

func BenchmarkW9_6_PrepareMultiPrimaryDual1Tx(b *testing.B) {
	w7_1381_benchPrepare2Collections(b, 2, false)
}

func BenchmarkW9_6_Concurrent1TxCommit64(b *testing.B) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, b.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.DisableBackgroundPrune = true
	owner, err := treedb.Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = owner.Close() }()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		b.Fatal(err)
	}
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	for _, name := range []string{"acct", "xfer"} {
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name:    name,
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		}); err != nil {
			b.Fatal(err)
		}
	}
	acctCol, err := mgr.OpenCollection("acct")
	if err != nil {
		b.Fatal(err)
	}
	xferCol, err := mgr.OpenCollection("xfer")
	if err != nil {
		b.Fatal(err)
	}

	const workers = 64
	acctIDs := make([][]byte, workers)
	xferIDs := make([][]byte, workers)
	docA := w9_1436_marshalDoc(b, "bal", 1000)
	docB := w9_1436_marshalDoc(b, "bal", 1001)
	for w := 0; w < workers; w++ {
		acctIDs[w] = []byte(fmt.Sprintf("a%03d", w))
		xferIDs[w] = []byte(fmt.Sprintf("x%03d", w))
		if _, err := acctCol.Insert(acctIDs[w], docA); err != nil {
			b.Fatal(err)
		}
		if _, err := xferCol.Insert(xferIDs[w], docA); err != nil {
			b.Fatal(err)
		}
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	var remaining atomic.Int64
	remaining.Store(int64(b.N))
	var firstErr atomic.Value
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(worker int) {
			defer wg.Done()
			aid := acctIDs[worker]
			xid := xferIDs[worker]
			for {
				n := remaining.Add(-1)
				if n < 0 {
					return
				}
				doc := docA
				if n&1 == 0 {
					doc = docB
				}
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					firstErr.CompareAndSwap(nil, err)
					return
				}
				if _, err := tx.Replace("acct", aid, doc); err != nil {
					_ = tx.Abort()
					firstErr.CompareAndSwap(nil, err)
					return
				}
				if _, err := tx.Replace("xfer", xid, doc); err != nil {
					_ = tx.Abort()
					firstErr.CompareAndSwap(nil, err)
					return
				}
				if err := tx.Commit(ctx); err != nil {
					firstErr.CompareAndSwap(nil, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	b.StopTimer()
	if v := firstErr.Load(); v != nil {
		b.Fatal(v.(error))
	}
}
