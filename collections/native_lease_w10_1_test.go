package collections

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	"go.mongodb.org/mongo-driver/v2/bson"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/retainedalloc"
)

// w10_1_countingAllAllocator implements backenddb.NativeSemanticAllocator,
// nativeExternalValueAllocator, and nativeExternalResizableValueAllocator,
// counting every call and allowing deterministic ErrCOWCapacity injection.
type w10_1_countingAllAllocator struct {
	budget         *memtable.COWBudget
	admitCalls     atomic.Int64
	valCalls       atomic.Int64
	valResizeCalls atomic.Int64
	failNextVal    atomic.Bool
	failNextResize atomic.Bool
	failNextAdmit  atomic.Bool
}

func (a *w10_1_countingAllAllocator) AdmitNativeBytes(n uint64) (*memtable.COWExternalLease, error) {
	a.admitCalls.Add(1)
	if a.failNextAdmit.Swap(false) {
		return nil, memtable.ErrCOWCapacity
	}
	return a.budget.AdmitNativeBytes(n)
}

func (a *w10_1_countingAllAllocator) Limits() memtable.COWLimits {
	return a.budget.Limits()
}

func (a *w10_1_countingAllAllocator) AcquireRetention(n uint64) (retainedalloc.Lease, error) {
	return a.budget.AcquireRetention(n)
}

func (a *w10_1_countingAllAllocator) NewNativeCOWWriter(sourceOwnerBytes uint64) (*memtable.COWWriter, error) {
	return a.budget.NewNativeCOWWriter(sourceOwnerBytes)
}

func (a *w10_1_countingAllAllocator) AcquireExternalValue(n uint64) (memtable.COWExternalLease, error) {
	a.valCalls.Add(1)
	if a.failNextVal.Swap(false) {
		return memtable.COWExternalLease{}, memtable.ErrCOWCapacity
	}
	return a.budget.AcquireExternalValue(n)
}

func (a *w10_1_countingAllAllocator) AcquireExternalResizableValue(n uint64) (memtable.COWExternalLease, error) {
	a.valResizeCalls.Add(1)
	if a.failNextResize.Swap(false) {
		return memtable.COWExternalLease{}, memtable.ErrCOWCapacity
	}
	return a.budget.AcquireExternalResizableValue(n)
}

// w10_1_fallbackOnlyAllocator implements ONLY backenddb.NativeSemanticAllocator
// (NO value-lease methods) to verify AdmitNativeBytes fallback at all 7 sites.
type w10_1_fallbackOnlyAllocator struct {
	budget        *memtable.COWBudget
	admitCalls    atomic.Int64
	failNextAdmit atomic.Bool
}

func (a *w10_1_fallbackOnlyAllocator) AdmitNativeBytes(n uint64) (*memtable.COWExternalLease, error) {
	a.admitCalls.Add(1)
	if a.failNextAdmit.Swap(false) {
		return nil, memtable.ErrCOWCapacity
	}
	return a.budget.AdmitNativeBytes(n)
}

func (a *w10_1_fallbackOnlyAllocator) Limits() memtable.COWLimits {
	return a.budget.Limits()
}

func (a *w10_1_fallbackOnlyAllocator) AcquireRetention(n uint64) (retainedalloc.Lease, error) {
	return a.budget.AcquireRetention(n)
}

func (a *w10_1_fallbackOnlyAllocator) NewNativeCOWWriter(sourceOwnerBytes uint64) (*memtable.COWWriter, error) {
	return a.budget.NewNativeCOWWriter(sourceOwnerBytes)
}

type w10_1_wrappedCapture struct {
	backenddb.NativeSemanticCapture
	alloc backenddb.NativeSemanticAllocator
}

func (c *w10_1_wrappedCapture) NativeAllocator() backenddb.NativeSemanticAllocator {
	return c.alloc
}

type w10_1_wrappedConditionalTxn struct {
	backenddb.NativeConditionalTxn
	alloc backenddb.NativeSemanticAllocator
}

func (c *w10_1_wrappedConditionalTxn) NativeAllocator() backenddb.NativeSemanticAllocator {
	return c.alloc
}

func w10_1_assertBudgetZero(t *testing.T, label string, b *memtable.COWBudget) {
	t.Helper()
	st := b.Stats()
	if st.ExternalBytes != 0 || st.ReservedBytes != 0 || st.ExternalLeases != 0 || st.TotalBytes != st.ControlBytes {
		t.Fatalf("%s: COWBudget leak: %+v", label, st)
	}
}

func TestW10_1_NativeHotSitesValueLeaseAndFallback(t *testing.T) {
	// Fixture with 5 BSON collections (exercises single, multi-pool 2..4, and >4 fallback)
	// plus 1 TemplateV1 collection (exercises StoredDocumentJSONMaterializer).
	metas := make([]CollectionMeta, 6)
	for i := 0; i < 5; i++ {
		metas[i] = CollectionMeta{
			Name:    fmt.Sprintf("w10_1_c%d", i),
			Options: CollectionOptions{DocumentFormat: DocumentFormatBSON},
		}
	}
	metas[5] = CollectionMeta{
		Name:    "w10_1_tpl",
		Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1},
	}
	owner, mgr, cols, realBudget := w7_1381_openFixture(t, metas)
	_ = owner

	doc, err := bson.Marshal(bson.D{{Key: "v", Value: int64(1)}})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := cols[i].Insert([]byte("k1"), doc); err != nil {
			t.Fatalf("Insert c%d: %v", i, err)
		}
	}
	var enc TemplateV1Encoder
	tplEnv, err := enc.EncodeDocumentJSON([]byte(`{"a":10,"b":"hello"}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cols[5].Insert([]byte("t1"), tplEnv); err != nil {
		t.Fatalf("Insert tpl: %v", err)
	}
	storedTpl, err := cols[5].Get([]byte("t1"))
	if err != nil {
		t.Fatalf("Get tpl: %v", err)
	}

	// Isolated COWBudget for deterministic counting/error-injection checks.
	isoBudget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer isoBudget.Close()

	// Sites 1, 2, 3: CollectionReadView + NativeJSONRead (captureFromSharedCaptureWithPool) + physicalScratch
	t.Run("ReadView_Read_Scratch_ValueAndFallback", func(t *testing.T) {
		rawCap, err := mgr.nativeJSON.db.CaptureNativeSemanticState()
		if err != nil {
			t.Fatal(err)
		}
		defer rawCap.Close()

		// Value-lease path.
		valAlloc := &w10_1_countingAllAllocator{budget: isoBudget}
		wrappedCap := &w10_1_wrappedCapture{NativeSemanticCapture: rawCap, alloc: valAlloc}

		view, err := cols[0].openNativeReadViewFromCapturePooled(wrappedCap)
		if err != nil {
			t.Fatalf("openNativeReadViewFromCapturePooled: %v", err)
		}
		if view.nativeLease != &view.nativeLeaseVal {
			t.Fatalf("CollectionReadView did not bind embedded nativeLeaseVal")
		}
		if view.nativeRead.lease != &view.nativeRead.leaseVal {
			t.Fatalf("NativeJSONRead did not bind embedded leaseVal")
		}
		if valAlloc.valResizeCalls.Load() != 1 || valAlloc.valCalls.Load() != 1 || valAlloc.admitCalls.Load() != 0 {
			t.Fatalf("expected 1 resizable value + 1 value + 0 AdmitNativeBytes, got resize=%d val=%d admit=%d",
				valAlloc.valResizeCalls.Load(), valAlloc.valCalls.Load(), valAlloc.admitCalls.Load())
		}
		// Verify CollectionReadView embedded lease supports Resize (needed by hybrid_executor).
		if err := view.nativeLease.Resize(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(CollectionReadView{}))) + 1024); err != nil {
			t.Fatalf("CollectionReadView.nativeLease.Resize: %v", err)
		}
		// Site 3: physicalScratch embedded value lease.
		if _, err := view.nativeRead.physicalScratch(); err != nil {
			t.Fatalf("physicalScratch: %v", err)
		}
		if view.nativeRead.scratchLease != &view.nativeRead.scratchLeaseVal {
			t.Fatalf("physicalScratch did not bind embedded scratchLeaseVal")
		}
		if valAlloc.valCalls.Load() != 2 || valAlloc.admitCalls.Load() != 0 {
			t.Fatalf("expected physicalScratch to use AcquireExternalValue: val=%d admit=%d",
				valAlloc.valCalls.Load(), valAlloc.admitCalls.Load())
		}
		if err := view.releasePooled(); err != nil {
			t.Fatalf("releasePooled: %v", err)
		}
		w10_1_assertBudgetZero(t, "ReadView+Read+Scratch value path", isoBudget)

		// ErrCOWCapacity unwind on CollectionReadView lease must release NativeJSONRead cleanly.
		valAlloc.failNextResize.Store(true)
		if _, err := cols[0].openNativeReadViewFromCapturePooled(wrappedCap); !errors.Is(err, memtable.ErrCOWCapacity) {
			t.Fatalf("expected ErrCOWCapacity on CollectionReadView, got %v", err)
		}
		w10_1_assertBudgetZero(t, "ReadView ErrCOWCapacity unwind", isoBudget)

		// ErrCOWCapacity unwind on NativeJSONRead lease.
		valAlloc.failNextVal.Store(true)
		if _, err := cols[0].openNativeReadViewFromCapturePooled(wrappedCap); !errors.Is(err, memtable.ErrCOWCapacity) {
			t.Fatalf("expected ErrCOWCapacity on NativeJSONRead, got %v", err)
		}
		w10_1_assertBudgetZero(t, "NativeJSONRead ErrCOWCapacity unwind", isoBudget)

		// Fallback path (mock allocator without value-lease methods).
		fbAlloc := &w10_1_fallbackOnlyAllocator{budget: isoBudget}
		fbCap := &w10_1_wrappedCapture{NativeSemanticCapture: rawCap, alloc: fbAlloc}
		fbView, err := cols[0].openNativeReadViewFromCapturePooled(fbCap)
		if err != nil {
			t.Fatalf("fallback openNativeReadViewFromCapturePooled: %v", err)
		}
		if fbView.nativeLease == &fbView.nativeLeaseVal || fbView.nativeRead.lease == &fbView.nativeRead.leaseVal {
			t.Fatalf("fallback allocator unexpectedly bound embedded lease fields")
		}
		if _, err := fbView.nativeRead.physicalScratch(); err != nil {
			t.Fatalf("fallback physicalScratch: %v", err)
		}
		if fbView.nativeRead.scratchLease == &fbView.nativeRead.scratchLeaseVal {
			t.Fatalf("fallback physicalScratch unexpectedly bound embedded scratchLeaseVal")
		}
		if fbAlloc.admitCalls.Load() != 3 {
			t.Fatalf("expected 3 AdmitNativeBytes fallback calls, got %d", fbAlloc.admitCalls.Load())
		}
		if err := fbView.releasePooled(); err != nil {
			t.Fatalf("fallback releasePooled: %v", err)
		}
		w10_1_assertBudgetZero(t, "ReadView+Read+Scratch fallback path", isoBudget)
	})

	// Sites 4 & 5: NativeJSONTxn beginOnce + admitStage (single, multi 2..4, >4 dynamic fallback, and mock fallback)
	t.Run("NativeJSONTxn_BeginAndStage_ValueAndFallback", func(t *testing.T) {
		// Settle any lazy post-insert COW retirement on realBudget before
		// snapshotting beforeReal so unrelated retirement does not trigger a
		// false ExternalLeases delta.
		if settleTx, err := mgr.nativeJSON.beginPooled(cols[0].name); err != nil {
			t.Fatalf("settle beginPooled: %v", err)
		} else if err := settleTx.releasePooled(); err != nil {
			t.Fatalf("settle releasePooled: %v", err)
		}
		beforeReal := realBudget.Stats()
		// 1-collection pooled txn: embedded txnLeaseVal + stageLeaseVals[0]
		tx1, err := mgr.nativeJSON.beginPooled(cols[0].name)
		if err != nil {
			t.Fatalf("beginPooled(1): %v", err)
		}
		if tx1.lease != &tx1.txnLeaseVal {
			t.Fatalf("NativeJSONTxn(1) did not bind embedded txnLeaseVal")
		}
		if err := tx1.admitStage(&tx1.bindings[0], 512); err != nil {
			t.Fatalf("admitStage(0): %v", err)
		}
		if tx1.stageLeases[0] != &tx1.stageLeaseVals[0] {
			t.Fatalf("admitStage(0) did not bind embedded stageLeaseVals[0]")
		}
		if err := tx1.admitStage(&tx1.bindings[0], 1024); err != nil {
			t.Fatalf("admitStage(0) resize: %v", err)
		}
		if err := tx1.lease.Resize(tx1.charge + 256); err != nil {
			t.Fatalf("tx1.lease.Resize: %v", err)
		}
		if err := tx1.releasePooled(); err != nil {
			t.Fatalf("releasePooled(1): %v", err)
		}

		// 5-collection txn (> nativeJSONMultiPoolMaxCount=4): slots 0..3 embedded, slot 4 dynamic fallback!
		tx5, err := mgr.nativeJSON.Begin(cols[0].name, cols[1].name, cols[2].name, cols[3].name, cols[4].name)
		if err != nil {
			t.Fatalf("Begin(5): %v", err)
		}
		if tx5.lease != &tx5.txnLeaseVal {
			t.Fatalf("NativeJSONTxn(5) did not bind embedded txnLeaseVal")
		}
		for i := 0; i < 5; i++ {
			if err := tx5.admitStage(&tx5.bindings[i], 512); err != nil {
				t.Fatalf("admitStage(%d): %v", i, err)
			}
			if i < len(tx5.stageLeaseVals) {
				if tx5.stageLeases[i] != &tx5.stageLeaseVals[i] {
					t.Fatalf("binding %d did not bind embedded stageLeaseVals[%d]", i, i)
				}
			} else if tx5.stageLeases[i] == nil {
				t.Fatalf("binding %d dynamic fallback stageLease is nil", i)
			}
		}
		if err := tx5.Close(); err != nil {
			t.Fatalf("Close(5): %v", err)
		}

		// Mock fallback allocator on admitStage (exercises AdmitNativeBytes fallback + ErrCOWCapacity unwind).
		fbAlloc := &w10_1_fallbackOnlyAllocator{budget: isoBudget}
		txFB, err := mgr.nativeJSON.Begin(cols[0].name)
		if err != nil {
			t.Fatalf("Begin(fb): %v", err)
		}
		origCore := txFB.core
		txFB.core = &w10_1_wrappedConditionalTxn{NativeConditionalTxn: origCore, alloc: fbAlloc}
		fbAlloc.failNextAdmit.Store(true)
		if err := txFB.admitStage(&txFB.bindings[0], 512); !errors.Is(err, memtable.ErrCOWCapacity) {
			t.Fatalf("expected ErrCOWCapacity on fallback admitStage, got %v", err)
		}
		if err := txFB.admitStage(&txFB.bindings[0], 512); err != nil {
			t.Fatalf("fallback admitStage: %v", err)
		}
		if txFB.stageLeases[0] == &txFB.stageLeaseVals[0] || fbAlloc.admitCalls.Load() != 2 {
			t.Fatalf("fallback admitStage unexpected state: embedded=%v calls=%d",
				txFB.stageLeases[0] == &txFB.stageLeaseVals[0], fbAlloc.admitCalls.Load())
		}
		txFB.core = origCore
		if err := txFB.Close(); err != nil {
			t.Fatalf("Close(fb): %v", err)
		}
		w10_1_assertBudgetZero(t, "admitStage fallback", isoBudget)

		afterReal := realBudget.Stats()
		if afterReal.ExternalLeases != beforeReal.ExternalLeases || afterReal.ExternalBytes != beforeReal.ExternalBytes {
			t.Fatalf("realBudget leak after NativeJSONTxn checks: before=%+v after=%+v", beforeReal, afterReal)
		}
	})

	// Site 6: StoredDocumentJSONMaterializer.syncNativeRetainLeaseLocked (embedded value lease + fallback)
	t.Run("Materializer_RetainLease_ValueAndFallback", func(t *testing.T) {
		rawCap, err := mgr.nativeJSON.db.CaptureNativeSemanticState()
		if err != nil {
			t.Fatal(err)
		}
		defer rawCap.Close()

		// Value path
		valAlloc := &w10_1_countingAllAllocator{budget: isoBudget}
		wrappedCap := &w10_1_wrappedCapture{NativeSemanticCapture: rawCap, alloc: valAlloc}
		read, err := mgr.nativeJSON.captureFromSharedCapture(wrappedCap, cols[5].name)
		if err != nil {
			t.Fatal(err)
		}
		mat := &StoredDocumentJSONMaterializer{
			documentFormat: DocumentFormatTemplateV1,
			nativeRead:     read,
		}
		if _, _, err := mat.PatchTemplateV1Document(storedTpl, []TemplateV1FieldPatch{PatchIncInt64("a", 1)}); err != nil {
			t.Fatalf("PatchTemplateV1Document: %v", err)
		}
		mat.mu.Lock()
		boundEmbedded := mat.retainLease == &mat.retainLeaseVal
		mat.mu.Unlock()
		if !boundEmbedded || valAlloc.valResizeCalls.Load() < 1 {
			t.Fatalf("expected embedded retainLeaseVal: bound=%v resize=%d admit=%d",
				boundEmbedded, valAlloc.valResizeCalls.Load(), valAlloc.admitCalls.Load())
		}
		// Explicitly verify syncNativeRetainLeaseLocked acquires via AcquireExternalResizableValue
		// with 0 AdmitNativeBytes calls when starting from want=0 -> want=2048, and includes
		// the embedded receipt overhead (matching pointer fallback coverage) on both acquire and resize.
		leaseOverhead := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
		mat.mu.Lock()
		mat.syncNativeRetainLeaseLocked(0)
		extBefore := isoBudget.Stats().ExternalBytes
		valBefore := valAlloc.valResizeCalls.Load()
		admitBefore := valAlloc.admitCalls.Load()
		if !mat.syncNativeRetainLeaseLocked(2048) {
			mat.mu.Unlock()
			t.Fatalf("syncNativeRetainLeaseLocked(2048) returned false")
		}
		extAfterAcquire := isoBudget.Stats().ExternalBytes
		if !mat.syncNativeRetainLeaseLocked(4096) {
			mat.mu.Unlock()
			t.Fatalf("syncNativeRetainLeaseLocked(4096) resize returned false")
		}
		extAfterResize := isoBudget.Stats().ExternalBytes
		if mat.syncNativeRetainLeaseLocked(^uint64(0)) {
			mat.mu.Unlock()
			t.Fatalf("syncNativeRetainLeaseLocked(maxUint64) unexpectedly succeeded")
		}
		boundAfter := mat.retainLease == &mat.retainLeaseVal
		mat.mu.Unlock()
		if !boundAfter || valAlloc.valResizeCalls.Load()-valBefore != 1 || valAlloc.admitCalls.Load()-admitBefore != 0 {
			t.Fatalf("syncNativeRetainLeaseLocked expected +1 AcquireExternalResizableValue +0 AdmitNativeBytes: bound=%v dResize=%d dAdmit=%d",
				boundAfter, valAlloc.valResizeCalls.Load()-valBefore, valAlloc.admitCalls.Load()-admitBefore)
		}
		if got := extAfterAcquire - extBefore; got != 2048+leaseOverhead {
			t.Fatalf("materializer acquire ExternalBytes delta=%d, want %d (2048 + %d overhead)", got, 2048+leaseOverhead, leaseOverhead)
		}
		if got := extAfterResize - extBefore; got != 4096+leaseOverhead {
			t.Fatalf("materializer resize ExternalBytes delta=%d, want %d (4096 + %d overhead)", got, 4096+leaseOverhead, leaseOverhead)
		}
		// ErrCOWCapacity on retain lease growth degrades gracefully without leak.
		mat.mu.Lock()
		ok := mat.syncNativeRetainLeaseLocked(isoBudget.Limits().MaxInFlightBytes + 1)
		mat.mu.Unlock()
		if ok {
			t.Fatalf("expected oversized syncNativeRetainLeaseLocked to return false")
		}
		if err := mat.Close(); err != nil {
			t.Fatalf("mat.Close: %v", err)
		}
		if err := read.Close(); err != nil {
			t.Fatalf("read.Close: %v", err)
		}
		w10_1_assertBudgetZero(t, "Materializer value path", isoBudget)

		// Fallback path
		fbAlloc := &w10_1_fallbackOnlyAllocator{budget: isoBudget}
		fbCap := &w10_1_wrappedCapture{NativeSemanticCapture: rawCap, alloc: fbAlloc}
		fbRead, err := mgr.nativeJSON.captureFromSharedCapture(fbCap, cols[5].name)
		if err != nil {
			t.Fatal(err)
		}
		fbMat := &StoredDocumentJSONMaterializer{
			documentFormat: DocumentFormatTemplateV1,
			nativeRead:     fbRead,
		}
		if _, _, err := fbMat.PatchTemplateV1Document(storedTpl, []TemplateV1FieldPatch{PatchIncInt64("a", 2)}); err != nil {
			t.Fatalf("fallback PatchTemplateV1Document: %v", err)
		}
		fbMat.mu.Lock()
		fbEmbedded := fbMat.retainLease == &fbMat.retainLeaseVal
		fbHasLease := fbMat.retainLease != nil
		fbMat.mu.Unlock()
		if fbEmbedded || !fbHasLease {
			t.Fatalf("expected fallback pointer retainLease: embedded=%v hasLease=%v", fbEmbedded, fbHasLease)
		}
		if err := fbMat.Close(); err != nil {
			t.Fatalf("fbMat.Close: %v", err)
		}
		if err := fbRead.Close(); err != nil {
			t.Fatalf("fbRead.Close: %v", err)
		}
		w10_1_assertBudgetZero(t, "Materializer fallback path", isoBudget)
	})

	// Site 7: captureNativeCatalogValue (Capture + captureCatalog)
	t.Run("CaptureCatalog_ValueAndExistingHelper", func(t *testing.T) {
		beforeReal := realBudget.Stats()
		scope, err := mgr.nativeJSON.captureCatalog(cols[0].name)
		if err != nil {
			t.Fatalf("captureCatalog: %v", err)
		}
		if scope.lease != &scope.leaseVal {
			t.Fatalf("captureCatalog did not bind embedded leaseVal")
		}
		if err := scope.Close(); err != nil {
			t.Fatalf("scope.Close: %v", err)
		}

		read, err := mgr.nativeJSON.Capture(cols[0].name)
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		if read.lease != &read.leaseVal {
			t.Fatalf("Capture did not bind embedded leaseVal")
		}
		if err := read.Close(); err != nil {
			t.Fatalf("Capture read.Close: %v", err)
		}

		// Legacy captureNativeCatalog signature remains intact for direct callers/tests.
		capLegacy, leaseLegacy, err := mgr.nativeJSON.captureNativeCatalog(cols[0].name, 128)
		if err != nil {
			t.Fatalf("captureNativeCatalog: %v", err)
		}
		if err := capLegacy.Close(); err != nil {
			t.Fatalf("capLegacy.Close: %v", err)
		}
		leaseLegacy.Close()

		afterReal := realBudget.Stats()
		if afterReal.ExternalLeases != beforeReal.ExternalLeases || afterReal.ExternalBytes != beforeReal.ExternalBytes {
			t.Fatalf("realBudget leak after captureCatalog/Capture: before=%+v after=%+v", beforeReal, afterReal)
		}
	})

	// Verify closed non-pooled handles zero their embedded COWExternalLease values
	// (so retaining a closed handle does not pin *COWBudget for GC) and stay race-free
	// across concurrent double-Close().
	t.Run("NonPooledCloseClearsEmbeddedLeasesAndDoubleCloseRaceFree", func(t *testing.T) {
		var zeroLease memtable.COWExternalLease

		// 1. NativeJSONRead (with physicalScratch) + concurrent Close race
		read, err := mgr.nativeJSON.Capture(cols[0].name)
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		if _, err := read.physicalScratch(); err != nil {
			_ = read.Close()
			t.Fatalf("physicalScratch: %v", err)
		}
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = read.Close()
			}()
		}
		wg.Wait()
		if read.leaseVal != zeroLease || read.scratchLeaseVal != zeroLease || read.lease != nil || read.scratchLease != nil {
			t.Fatalf("closed NativeJSONRead retained embedded lease state: leaseVal=%+v scratchLeaseVal=%+v", read.leaseVal, read.scratchLeaseVal)
		}

		// 2. CollectionReadView (non-pooled) + double Close
		view, err := cols[0].openNativeReadView()
		if err != nil {
			t.Fatalf("openNativeReadView: %v", err)
		}
		if err := view.Close(); err != nil {
			t.Fatalf("view.Close: %v", err)
		}
		if err := view.Close(); err != nil {
			t.Fatalf("view second Close: %v", err)
		}
		if view.nativeLeaseVal != zeroLease || view.nativeLease != nil {
			t.Fatalf("closed CollectionReadView retained embedded lease state: %+v", view.nativeLeaseVal)
		}

		// 3. NativeJSONTxn (non-pooled, with admitted stage) + concurrent Close race
		tx, err := mgr.nativeJSON.Begin(cols[0].name)
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		if err := tx.admitStage(&tx.bindings[0], 512); err != nil {
			_ = tx.Close()
			t.Fatalf("admitStage: %v", err)
		}
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = tx.Close()
			}()
		}
		wg.Wait()
		if tx.txnLeaseVal != zeroLease || tx.stageLeaseVals[0] != zeroLease || tx.lease != nil {
			t.Fatalf("closed NativeJSONTxn retained embedded lease state: txn=%+v stage0=%+v", tx.txnLeaseVal, tx.stageLeaseVals[0])
		}

		// 4. nativeCatalogScope + double Close
		scope, err := mgr.nativeJSON.captureCatalog(cols[0].name)
		if err != nil {
			t.Fatalf("captureCatalog: %v", err)
		}
		if err := scope.Close(); err != nil {
			t.Fatalf("scope.Close: %v", err)
		}
		if err := scope.Close(); err != nil {
			t.Fatalf("scope second Close: %v", err)
		}
		if scope.leaseVal != zeroLease || scope.lease != nil {
			t.Fatalf("closed nativeCatalogScope retained embedded lease state: %+v", scope.leaseVal)
		}
	})
}

func BenchmarkW10_1_OpenPooledReadViewAndNativeTxnStage(b *testing.B) {
	metas := []CollectionMeta{
		{Name: "w10_1_bench_bson", Options: CollectionOptions{DocumentFormat: DocumentFormatBSON}},
		{Name: "w10_1_bench_tpl", Options: CollectionOptions{DocumentFormat: DocumentFormatTemplateV1}},
	}
	owner, mgr, cols, _ := w7_1381_openFixture(b, metas)
	_ = owner

	doc, err := bson.Marshal(bson.D{{Key: "v", Value: int64(42)}})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := cols[0].Insert([]byte("k1"), doc); err != nil {
		b.Fatal(err)
	}
	var enc TemplateV1Encoder
	tplEnv, err := enc.EncodeDocumentJSON([]byte(`{"a":1,"b":"bench"}`))
	if err != nil {
		b.Fatal(err)
	}
	if _, err := cols[1].Insert([]byte("t1"), tplEnv); err != nil {
		b.Fatal(err)
	}
	storedTpl, err := cols[1].Get([]byte("t1"))
	if err != nil {
		b.Fatal(err)
	}

	b.Run("OpenPooledReadView", func(b *testing.B) {
		capState, err := mgr.nativeJSON.db.CaptureNativeSemanticState()
		if err != nil {
			b.Fatal(err)
		}
		defer capState.Close()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			v, err := cols[0].openNativeReadViewFromCapturePooled(capState)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := v.nativeRead.physicalScratch(); err != nil {
				b.Fatal(err)
			}
			if err := v.releasePooled(); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("BeginPooledAndAdmitStage", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tx, err := mgr.nativeJSON.beginPooled(cols[0].name)
			if err != nil {
				b.Fatal(err)
			}
			if err := tx.admitStage(&tx.bindings[0], 512); err != nil {
				_ = tx.releasePooled()
				b.Fatal(err)
			}
			if err := tx.admitStage(&tx.bindings[0], 1024); err != nil {
				_ = tx.releasePooled()
				b.Fatal(err)
			}
			if err := tx.releasePooled(); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("CaptureCatalog", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			sc, err := mgr.nativeJSON.captureCatalog(cols[0].name)
			if err != nil {
				b.Fatal(err)
			}
			if err := sc.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("MaterializerRetainLease", func(b *testing.B) {
		read, err := mgr.nativeJSON.Capture(cols[1].name)
		if err != nil {
			b.Fatal(err)
		}
		defer read.Close()
		patches := []TemplateV1FieldPatch{PatchIncInt64("a", 1)}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var mat StoredDocumentJSONMaterializer
			mat.documentFormat = DocumentFormatTemplateV1
			mat.nativeRead = read
			if _, _, err := mat.PatchTemplateV1Document(storedTpl, patches); err != nil {
				b.Fatal(err)
			}
			if err := mat.Close(); err != nil {
				b.Fatal(err)
			}
		}
	})
}
