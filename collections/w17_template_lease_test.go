package collections

import (
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/retainedalloc"
)

type w17CountingResizableAllocator struct {
	budget          *memtable.COWBudget
	admitCalls      atomic.Int64
	resizableCalls  atomic.Int64
	failResizableGt atomic.Uint64 // if non-zero, fail AcquireExternalResizableValue(n) when n >= val
}

func (a *w17CountingResizableAllocator) Limits() memtable.COWLimits { return a.budget.Limits() }

func (a *w17CountingResizableAllocator) AdmitNativeBytes(n uint64) (*memtable.COWExternalLease, error) {
	a.admitCalls.Add(1)
	return a.budget.AcquireExternal(n)
}

func (a *w17CountingResizableAllocator) AcquireRetention(n uint64) (retainedalloc.Lease, error) {
	return a.budget.AcquireRetention(n)
}

func (a *w17CountingResizableAllocator) NewNativeCOWWriter(n uint64) (*memtable.COWWriter, error) {
	return memtable.NewCOWWriter(a.budget)
}

func (a *w17CountingResizableAllocator) AcquireExternalResizableValue(n uint64) (memtable.COWExternalLease, error) {
	a.resizableCalls.Add(1)
	if limit := a.failResizableGt.Load(); limit != 0 && n >= limit {
		return memtable.COWExternalLease{}, memtable.ErrCOWCapacity
	}
	return a.budget.AcquireExternalResizableValue(n)
}

func w17NewTestBudget(t testing.TB, maxBytes uint64) *memtable.COWBudget {
	t.Helper()
	limits := memtable.DefaultCOWLimits()
	limits.MaxGenerationBytes = maxBytes
	limits.MaxTotalBytes = maxBytes
	limits.MaxInFlightBytes = maxBytes
	limits.MaxRetiredBytes = maxBytes
	b, err := memtable.NewCOWBudget(limits)
	if err != nil {
		t.Fatalf("NewCOWBudget: %v", err)
	}
	return b
}

func w17AssertNoBudgetLeak(t testing.TB, b *memtable.COWBudget, label string) {
	t.Helper()
	st := b.Stats()
	if st.ExternalBytes != 0 || st.ReservedBytes != 0 || st.ExternalLeases != 0 || st.TotalBytes != st.ControlBytes {
		t.Fatalf("%s: COWBudget leak: %+v", label, st)
	}
}

func w17SetupTwoTemplates(t testing.TB) (borrowedScanFixtureDB, *CollectionManager, *Collection, []byte, uint64, []byte, uint64) {
	t.Helper()
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 4096, DocumentFormatTemplateV1, true)
	var enc TemplateV1Encoder
	insert := func(id, raw string) ([]byte, uint64) {
		env, err := enc.EncodeDocumentJSON([]byte(raw))
		if err != nil {
			t.Fatalf("EncodeDocumentJSON(%s): %v", id, err)
		}
		if _, err := col.Insert([]byte(id), env); err != nil {
			t.Fatalf("Insert(%s): %v", id, err)
		}
		stored, err := col.Get([]byte(id))
		if err != nil {
			t.Fatalf("Get(%s): %v", id, err)
		}
		ref, err := parseTemplateV1StoredDocument(stored)
		if err != nil {
			t.Fatalf("parseTemplateV1StoredDocument(%s): %v", id, err)
		}
		return stored, ref.templateID
	}
	doc1, tplID1 := insert("k1", `{"id":1,"val":100,"tag":"alpha"}`)
	doc2, tplID2 := insert("k2", `{"id":2,"val":200,"tag":"beta","extra":"second-shape"}`)
	if tplID1 == tplID2 {
		t.Fatalf("expected distinct template IDs, both=%d", tplID1)
	}
	return owner, mgr, col, doc1, tplID1, doc2, tplID2
}

func TestW17_3_TemplateCacheLeaseEmbeddedResizableValue(t *testing.T) {
	owner, mgr, col, doc1, tplID1, doc2, tplID2 := w17SetupTwoTemplates(t)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	noopAdmit := func(uint64) error { return nil }

	t.Run("DirectAcquireAndResizePromotion", func(t *testing.T) {
		budget := w17NewTestBudget(t, 4<<20)
		defer budget.Close()
		alloc := &w17CountingResizableAllocator{budget: budget}

		read, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		defer func() {
			if err := read.Close(); err != nil {
				t.Fatalf("read.Close: %v", err)
			}
		}()

		read.mu.Lock()
		if _, sErr := read.physicalScratch(); sErr != nil {
			read.mu.Unlock()
			t.Fatalf("prime physicalScratch: %v", sErr)
		}
		origCapture := read.capture
		read.capture = &w9MockCaptureWithAllocator{NativeSemanticCapture: origCapture, alloc: alloc}
		tpl1, cached1, err := read.cachedTemplateV1WithLeaseLocked(tplID1, noopAdmit, nil)
		if err != nil || !cached1 || tpl1 == nil || tpl1.id != tplID1 {
			read.mu.Unlock()
			t.Fatalf("1st cachedTemplateV1WithLeaseLocked = (%v, %v, %v)", tpl1, cached1, err)
		}
		if alloc.resizableCalls.Load() != 1 || alloc.admitCalls.Load() != 0 {
			read.mu.Unlock()
			t.Fatalf("alloc counts = (resizable=%d, admit=%d), want (1, 0)", alloc.resizableCalls.Load(), alloc.admitCalls.Load())
		}
		if read.templateCacheLease != &read.templateCacheLeaseVal {
			read.mu.Unlock()
			t.Fatalf("expected embedded templateCacheLease pointer to &read.templateCacheLeaseVal")
		}
		charge1 := nativeTemplateRetainedCharge(tpl1)
		if st := budget.Stats(); st.ExternalBytes != charge1 || st.ExternalLeases != 1 {
			read.mu.Unlock()
			t.Fatalf("after inline admit budget stats = %+v, want ExternalBytes=%d ExternalLeases=1", st, charge1)
		}

		// Second distinct template triggers Resize promotion into templateCache map.
		tpl2, cached2, err := read.cachedTemplateV1WithLeaseLocked(tplID2, noopAdmit, nil)
		if err != nil || !cached2 || tpl2 == nil || tpl2.id != tplID2 {
			read.mu.Unlock()
			t.Fatalf("2nd cachedTemplateV1WithLeaseLocked = (%v, %v, %v)", tpl2, cached2, err)
		}
		if alloc.resizableCalls.Load() != 1 || alloc.admitCalls.Load() != 0 {
			read.mu.Unlock()
			t.Fatalf("promotion alloc counts = (resizable=%d, admit=%d), want (1, 0)", alloc.resizableCalls.Load(), alloc.admitCalls.Load())
		}
		if read.templateCacheLease != &read.templateCacheLeaseVal || len(read.templateCache) != 2 {
			read.mu.Unlock()
			t.Fatalf("promotion did not keep embedded lease or len=2 (len=%d)", len(read.templateCache))
		}
		wantTotal := charge1 + memtable.COWAllocationCharge(128) + nativeTemplateRetainedCharge(tpl2)
		if st := budget.Stats(); st.ExternalBytes != wantTotal || st.ExternalLeases != 1 {
			read.mu.Unlock()
			t.Fatalf("after promotion budget stats = %+v, want ExternalBytes=%d ExternalLeases=1", st, wantTotal)
		}
		read.mu.Unlock()

		// Confirm templateJSONAppend fast-path Resize works through the embedded lease.
		js1, err := read.templateJSONAppend(make([]byte, 0, 128), doc1)
		if err != nil {
			t.Fatalf("templateJSONAppend(doc1): %v", err)
		}
		var m1 map[string]any
		if err := json.Unmarshal(js1, &m1); err != nil || m1["tag"] != "alpha" {
			t.Fatalf("unexpected doc1 JSON: %s err=%v", js1, err)
		}
		js2, err := read.templateJSONAppend(make([]byte, 0, 128), doc2)
		if err != nil {
			t.Fatalf("templateJSONAppend(doc2): %v", err)
		}
		var m2 map[string]any
		if err := json.Unmarshal(js2, &m2); err != nil || m2["extra"] != "second-shape" {
			t.Fatalf("unexpected doc2 JSON: %s err=%v", js2, err)
		}

		// detachTemplateCache must copy out the embedded lease and zero the struct slot.
		read.mu.Lock()
		detached := read.detachTemplateCache()
		embeddedAddr := &read.templateCacheLeaseVal
		slotZero := read.templateCacheLeaseVal == (memtable.COWExternalLease{})
		cleared := read.templateCacheLease == nil && !read.inlineTplSet && read.templateCache == nil
		read.capture = origCapture
		read.mu.Unlock()
		if detached == nil || detached == embeddedAddr || !slotZero || !cleared {
			t.Fatalf("detachTemplateCache invariant failed: detached=%p embedded=%p slotZero=%v cleared=%v",
				detached, embeddedAddr, slotZero, cleared)
		}
		detached.Close()
		w17AssertNoBudgetLeak(t, budget, "DirectAcquireAndResizePromotion")
	})

	t.Run("TempLeaseTransferSingleAcquire", func(t *testing.T) {
		budget := w17NewTestBudget(t, 4<<20)
		defer budget.Close()
		alloc := &w17CountingResizableAllocator{budget: budget}

		read, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		read.mu.Lock()
		if _, sErr := read.physicalScratch(); sErr != nil {
			read.mu.Unlock()
			t.Fatalf("prime physicalScratch: %v", sErr)
		}
		origCapture := read.capture
		read.capture = &w9MockCaptureWithAllocator{NativeSemanticCapture: origCapture, alloc: alloc}
		read.mu.Unlock()

		tpl1, cached1, err := read.lookupTemplateV1Cached(tplID1)
		if err != nil || !cached1 || tpl1 == nil || tpl1.id != tplID1 {
			t.Fatalf("lookupTemplateV1Cached(tplID1) = (%v, %v, %v)", tpl1, cached1, err)
		}
		if alloc.resizableCalls.Load() != 1 || alloc.admitCalls.Load() != 0 {
			t.Fatalf("temp transfer alloc counts = (resizable=%d, admit=%d), want (1, 0)", alloc.resizableCalls.Load(), alloc.admitCalls.Load())
		}
		read.mu.Lock()
		if read.templateCacheLease != &read.templateCacheLeaseVal {
			read.mu.Unlock()
			t.Fatalf("expected tempLease transfer into embedded slot")
		}
		charge1 := nativeTemplateRetainedCharge(tpl1)
		if st := budget.Stats(); st.ExternalBytes != charge1 || st.ExternalLeases != 1 {
			read.mu.Unlock()
			t.Fatalf("post-transfer budget stats = %+v, want ExternalBytes=%d ExternalLeases=1", st, charge1)
		}
		read.capture = origCapture
		read.mu.Unlock()

		// Verify Close() uses zero-alloc path and releases embedded lease cleanly.
		if err := read.Close(); err != nil {
			t.Fatalf("read.Close: %v", err)
		}
		if read.templateCacheLease != nil || read.templateCacheLeaseVal != (memtable.COWExternalLease{}) {
			t.Fatalf("Close left non-zero templateCacheLease state")
		}
		w17AssertNoBudgetLeak(t, budget, "TempLeaseTransferSingleAcquire")
	})

	t.Run("FallbackAllocatorWithoutResizableValue", func(t *testing.T) {
		budget := w17NewTestBudget(t, 4<<20)
		defer budget.Close()
		alloc := &w9MockFallbackAllocator{budget: budget}

		read, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		defer func() {
			if err := read.Close(); err != nil {
				t.Fatalf("read.Close: %v", err)
			}
		}()

		read.mu.Lock()
		if _, sErr := read.physicalScratch(); sErr != nil {
			read.mu.Unlock()
			t.Fatalf("prime physicalScratch: %v", sErr)
		}
		origCapture := read.capture
		read.capture = &w9MockCaptureWithAllocator{NativeSemanticCapture: origCapture, alloc: alloc}
		tpl1, cached1, err := read.cachedTemplateV1WithLeaseLocked(tplID1, noopAdmit, nil)
		if err != nil || !cached1 || tpl1 == nil {
			read.mu.Unlock()
			t.Fatalf("fallback 1st lookup = (%v, %v, %v)", tpl1, cached1, err)
		}
		if alloc.admitCalls.Load() != 1 {
			read.mu.Unlock()
			t.Fatalf("fallback admitCalls = %d, want 1", alloc.admitCalls.Load())
		}
		leasePtr := read.templateCacheLease
		if leasePtr == nil || leasePtr == &read.templateCacheLeaseVal {
			read.mu.Unlock()
			t.Fatalf("fallback must store heap lease pointer, not embedded address")
		}
		tpl2, cached2, err := read.cachedTemplateV1WithLeaseLocked(tplID2, noopAdmit, nil)
		if err != nil || !cached2 || tpl2 == nil || len(read.templateCache) != 2 {
			read.mu.Unlock()
			t.Fatalf("fallback 2nd lookup = (%v, %v, %v) len=%d", tpl2, cached2, err, len(read.templateCache))
		}
		detached := read.detachTemplateCache()
		read.capture = origCapture
		read.mu.Unlock()
		if detached != leasePtr {
			t.Fatalf("fallback detachTemplateCache returned different pointer: got=%p want=%p", detached, leasePtr)
		}
		detached.Close()
		w17AssertNoBudgetLeak(t, budget, "FallbackAllocatorWithoutResizableValue")
	})

	t.Run("ErrCOWCapacityZeroLeak", func(t *testing.T) {
		budget := w17NewTestBudget(t, 4<<20)
		defer budget.Close()
		alloc := &w17CountingResizableAllocator{budget: budget}
		alloc.failResizableGt.Store(1)

		read, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		defer func() {
			if err := read.Close(); err != nil {
				t.Fatalf("read.Close: %v", err)
			}
		}()

		read.mu.Lock()
		if _, sErr := read.physicalScratch(); sErr != nil {
			read.mu.Unlock()
			t.Fatalf("prime physicalScratch: %v", sErr)
		}
		origCapture := read.capture
		read.capture = &w9MockCaptureWithAllocator{NativeSemanticCapture: origCapture, alloc: alloc}
		tpl1, cached1, err := read.cachedTemplateV1WithLeaseLocked(tplID1, noopAdmit, nil)
		if err != nil || tpl1 == nil || cached1 {
			read.capture = origCapture
			read.mu.Unlock()
			t.Fatalf("refused direct acquire = (%v, cached=%v, err=%v), want (tpl1, false, nil)", tpl1, cached1, err)
		}
		if read.inlineTplSet || read.templateCache != nil || read.templateCacheLease != nil || read.templateCacheLeaseVal != (memtable.COWExternalLease{}) {
			read.capture = origCapture
			read.mu.Unlock()
			t.Fatalf("refused direct acquire polluted cache state")
		}
		charge1 := nativeTemplateRetainedCharge(tpl1)

		// Tight real COWBudget where temp read fits but Resize(charge1) for transfer fails.
		alloc.failResizableGt.Store(0)
		var drain []*memtable.COWExternalLease
		releaseDrain := func() {
			for _, d := range drain {
				d.Close()
			}
			drain = nil
		}
		// Leave headroom strictly below charge1 by draining the budget.
		var probe nativeResizableTempLease
		if pErr := probe.acquire(alloc); pErr != nil {
			read.capture = origCapture
			read.mu.Unlock()
			t.Fatalf("probe.acquire: %v", pErr)
		}
		if _, pErr := read.readTemplateV1WithTempLeaseLocked(tplID1, &probe); pErr != nil {
			probe.close()
			read.capture = origCapture
			read.mu.Unlock()
			t.Fatalf("probe read: %v", pErr)
		}
		tempCharge := probe.charge
		probe.close()
		if charge1 > tempCharge {
			target := tempCharge
			for step := uint64(512 << 10); step >= 32; step >>= 1 {
				for {
					st := budget.Stats()
					if budget.Limits().MaxTotalBytes <= st.TotalBytes {
						break
					}
					rem := budget.Limits().MaxTotalBytes - st.TotalBytes
					if rem <= target || rem-step < target {
						break
					}
					d, dErr := budget.AcquireExternal(step)
					if dErr != nil {
						break
					}
					drain = append(drain, d)
				}
			}
			var tempLease nativeResizableTempLease
			if lErr := tempLease.acquire(alloc); lErr == nil {
				got, cached, gErr := read.cachedTemplateV1WithLeaseLocked(tplID1, nil, &tempLease)
				tempLease.close()
				if gErr != nil || got == nil || cached {
					releaseDrain()
					read.capture = origCapture
					read.mu.Unlock()
					t.Fatalf("tight temp transfer = (%v, cached=%v, err=%v), want (tpl1, false, nil)", got, cached, gErr)
				}
				if read.inlineTplSet || read.templateCacheLease != nil || read.templateCacheLeaseVal != (memtable.COWExternalLease{}) {
					releaseDrain()
					read.capture = origCapture
					read.mu.Unlock()
					t.Fatalf("refused temp transfer polluted cache state")
				}
			}
			releaseDrain()
		}
		read.capture = origCapture
		read.mu.Unlock()
		w17AssertNoBudgetLeak(t, budget, "ErrCOWCapacityZeroLeak")
	})
}

func TestW17_3_TemplateCacheLeaseDetachRace(t *testing.T) {
	owner, mgr, col, _, tplID1, _, tplID2 := w17SetupTwoTemplates(t)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	budget := w17NewTestBudget(t, 4<<20)
	defer budget.Close()
	alloc := &w17CountingResizableAllocator{budget: budget}

	read, err := col.nativeJSON.Capture(col.name)
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	read.mu.Lock()
	if _, sErr := read.physicalScratch(); sErr != nil {
		read.mu.Unlock()
		t.Fatalf("prime physicalScratch: %v", sErr)
	}
	origCapture := read.capture
	read.capture = &w9MockCaptureWithAllocator{NativeSemanticCapture: origCapture, alloc: alloc}
	read.mu.Unlock()

	noopAdmit := func(uint64) error { return nil }
	const workers = 4
	const iters = 150
	var wg sync.WaitGroup
	// Concurrent detachTemplateCache callers (exact collections/api.go:1150-1158 pattern:
	// unlock read.mu, then Close the returned standalone *COWExternalLease while read is live).
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				read.mu.Lock()
				lease := read.detachTemplateCache()
				read.mu.Unlock()
				if lease != nil {
					lease.Close()
				}
			}
		}()
	}
	// Concurrent lookupTemplateV1Cached + cachedTemplateV1WithLeaseLocked callers.
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				if i%3 == 0 {
					read.mu.Lock()
					_, _, err := read.cachedTemplateV1WithLeaseLocked(id, noopAdmit, nil)
					read.mu.Unlock()
					if err != nil {
						t.Errorf("cachedTemplateV1WithLeaseLocked(%d): %v", id, err)
						return
					}
				} else {
					if _, _, err := read.lookupTemplateV1Cached(id); err != nil {
						t.Errorf("lookupTemplateV1Cached(%d): %v", id, err)
						return
					}
				}
			}
		}([]uint64{tplID1, tplID2}[w&1])
	}
	wg.Wait()

	read.mu.Lock()
	if lease := read.detachTemplateCache(); lease != nil {
		lease.Close()
	}
	read.capture = origCapture
	read.mu.Unlock()
	if err := read.Close(); err != nil {
		t.Fatalf("read.Close: %v", err)
	}
	w17AssertNoBudgetLeak(t, budget, "TemplateCacheLeaseDetachRace")
}

func TestW17_3_TemplateCacheLeasePooledReuse(t *testing.T) {
	owner, mgr, col, doc1, tplID1, _, tplID2 := w17SetupTwoTemplates(t)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	budget := w17NewTestBudget(t, 4<<20)
	defer budget.Close()
	alloc := &w17CountingResizableAllocator{budget: budget}

	sharedCap, err := col.nativeJSON.db.CaptureNativeSemanticState()
	if err != nil {
		t.Fatalf("CaptureNativeSemanticState: %v", err)
	}
	defer func() { _ = sharedCap.Close() }()

	for i := 0; i < 32; i++ {
		read, err := col.nativeJSON.captureFromSharedCapturePooled(sharedCap, col.name)
		if err != nil {
			t.Fatalf("iter %d captureFromSharedCapturePooled: %v", i, err)
		}
		if read.templateCacheLease != nil || read.templateCacheLeaseVal != (memtable.COWExternalLease{}) {
			t.Fatalf("iter %d pooled read had stale templateCacheLease state", i)
		}
		read.mu.Lock()
		if _, sErr := read.physicalScratch(); sErr != nil {
			read.mu.Unlock()
			t.Fatalf("prime physicalScratch: %v", sErr)
		}
		origCapture := read.capture
		read.capture = &w9MockCaptureWithAllocator{NativeSemanticCapture: origCapture, alloc: alloc}
		read.mu.Unlock()

		if _, cached, err := read.lookupTemplateV1Cached(tplID1); err != nil || !cached {
			t.Fatalf("iter %d lookup(tplID1): cached=%v err=%v", i, cached, err)
		}
		if i%2 == 1 {
			if _, cached, err := read.lookupTemplateV1Cached(tplID2); err != nil || !cached {
				t.Fatalf("iter %d lookup(tplID2): cached=%v err=%v", i, cached, err)
			}
		}
		if _, err := read.templateJSONAppend(make([]byte, 0, 128), doc1); err != nil {
			t.Fatalf("iter %d templateJSONAppend: %v", i, err)
		}
		read.mu.Lock()
		read.capture = origCapture
		read.mu.Unlock()
		if err := read.releasePooled(); err != nil {
			t.Fatalf("iter %d releasePooled: %v", i, err)
		}
		w17AssertNoBudgetLeak(t, budget, "TemplateCacheLeasePooledReuse")
	}
}

func BenchmarkW17_3_TemplateCacheMissAdmit(b *testing.B) {
	owner, mgr, col, _, tplID1, _, _ := w17SetupTwoTemplates(b)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	budget := w17NewTestBudget(b, 4<<20)
	defer budget.Close()

	run := func(b *testing.B, alloc backenddb.NativeSemanticAllocator) {
		read, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			b.Fatalf("Capture: %v", err)
		}
		defer func() { _ = read.Close() }()

		read.mu.Lock()
		if _, sErr := read.physicalScratch(); sErr != nil {
			read.mu.Unlock()
			b.Fatalf("prime physicalScratch: %v", sErr)
		}
		origCapture := read.capture
		read.capture = &w9MockCaptureWithAllocator{NativeSemanticCapture: origCapture, alloc: alloc}
		defer func() {
			if l := read.clearTemplateCacheFieldsLocked(); l != nil {
				l.Close()
			}
			read.capture = origCapture
			read.mu.Unlock()
		}()

		noopAdmit := func(uint64) error { return nil }
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, cached, err := read.cachedTemplateV1WithLeaseLocked(tplID1, noopAdmit, nil); err != nil || !cached {
				b.Fatalf("cachedTemplateV1WithLeaseLocked: cached=%v err=%v", cached, err)
			}
			l := read.clearTemplateCacheFieldsLocked()
			clearVal := l == &read.templateCacheLeaseVal
			if l != nil {
				l.Close()
			}
			if clearVal {
				read.templateCacheLeaseVal = memtable.COWExternalLease{}
			}
		}
	}

	b.Run("EmbeddedResizableValue", func(b *testing.B) {
		run(b, &w17CountingResizableAllocator{budget: budget})
	})
	b.Run("FallbackAdmitNativeBytes", func(b *testing.B) {
		run(b, &w9MockFallbackAllocator{budget: budget})
	})
}
