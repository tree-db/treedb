package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/retainedalloc"
)

func TestW12_1_NativeJSONReadInlineTemplateSlot(t *testing.T) {
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	var enc TemplateV1Encoder
	insertDoc := func(id, rawJSON string) ([]byte, uint64) {
		t.Helper()
		env, err := enc.EncodeDocumentJSON([]byte(rawJSON))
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

	doc1, tplID1 := insertDoc("k1", `{"id":1,"val":100,"tag":"alpha"}`)
	doc2, tplID2 := insertDoc("k2", `{"id":2,"val":200,"tag":"beta","extra":"second-shape"}`)
	if tplID1 == tplID2 {
		t.Fatalf("expected distinct template IDs, both=%d", tplID1)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	t.Run("SingleTemplateInlineSlotAndPromotion", func(t *testing.T) {
		read, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		defer func() {
			if err := read.Close(); err != nil {
				t.Fatalf("read.Close: %v", err)
			}
		}()

		// 1st template lookup populates inline slot without allocating templateCache map.
		tpl1, cached1, err := read.lookupTemplateV1Cached(tplID1)
		if err != nil || !cached1 || tpl1 == nil || tpl1.id != tplID1 {
			t.Fatalf("1st lookupTemplateV1Cached(%d) = (%v, %v, %v)", tplID1, tpl1, cached1, err)
		}
		read.mu.Lock()
		if !read.inlineTplSet || read.inlineTplID != tplID1 || read.inlineTpl != tpl1 {
			read.mu.Unlock()
			t.Fatalf("expected inline slot populated for tplID1=%d", tplID1)
		}
		if read.templateCache != nil {
			read.mu.Unlock()
			t.Fatalf("expected templateCache map to remain nil for single template, got len=%d", len(read.templateCache))
		}
		wantCharge1 := nativeTemplateRetainedCharge(tpl1)
		if read.templateCacheLease == nil || read.templateCacheBytes != wantCharge1 || read.templateCacheRetainedBytes != wantCharge1 {
			gotBytes, gotRetained, hasLease := read.templateCacheBytes, read.templateCacheRetainedBytes, read.templateCacheLease != nil
			read.mu.Unlock()
			t.Fatalf("unexpected 1st slot lease accounting: lease=%v bytes=%d retained=%d want=%d", hasLease, gotBytes, gotRetained, wantCharge1)
		}
		read.mu.Unlock()

		// Repeated lookups hit inline slot with 0 allocs and return identical pointer.
		allocs := testing.AllocsPerRun(50, func() {
			got, ok, lErr := read.lookupTemplateV1Cached(tplID1)
			if lErr != nil || !ok || got != tpl1 {
				t.Fatalf("repeat lookupTemplateV1Cached(%d) = (%v, %v, %v)", tplID1, got, ok, lErr)
			}
		})
		if allocs != 0 {
			t.Fatalf("repeat single-template lookup allocs = %.1f, want 0", allocs)
		}

		// templateJSONAppend fast path works with inline slot without allocating templateCache map.
		js1, err := read.templateJSONAppend(make([]byte, 0, 128), doc1)
		if err != nil {
			t.Fatalf("templateJSONAppend(doc1): %v", err)
		}
		var m1 map[string]any
		if err := json.Unmarshal(js1, &m1); err != nil || m1["tag"] != "alpha" {
			t.Fatalf("unexpected doc1 JSON: %s err=%v", js1, err)
		}
		read.mu.Lock()
		if read.templateCache != nil {
			read.mu.Unlock()
			t.Fatalf("templateJSONAppend unexpectedly allocated templateCache map for 1 template")
		}
		prePromoteBytes := read.templateCacheBytes
		prePromoteRetained := read.templateCacheRetainedBytes
		read.mu.Unlock()

		// 2nd distinct template ID promotes inline slot + 2nd entry into map with exact map+entry charge.
		tpl2, cached2, err := read.lookupTemplateV1Cached(tplID2)
		if err != nil || !cached2 || tpl2 == nil || tpl2.id != tplID2 {
			t.Fatalf("2nd lookupTemplateV1Cached(%d) = (%v, %v, %v)", tplID2, tpl2, cached2, err)
		}
		wantAdd := memtable.COWAllocationCharge(128) + nativeTemplateRetainedCharge(tpl2)
		read.mu.Lock()
		if read.templateCache == nil || len(read.templateCache) != 2 {
			gotLen := len(read.templateCache)
			read.mu.Unlock()
			t.Fatalf("expected promoted templateCache len=2, got %d", gotLen)
		}
		if read.templateCache[tplID1] != tpl1 || read.templateCache[tplID2] != tpl2 {
			read.mu.Unlock()
			t.Fatalf("promoted templateCache missing expected entries")
		}
		if read.templateCacheBytes != prePromoteBytes+wantAdd || read.templateCacheRetainedBytes != prePromoteRetained+wantAdd {
			gotB, gotR := read.templateCacheBytes, read.templateCacheRetainedBytes
			read.mu.Unlock()
			t.Fatalf("post-promotion bytes=(%d,%d) want=(%d,%d)", gotB, gotR, prePromoteBytes+wantAdd, prePromoteRetained+wantAdd)
		}
		read.mu.Unlock()

		// Verify doc2 JSON materialization after promotion.
		js2, err := read.templateJSONAppend(make([]byte, 0, 128), doc2)
		if err != nil {
			t.Fatalf("templateJSONAppend(doc2): %v", err)
		}
		var m2 map[string]any
		if err := json.Unmarshal(js2, &m2); err != nil || m2["extra"] != "second-shape" {
			t.Fatalf("unexpected doc2 JSON: %s err=%v", js2, err)
		}

		// detachTemplateCache clears all inline + map fields cleanly.
		read.mu.Lock()
		lease := read.detachTemplateCache()
		if read.inlineTplID != 0 || read.inlineTpl != nil || read.inlineTplSet ||
			read.templateCache != nil || read.templateCacheLease != nil ||
			read.templateCacheBytes != 0 || read.templateCacheRetainedBytes != 0 {
			read.mu.Unlock()
			t.Fatalf("detachTemplateCache left stale fields")
		}
		read.mu.Unlock()
		if lease == nil {
			t.Fatalf("expected non-nil lease returned by detachTemplateCache")
		}
		lease.Close()
	})

	t.Run("TightCOWBudgetRefusalParity", func(t *testing.T) {
		read, err := col.nativeJSON.Capture(col.name)
		if err != nil {
			t.Fatalf("Capture: %v", err)
		}
		defer func() {
			if err := read.Close(); err != nil {
				t.Fatalf("read.Close: %v", err)
			}
		}()

		// Measure exact retained charge for tpl1 & tpl2, then detach.
		tpl1Measure, _, err := read.lookupTemplateV1Cached(tplID1)
		if err != nil {
			t.Fatalf("measure tpl1: %v", err)
		}
		tpl2Measure, _, err := read.lookupTemplateV1Cached(tplID2)
		if err != nil {
			t.Fatalf("measure tpl2: %v", err)
		}
		charge2 := nativeTemplateRetainedCharge(tpl2Measure)
		promoteAdd := memtable.COWAllocationCharge(128) + charge2
		_ = tpl1Measure
		read.mu.Lock()
		if l := read.detachTemplateCache(); l != nil {
			l.Close()
		}
		read.mu.Unlock()

		limits := memtable.DefaultCOWLimits()
		limits.MaxGenerationBytes = 1 << 20
		limits.MaxTotalBytes = 1 << 20
		limits.MaxInFlightBytes = 1 << 20
		limits.MaxRetiredBytes = 1 << 20
		budget, err := memtable.NewCOWBudget(limits)
		if err != nil {
			t.Fatalf("NewCOWBudget: %v", err)
		}
		defer budget.Close()

		// Case A: budget allows temporary lookup lease, but refuses 1st inline slot admission.
		mockAlloc := &w12_1_BudgetAllocator{budget: budget, failAdmit: true}
		read.mu.Lock()
		origCapture := read.capture
		read.capture = &w12_1_CaptureWithAllocator{NativeSemanticCapture: origCapture, alloc: mockAlloc}
		read.mu.Unlock()
		defer func() {
			read.mu.Lock()
			if l := read.detachTemplateCache(); l != nil {
				l.Close()
			}
			read.capture = origCapture
			read.mu.Unlock()
		}()

		read.mu.Lock()
		var tmpLease nativeResizableTempLease
		if lErr := tmpLease.acquire(mockAlloc); lErr != nil {
			read.mu.Unlock()
			t.Fatalf("tmpLease acquire: %v", lErr)
		}
		got1, cached1, err := read.cachedTemplateV1WithLeaseLocked(tplID1, tmpLease.admit, nil)
		tmpLease.close()
		read.mu.Unlock()
		if err != nil || got1 == nil || got1.id != tplID1 || cached1 {
			t.Fatalf("tight 1st lookup = (%v, cached=%v, err=%v), want (tpl1, false, nil)", got1, cached1, err)
		}
		read.mu.Lock()
		if read.inlineTplSet || read.templateCache != nil || read.templateCacheLease != nil {
			read.mu.Unlock()
			t.Fatalf("expected empty cache after refused 1st admission")
		}
		read.mu.Unlock()

		// Measure exact temp lease peak for tpl2 (with failAdmit=true) so Case B
		// leaves strictly >= tempPeak and < tempPeak + promoteAdd headroom.
		read.mu.Lock()
		var probeLease nativeResizableTempLease
		if pErr := probeLease.acquire(mockAlloc); pErr != nil {
			read.mu.Unlock()
			t.Fatalf("probe acquire: %v", pErr)
		}
		got2Probe, err := read.readTemplateV1WithTempLeaseLocked(tplID2, &probeLease)
		tempPeak2 := probeLease.charge + memtable.COWAllocationCharge(uint64(unsafe.Sizeof(memtable.COWExternalLease{})))
		probeLease.close()
		read.mu.Unlock()
		if err != nil || got2Probe == nil {
			t.Fatalf("probe 2nd lookup = (%v, err=%v)", got2Probe, err)
		}
		if mockAlloc.maxTotalDelta > tempPeak2 {
			tempPeak2 = mockAlloc.maxTotalDelta
		}
		if tempPeak2 == 0 {
			tempPeak2 = charge2
		}

		// Case B: admit 1st inline slot, then drain budget so 2nd template temp read fits
		// while promotion Resize (mapOverhead + charge2) fails with ErrCOWCapacity.
		mockAlloc.failAdmit = false
		got1b, cached1b, err := read.lookupTemplateV1Cached(tplID1)
		if err != nil || !cached1b || got1b == nil {
			t.Fatalf("admitted 1st lookup = (%v, cached=%v, err=%v)", got1b, cached1b, err)
		}
		var drainLeases []*memtable.COWExternalLease
		releaseDrains := func() {
			for _, l := range drainLeases {
				l.Close()
			}
			drainLeases = nil
		}
		defer releaseDrains()
		// Leave headroom = tempPeak2 + promoteAdd/2: always enough for temp read lease,
		// strictly less than tempPeak2 + promoteAdd so promotion Resize is refused.
		targetHeadroom := tempPeak2 + promoteAdd/2
		for step := uint64(512 << 10); step >= 32; step >>= 1 {
			for {
				st := budget.Stats()
				rem := uint64(0)
				if limits.MaxTotalBytes > st.TotalBytes {
					rem = limits.MaxTotalBytes - st.TotalBytes
				}
				if rem <= targetHeadroom || rem-step < targetHeadroom-32 {
					break
				}
				l, lErr := budget.AcquireExternal(step)
				if lErr != nil {
					break
				}
				drainLeases = append(drainLeases, l)
			}
		}
		got2, cached2, err := read.lookupTemplateV1Cached(tplID2)
		if err != nil || got2 == nil || got2.id != tplID2 {
			t.Fatalf("2nd lookup under tight budget failed: (%v, %v, %v)", got2, cached2, err)
		}
		if cached2 {
			t.Fatalf("expected 2nd template promotion refused under tight headroom (promoteAdd=%d)", promoteAdd)
		}
		read.mu.Lock()
		if read.templateCache != nil || !read.inlineTplSet || read.inlineTplID != tplID1 {
			read.mu.Unlock()
			t.Fatalf("refused promotion corrupted inline slot: inlineSet=%v inlineID=%d mapNil=%v",
				read.inlineTplSet, read.inlineTplID, read.templateCache == nil)
		}
		if l := read.detachTemplateCache(); l != nil {
			l.Close()
		}
		read.mu.Unlock()
		releaseDrains()
		if st := budget.Stats(); st.ExternalBytes != 0 || st.ExternalLeases != 0 || st.TotalBytes != st.ControlBytes {
			t.Fatalf("COWBudget leak after detachTemplateCache: %+v", st)
		}
	})
}

type w12_1_BudgetAllocator struct {
	budget        *memtable.COWBudget
	failAdmit     bool
	maxTotalDelta uint64
}

func (a *w12_1_BudgetAllocator) recordPeak() {
	st := a.budget.Stats()
	if st.TotalBytes > st.ControlBytes {
		delta := st.TotalBytes - st.ControlBytes
		if delta > a.maxTotalDelta {
			a.maxTotalDelta = delta
		}
	}
}

func (a *w12_1_BudgetAllocator) Limits() memtable.COWLimits { return a.budget.Limits() }

func (a *w12_1_BudgetAllocator) AdmitNativeBytes(bytes uint64) (*memtable.COWExternalLease, error) {
	if a.failAdmit {
		a.recordPeak()
		return nil, memtable.ErrCOWCapacity
	}
	l, err := a.budget.AcquireExternal(bytes)
	a.recordPeak()
	return l, err
}

func (a *w12_1_BudgetAllocator) AcquireRetention(n uint64) (retainedalloc.Lease, error) {
	return a.budget.AcquireRetention(n)
}

func (a *w12_1_BudgetAllocator) NewNativeCOWWriter(n uint64) (*memtable.COWWriter, error) {
	return memtable.NewCOWWriter(a.budget)
}

func (a *w12_1_BudgetAllocator) AcquireExternalResizableValue(bytes uint64) (memtable.COWExternalLease, error) {
	if a.failAdmit && bytes > 0 {
		a.recordPeak()
		return memtable.COWExternalLease{}, memtable.ErrCOWCapacity
	}
	p, err := a.budget.AcquireExternal(bytes)
	if err != nil {
		return memtable.COWExternalLease{}, err
	}
	a.recordPeak()
	return *p, nil
}

type w12_1_CaptureWithAllocator struct {
	backenddb.NativeSemanticCapture
	alloc *w12_1_BudgetAllocator
}

func (c *w12_1_CaptureWithAllocator) NativeAllocator() backenddb.NativeSemanticAllocator {
	return c.alloc
}

func TestW12_1_PatchScratchPoolDoesNotBloatTransaction(t *testing.T) {
	// 1. Verify StoredDocumentJSONMaterializer holds a pointer *TemplateV1PatchScratch
	// rather than embedding TemplateV1PatchScratch by value, shrinking Transaction{}.
	scratchSize := unsafe.Sizeof(TemplateV1PatchScratch{})
	ptrSize := unsafe.Sizeof((*TemplateV1PatchScratch)(nil))
	if scratchSize <= ptrSize {
		t.Fatalf("unexpected sizes: scratch=%d ptr=%d", scratchSize, ptrSize)
	}
	var matZero StoredDocumentJSONMaterializer
	if unsafe.Sizeof(matZero.patchScratch) != ptrSize {
		t.Fatalf("StoredDocumentJSONMaterializer.patchScratch size=%d want pointer size %d", unsafe.Sizeof(matZero.patchScratch), ptrSize)
	}
	txSize := unsafe.Sizeof(Transaction{})
	matSize := unsafe.Sizeof(StoredDocumentJSONMaterializer{})
	t.Logf("sizes: Transaction=%d StoredDocumentJSONMaterializer=%d TemplateV1PatchScratch=%d", txSize, matSize, scratchSize)
	// Before W12-1, StoredDocumentJSONMaterializer embedded 248-byte TemplateV1PatchScratch.
	// With *TemplateV1PatchScratch, StoredDocumentJSONMaterializer must stay strictly below 448 B.
	if matSize >= 448 {
		t.Fatalf("StoredDocumentJSONMaterializer bloated: got %d bytes, want < 448", matSize)
	}

	// 2. Verify lazy acquisition on first PatchTemplateV1DocumentInto, clean release on Close(),
	// and zero data races under concurrent materializer use.
	_, _, col := w11_4_openTemplateNativeFixture(t, false)
	for i := int64(1); i <= 16; i++ {
		if _, err := col.Insert(w11_4_encodeRowKey(i), w11_4_makeRowDoc(t, i, 1000+i, "init", true)); err != nil {
			t.Fatalf("Insert(%d): %v", i, err)
		}
	}

	// Single-materializer lifecycle check.
	doc1, found, err := col.GetInto(w11_4_encodeRowKey(1), nil)
	if err != nil || !found {
		t.Fatalf("GetInto(1): found=%v err=%v", found, err)
	}
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	if mat.patchScratch != nil {
		t.Fatalf("expected lazy nil patchScratch before first PatchTemplateV1DocumentInto")
	}
	var dst [256]byte
	out, chg, err := mat.PatchTemplateV1DocumentInto(dst[:0], doc1, []TemplateV1FieldPatch{PatchIncInt64("balance", 5)})
	if err != nil || !chg || len(out) == 0 {
		t.Fatalf("PatchTemplateV1DocumentInto: chg=%v len=%d err=%v", chg, len(out), err)
	}
	if mat.patchScratch == nil || mat.patchScratch == &emptyTemplateV1PatchScratch {
		t.Fatalf("expected non-nil pooled patchScratch after PatchTemplateV1DocumentInto")
	}
	if err := mat.Close(); err != nil {
		t.Fatalf("mat.Close: %v", err)
	}
	if mat.patchScratch != nil {
		t.Fatalf("expected nil patchScratch after Close()")
	}
	// Idempotent second Close must not panic or double-Put.
	if err := mat.Close(); err != nil {
		t.Fatalf("second mat.Close: %v", err)
	}

	// 3. Concurrent patch + close stress under -race (including oversized patch trimming).
	const workers = 8
	const iters = 32
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	bigStr := string(bytes.Repeat([]byte("x"), templateV1PatchScratchMaxRetainBytes+512))
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				m, mErr := col.NewStoredDocumentJSONMaterializer()
				if mErr != nil {
					errCh <- mErr
					return
				}
				patches := []TemplateV1FieldPatch{PatchIncInt64("balance", int64(workerID+i+1))}
				if i%16 == 15 {
					patches = append(patches, PatchSetString("tag", bigStr))
				}
				buf := make([]byte, 0, 256)
				patched, changed, pErr := m.PatchTemplateV1DocumentInto(buf, doc1, patches)
				if pErr != nil || !changed || len(patched) == 0 {
					_ = m.Close()
					errCh <- fmt.Errorf("worker %d iter %d: changed=%v len=%d err=%v", workerID, i, changed, len(patched), pErr)
					return
				}
				if cErr := m.Close(); cErr != nil {
					errCh <- cErr
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}
}

func TestW12_1_NestedPatchUnderCOWBudgetPressureNoScratchRace(t *testing.T) {
	// Regression test for PR #1515 Codex P2: when patching a nested template-v1
	// document under tight COW budget pressure, storedTemplateV1ToIngestEnvelopeInto
	// invokes syncRetainedScratchBudgetLocked -> dropRetainedScratchLocked before
	// patchTemplateV1DocumentLocked's defer finishes. The in-use scratch must stay
	// owned by the active patch call (never returned to templateV1PatchScratchPool
	// prematurely) while concurrent materializers acquire/release pooled scratches.
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	var enc TemplateV1Encoder
	nestedEnv, err := enc.EncodeDocumentJSON([]byte(`{"id":1,"val":10,"child_a":{"a":1,"label":"alpha"},"child_b":{"b":2,"label":"beta"}}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON nested: %v", err)
	}
	if _, err := col.Insert([]byte("nested-1"), nestedEnv); err != nil {
		t.Fatalf("Insert nested-1: %v", err)
	}
	flatEnv, err := enc.EncodeDocumentJSON([]byte(`{"id":2,"val":20,"tag":"flat"}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON flat: %v", err)
	}
	if _, err := col.Insert([]byte("flat-1"), flatEnv); err != nil {
		t.Fatalf("Insert flat-1: %v", err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	nestedStored, err := col.Get([]byte("nested-1"))
	if err != nil {
		t.Fatalf("Get nested-1: %v", err)
	}
	flatStored, err := col.Get([]byte("flat-1"))
	if err != nil {
		t.Fatalf("Get flat-1: %v", err)
	}

	// 1. Direct deterministic check: warm templates on a materializer, exhaust
	// remaining COW budget, and patch a nested document so syncRetainedScratchBudgetLocked
	// drops scratch mid-call inside storedTemplateV1ToIngestEnvelopeInto.
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()
	if _, err := mat.StoredDocumentJSON(nestedStored); err != nil {
		t.Fatalf("warm StoredDocumentJSON: %v", err)
	}
	mat.nativeRead.mu.Lock()
	alloc := mat.nativeRead.capture.NativeAllocator()
	mat.nativeRead.mu.Unlock()
	var drainLeases []interface{ Close() }
	releaseDrain := func() {
		for _, l := range drainLeases {
			l.Close()
		}
		drainLeases = nil
	}
	defer releaseDrain()
	for step := uint64(64 << 20); step >= 1; step >>= 1 {
		for {
			l, lErr := alloc.AdmitNativeBytes(step)
			if lErr != nil {
				break
			}
			drainLeases = append(drainLeases, l)
		}
	}

	// Open a second independent fixture sharing the same package-level
	// templateV1PatchScratchPool without sharing owner's drained COW budget so
	// concurrent goroutines continuously acquire, mutate, and return pooled
	// scratches while mat patches nestedStored under exhausted COW budget.
	owner2, mgr2, col2 := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr2.Close()
		_ = owner2.Close()
	}()
	if _, err := col2.Insert([]byte("flat-2"), flatEnv); err != nil {
		t.Fatalf("Insert flat-2: %v", err)
	}
	if err := owner2.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint owner2: %v", err)
	}
	flatStored2, err := col2.Get([]byte("flat-2"))
	if err != nil {
		t.Fatalf("Get flat-2: %v", err)
	}

	stopCh := make(chan struct{})
	var poolWG sync.WaitGroup
	poolErrCh := make(chan error, 4)
	for g := 0; g < 4; g++ {
		poolWG.Add(1)
		go func(id int) {
			defer poolWG.Done()
			var dst [256]byte
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				m, mErr := col2.NewStoredDocumentJSONMaterializer()
				if mErr != nil {
					poolErrCh <- mErr
					return
				}
				if _, chg, pErr := m.PatchTemplateV1DocumentInto(dst[:0], flatStored2, []TemplateV1FieldPatch{PatchIncInt64("val", int64(id+1))}); pErr != nil || !chg {
					_ = m.Close()
					poolErrCh <- fmt.Errorf("pool worker %d: chg=%v err=%v", id, chg, pErr)
					return
				}
				if cErr := m.Close(); cErr != nil {
					poolErrCh <- cErr
					return
				}
			}
		}(g)
	}
	_ = flatStored

	for iter := 0; iter < 32; iter++ {
		// Top-level $inc on a nested document stays on the slotted root fast path
		// (using cached root/child templates with 0 temp-lease COW allocations) and
		// enters storedTemplateV1ToIngestEnvelopeInto's nested path, where
		// syncRetainedScratchBudgetLocked fails under the drained COW budget and
		// calls dropRetainedScratchLocked() mid-call while patchScratchInUse is true.
		out, chg, pErr := mat.PatchTemplateV1Document(nestedStored, []TemplateV1FieldPatch{PatchIncInt64("val", int64(iter+1))})
		if pErr != nil || !chg || len(out) == 0 {
			close(stopCh)
			poolWG.Wait()
			t.Fatalf("nested patch iter %d under tight budget: chg=%v len=%d err=%v", iter, chg, len(out), pErr)
		}
		mat.mu.Lock()
		inUse := mat.patchScratchInUse
		s := mat.patchScratch
		mat.mu.Unlock()
		if inUse {
			close(stopCh)
			poolWG.Wait()
			t.Fatalf("iter %d left patchScratchInUse=true", iter)
		}
		if s != &emptyTemplateV1PatchScratch {
			close(stopCh)
			poolWG.Wait()
			t.Fatalf("iter %d expected detached emptyTemplateV1PatchScratch under tight budget", iter)
		}
	}
	close(stopCh)
	poolWG.Wait()
	close(poolErrCh)
	for e := range poolErrCh {
		t.Fatal(e)
	}

	releaseDrain()
	// Verify valid JSON round-trip after pressure is lifted.
	outAfter, chgAfter, err := mat.PatchTemplateV1Document(nestedStored, []TemplateV1FieldPatch{PatchIncInt64("val", 5)})
	if err != nil || !chgAfter {
		t.Fatalf("post-pressure nested patch: chg=%v err=%v", chgAfter, err)
	}
	js, err := mat.StoredDocumentJSON(outAfter)
	if err != nil {
		t.Fatalf("StoredDocumentJSON(outAfter): %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(js, &parsed); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if parsed["val"] != float64(15) {
		t.Fatalf("unexpected val after patch: %s", js)
	}
}

func TestW12_1_RebaseAttemptReleaseBeforeWriteReplay(t *testing.T) {
	ctx := context.Background()

	cowStatUint64 := func(t *testing.T, owner borrowedScanFixtureDB, key string) uint64 {
		t.Helper()
		st, ok := owner.(interface{ Stats() map[string]string })
		if !ok {
			t.Fatalf("owner %T does not implement Stats()", owner)
		}
		raw, ok := st.Stats()[key]
		if !ok {
			t.Fatalf("missing stat %q", key)
		}
		v, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			t.Fatalf("parse stat %q=%q: %v", key, raw, err)
		}
		return v
	}

	t.Run("PartialConflictReleasesMaterializerBeforeWriteReplayAndTightBudget", func(t *testing.T) {
		owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
		defer func() {
			_ = mgr.Close()
			_ = owner.Close()
		}()

		const rowCount = 8
		ids := make([][]byte, rowCount)
		var enc TemplateV1Encoder
		notePad := string(bytes.Repeat([]byte("x"), 2048))
		for i := 0; i < rowCount; i++ {
			ids[i] = []byte(fmt.Sprintf("r-%02d", i))
			env, err := enc.EncodeDocumentJSON([]byte(fmt.Sprintf(`{"id":%d,"val":100,"note":%q}`, i, notePad)))
			if err != nil {
				t.Fatalf("EncodeDocumentJSON(%d): %v", i, err)
			}
			if _, err := col.Insert(ids[i], env); err != nil {
				t.Fatalf("Insert(%d): %v", i, err)
			}
		}
		if err := owner.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}

		// Stage an 8-row READ COMMITTED rebase batch in tx1.
		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction tx1: %v", err)
		}
		stageMat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			_ = tx1.Abort()
			t.Fatalf("stageMat: %v", err)
		}

		var (
			commitMat             *StoredDocumentJSONMaterializer
			commitMatOpens        atomic.Int32
			commitMatCloses       atomic.Int32
			releaseCalls          atomic.Int32
			cleanupCalls          atomic.Int32
			commitSlab            []byte
			commitSlabOff         int
			leasesBeforeRelease   atomic.Uint64
			leasesAfterRelease    atomic.Uint64
			extBytesBeforeRelease atomic.Uint64
			extBytesAfterRelease  atomic.Uint64
			releaseBeforeCmt      atomic.Int32
			cleanupBeforeCmt      atomic.Int32
			matNilBeforeCmt       atomic.Bool
		)

		stageFn := func(idx int, doc []byte) ([]byte, bool, error) {
			return stageMat.PatchTemplateV1Document(doc, []TemplateV1FieldPatch{PatchIncInt64("val", 10)})
		}
		commitFn := func(idx int, doc []byte) ([]byte, bool, error) {
			if commitMat == nil {
				m, mErr := col.NewStoredDocumentJSONMaterializer()
				if mErr != nil {
					return nil, false, mErr
				}
				commitMat = m
				commitMatOpens.Add(1)
			}
			if commitSlab == nil {
				commitSlab = make([]byte, 32<<10)
				commitSlabOff = 0
			}
			dst := commitSlab[commitSlabOff:commitSlabOff:len(commitSlab)]
			out, chg, pErr := commitMat.PatchTemplateV1DocumentInto(dst, doc, []TemplateV1FieldPatch{PatchIncInt64("val", 10)})
			if pErr != nil || !chg {
				return nil, false, pErr
			}
			if len(out) > 0 && &out[0] == &commitSlab[commitSlabOff] {
				start := commitSlabOff
				commitSlabOff += len(out)
				out = commitSlab[start:commitSlabOff:commitSlabOff]
			}
			return out, true, nil
		}
		releaseFn := func() {
			releaseCalls.Add(1)
			if commitMat != nil {
				leasesBeforeRelease.Store(cowStatUint64(t, owner, "treedb.cache.cow.external_leases"))
				extBytesBeforeRelease.Store(cowStatUint64(t, owner, "treedb.cache.cow.external_bytes"))
				_ = commitMat.Close()
				commitMat = nil
				commitMatCloses.Add(1)
				leasesAfterRelease.Store(cowStatUint64(t, owner, "treedb.cache.cow.external_leases"))
				extBytesAfterRelease.Store(cowStatUint64(t, owner, "treedb.cache.cow.external_bytes"))
			}
		}
		cleanupFn := func() {
			cleanupCalls.Add(1)
			if commitMat != nil {
				_ = commitMat.Close()
				commitMat = nil
				commitMatCloses.Add(1)
			}
			commitSlab = nil
			commitSlabOff = 0
		}

		if matched, err := tx1.StageReadCommittedRebaseBatchIndexedWithAttemptRelease(
			col.Name(), ids, stageFn, commitFn, releaseFn, cleanupFn,
		); err != nil || matched != rowCount {
			_ = stageMat.Close()
			_ = tx1.Abort()
			t.Fatalf("StageReadCommittedRebaseBatchIndexedWithAttemptRelease: matched=%d err=%v", matched, err)
		}
		if err := stageMat.Close(); err != nil {
			_ = tx1.Abort()
			t.Fatalf("stageMat.Close: %v", err)
		}

		// Concurrently update ONLY HALF the rows (partial conflict: 4 of 8 rows)
		// so a row-count heuristic could never know when the last callback ran.
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatalf("BeginTransaction tx2: %v", err)
		}
		tx2Mat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			_ = tx2.Abort()
			_ = tx1.Abort()
			t.Fatalf("tx2Mat: %v", err)
		}
		for i := 0; i < rowCount/2; i++ {
			cur, gErr := tx2.Get(col.Name(), ids[i])
			if gErr != nil || cur == nil {
				_ = tx2Mat.Close()
				_ = tx2.Abort()
				_ = tx1.Abort()
				t.Fatalf("tx2.Get(%d): len=%d err=%v", i, len(cur), gErr)
			}
			patched, chg, pErr := tx2Mat.PatchTemplateV1Document(cur, []TemplateV1FieldPatch{PatchIncInt64("val", 5)})
			if pErr != nil || !chg {
				_ = tx2Mat.Close()
				_ = tx2.Abort()
				_ = tx1.Abort()
				t.Fatalf("tx2 patch(%d): chg=%v err=%v", i, chg, pErr)
			}
			if _, rErr := tx2.Replace(col.Name(), ids[i], patched); rErr != nil {
				_ = tx2Mat.Close()
				_ = tx2.Abort()
				_ = tx1.Abort()
				t.Fatalf("tx2 Replace(%d): %v", i, rErr)
			}
		}
		_ = tx2Mat.Close()
		if err := tx2.Commit(ctx); err != nil {
			_ = tx1.Abort()
			t.Fatalf("tx2.Commit: %v", err)
		}

		// Verify right before ntx.Commit() (after Step 4 write replay) that
		// releaseFn ALREADY closed commitMat (dropping its COW external leases
		// and external bytes before write replay!) while cleanupFn has not run yet.
		tx1.setBeforeNativeCommit(func() {
			releaseBeforeCmt.Store(releaseCalls.Load())
			cleanupBeforeCmt.Store(cleanupCalls.Load())
			matNilBeforeCmt.Store(commitMat == nil)
		})

		if err := tx1.Commit(ctx); err != nil {
			t.Fatalf("tx1.Commit: %v", err)
		}

		if got := releaseBeforeCmt.Load(); got != 1 {
			t.Fatalf("releaseCalls before native commit = %d, want 1", got)
		}
		if !matNilBeforeCmt.Load() {
			t.Fatalf("commitMat was STILL non-nil during native write replay/commit")
		}
		if got := cleanupBeforeCmt.Load(); got != 0 {
			t.Fatalf("cleanupCalls before native commit = %d, want 0", got)
		}
		if got := commitMatOpens.Load(); got != 1 {
			t.Fatalf("commitMatOpens = %d, want 1", got)
		}
		if got := commitMatCloses.Load(); got != 1 {
			t.Fatalf("commitMatCloses = %d, want 1", got)
		}
		if got := cleanupCalls.Load(); got != 1 {
			t.Fatalf("cleanupCalls after Commit = %d, want 1", got)
		}
		if leasesAfterRelease.Load() >= leasesBeforeRelease.Load() {
			t.Fatalf("expected COW external_leases to drop on pre-replay release: before=%d after=%d",
				leasesBeforeRelease.Load(), leasesAfterRelease.Load())
		}
		if extBytesAfterRelease.Load() >= extBytesBeforeRelease.Load() {
			t.Fatalf("expected COW external_bytes to drop on pre-replay release: before=%d after=%d",
				extBytesBeforeRelease.Load(), extBytesAfterRelease.Load())
		}
		if got := cowStatUint64(t, owner, "treedb.cache.cow.views"); got != 0 {
			t.Fatalf("post-commit cow.views = %d, want 0", got)
		}

		// Verify all 8 rows committed exact values (conflicted rows: 100+5+10=115,
		// unconflicted fast-path rows: 100+10=110) proving slab doc bytes stayed
		// valid through write replay after commitMat closed.
		verifyMat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			t.Fatalf("verifyMat: %v", err)
		}
		defer func() { _ = verifyMat.Close() }()
		for i := 0; i < rowCount; i++ {
			stored, err := col.Get(ids[i])
			if err != nil {
				t.Fatalf("Get(%d): %v", i, err)
			}
			js, err := verifyMat.StoredDocumentJSON(stored)
			if err != nil {
				t.Fatalf("StoredDocumentJSON(%d): %v", i, err)
			}
			var doc map[string]any
			if err := json.Unmarshal(js, &doc); err != nil {
				t.Fatalf("json.Unmarshal(%d): %v", i, err)
			}
			want := float64(110)
			if i < rowCount/2 {
				want = 115
			}
			if doc["val"] != want {
				t.Fatalf("row %d val=%v want %v (json=%s)", i, doc["val"], want, js)
			}
		}
	})

	t.Run("TightCOWBudgetAdmissionSucceedsAfterCommitMatRelease", func(t *testing.T) {
		runScenario := func(t *testing.T, withAttemptRelease bool, leaveBytes uint64) (matCharge uint64, commitErr error) {
			t.Helper()
			owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
			defer func() {
				_ = mgr.Close()
				_ = owner.Close()
			}()

			// Seed 2 small rows plus 16 distinct-shape template rows so warming
			// commitMat retains substantial template-cache + patch-scratch COW
			// external bytes while the 2-row commit replay itself stays small.
			var enc TemplateV1Encoder
			ids := [][]byte{[]byte("tb-1"), []byte("tb-2")}
			for i, id := range ids {
				env, err := enc.EncodeDocumentJSON([]byte(fmt.Sprintf(`{"id":%d,"val":10,"note":"small"}`, i)))
				if err != nil {
					t.Fatalf("EncodeDocumentJSON(%d): %v", i, err)
				}
				if _, err := col.Insert(id, env); err != nil {
					t.Fatalf("Insert(%d): %v", i, err)
				}
			}
			// Add one wider template row (~8 KiB) to warm commitMat's retained
			// patchScratch + template cache without inflating the 2 small rebased rows.
			bigPad := string(bytes.Repeat([]byte("z"), 8192))
			bigID := []byte("tb-big")
			bigEnv, err := enc.EncodeDocumentJSON([]byte(fmt.Sprintf(`{"id":99,"val":1,"big":%q}`, bigPad)))
			if err != nil {
				t.Fatalf("EncodeDocumentJSON(big): %v", err)
			}
			if _, err := col.Insert(bigID, bigEnv); err != nil {
				t.Fatalf("Insert(big): %v", err)
			}
			if err := owner.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			bigStored, err := col.Get(bigID)
			if err != nil {
				t.Fatalf("Get(big): %v", err)
			}

			tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("BeginTransaction tx1: %v", err)
			}
			stageMat, err := col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				_ = tx1.Abort()
				t.Fatalf("stageMat: %v", err)
			}

			var (
				commitMat   *StoredDocumentJSONMaterializer
				drainLeases []interface{ Close() }
				drainedOnce bool
			)
			releaseDrain := func() {
				for _, l := range drainLeases {
					l.Close()
				}
				drainLeases = nil
			}
			defer releaseDrain()

			stageFn := func(idx int, doc []byte) ([]byte, bool, error) {
				return stageMat.PatchTemplateV1Document(doc, []TemplateV1FieldPatch{PatchIncInt64("val", 4)})
			}
			commitFn := func(idx int, doc []byte) ([]byte, bool, error) {
				if commitMat == nil {
					extBefore := cowStatUint64(t, owner, "treedb.cache.cow.external_bytes")
					m, mErr := col.NewStoredDocumentJSONMaterializer()
					if mErr != nil {
						return nil, false, mErr
					}
					commitMat = m
					// Warm patchScratch + template cache on the wider row first so
					// commitMat holds a measurable COW external charge.
					_, _, _ = commitMat.PatchTemplateV1Document(bigStored, []TemplateV1FieldPatch{PatchIncInt64("val", 1)})
					extAfter := cowStatUint64(t, owner, "treedb.cache.cow.external_bytes")
					if extAfter > extBefore {
						matCharge = extAfter - extBefore
					}
				}
				out, chg, pErr := commitMat.PatchTemplateV1Document(doc, []TemplateV1FieldPatch{PatchIncInt64("val", 4)})
				if pErr != nil || !chg {
					return nil, false, pErr
				}
				if !drainedOnce && leaveBytes > 0 {
					drainedOnce = true
					commitMat.nativeRead.mu.Lock()
					alloc := commitMat.nativeRead.capture.NativeAllocator()
					commitMat.nativeRead.mu.Unlock()
					reserve, rErr := alloc.AdmitNativeBytes(leaveBytes)
					if rErr != nil {
						return nil, false, rErr
					}
					for step := uint64(64 << 20); step >= 256; step >>= 1 {
						for {
							l, lErr := alloc.AdmitNativeBytes(step)
							if lErr != nil {
								break
							}
							drainLeases = append(drainLeases, l)
						}
					}
					reserve.Close()
				}
				return out, true, nil
			}
			releaseFn := func() {
				if commitMat != nil {
					_ = commitMat.Close()
					commitMat = nil
				}
			}
			cleanupFn := func() {
				releaseFn()
			}

			var onRelease func()
			if withAttemptRelease {
				onRelease = releaseFn
			}
			if matched, err := tx1.StageReadCommittedRebaseBatchIndexedWithAttemptRelease(
				col.Name(), ids, stageFn, commitFn, onRelease, cleanupFn,
			); err != nil || matched != len(ids) {
				_ = stageMat.Close()
				_ = tx1.Abort()
				t.Fatalf("stage: matched=%d err=%v", matched, err)
			}
			_ = stageMat.Close()

			// Concurrently update only ids[0] (partial conflict -> 1 commitFn call).
			tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				_ = tx1.Abort()
				t.Fatalf("BeginTransaction tx2: %v", err)
			}
			cur, err := tx2.Get(col.Name(), ids[0])
			if err != nil || cur == nil {
				_ = tx2.Abort()
				_ = tx1.Abort()
				t.Fatalf("tx2.Get: %v", err)
			}
			m2, err := col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				_ = tx2.Abort()
				_ = tx1.Abort()
				t.Fatalf("m2: %v", err)
			}
			patched, chg, err := m2.PatchTemplateV1Document(cur, []TemplateV1FieldPatch{PatchIncInt64("val", 3)})
			_ = m2.Close()
			if err != nil || !chg {
				_ = tx2.Abort()
				_ = tx1.Abort()
				t.Fatalf("m2 patch: chg=%v err=%v", chg, err)
			}
			if _, err := tx2.Replace(col.Name(), ids[0], patched); err != nil {
				_ = tx2.Abort()
				_ = tx1.Abort()
				t.Fatalf("tx2 Replace: %v", err)
			}
			if err := tx2.Commit(ctx); err != nil {
				_ = tx1.Abort()
				t.Fatalf("tx2.Commit: %v", err)
			}

			commitErr = tx1.Commit(ctx)
			releaseDrain()
			if commitErr == nil {
				if got := cowStatUint64(t, owner, "treedb.cache.cow.views"); got != 0 {
					t.Fatalf("post-commit cow.views=%d want 0", got)
				}
			}
			return matCharge, commitErr
		}

		// Find the tight headroom threshold where keeping commitMat live rejects
		// the commit, and verify releasing commitMat before write replay lets the
		// EXACT same tight budget succeed!
		matCharge, err := runScenario(t, true, 0)
		if err != nil {
			t.Fatalf("unconstrained baseline failed: %v", err)
		}
		if matCharge == 0 {
			t.Fatalf("expected non-zero commitMat COW external charge")
		}
		// Binary search the minimal headroom required WITHOUT attempt release.
		lo, hi := uint64(1024), uint64(4<<20)
		for lo+4096 < hi {
			mid := (lo + hi) / 2
			if _, cErr := runScenario(t, false, mid); cErr != nil {
				lo = mid
			} else {
				hi = mid
			}
		}
		tightLeave := lo
		if _, errNoRelease := runScenario(t, false, tightLeave); errNoRelease == nil {
			t.Fatalf("expected commit without attempt release to fail at tightLeave=%d", tightLeave)
		}
		if _, errWithRelease := runScenario(t, true, tightLeave); errWithRelease != nil {
			t.Fatalf("expected commit WITH attempt release to succeed at tightLeave=%d (matCharge=%d): %v",
				tightLeave, matCharge, errWithRelease)
		}
		t.Logf("tight COW budget verified: matCharge=%d tightLeave=%d (no-release rejected, with-release succeeded)", matCharge, tightLeave)
	})

	t.Run("RetryAttemptReleasesMaterializerOnEveryAttempt", func(t *testing.T) {
		owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
		defer func() {
			_ = mgr.Close()
			_ = owner.Close()
		}()

		var enc TemplateV1Encoder
		id := []byte("retry-1")
		env, err := enc.EncodeDocumentJSON([]byte(`{"id":1,"val":50,"note":"seed"}`))
		if err != nil {
			t.Fatalf("EncodeDocumentJSON: %v", err)
		}
		if _, err := col.Insert(id, env); err != nil {
			t.Fatalf("Insert: %v", err)
		}

		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction tx1: %v", err)
		}
		stageMat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			_ = tx1.Abort()
			t.Fatalf("stageMat: %v", err)
		}

		var (
			commitMat    *StoredDocumentJSONMaterializer
			opens        atomic.Int32
			closes       atomic.Int32
			releases     atomic.Int32
			cleanups     atomic.Int32
			attemptHooks atomic.Int32
			watchStream  *ChangeStream
			watchErr     error
		)
		stageFn := func(idx int, doc []byte) ([]byte, bool, error) {
			return stageMat.PatchTemplateV1Document(doc, []TemplateV1FieldPatch{PatchIncInt64("val", 7)})
		}
		commitFn := func(idx int, doc []byte) ([]byte, bool, error) {
			if commitMat == nil {
				m, mErr := col.NewStoredDocumentJSONMaterializer()
				if mErr != nil {
					return nil, false, mErr
				}
				commitMat = m
				opens.Add(1)
			}
			return commitMat.PatchTemplateV1Document(doc, []TemplateV1FieldPatch{PatchIncInt64("val", 7)})
		}
		releaseFn := func() {
			releases.Add(1)
			if commitMat != nil {
				_ = commitMat.Close()
				commitMat = nil
				closes.Add(1)
			}
		}
		cleanupFn := func() {
			cleanups.Add(1)
			if commitMat != nil {
				_ = commitMat.Close()
				commitMat = nil
				closes.Add(1)
			}
		}

		if _, err := tx1.StageReadCommittedRebaseBatchIndexedWithAttemptRelease(
			col.Name(), [][]byte{id}, stageFn, commitFn, releaseFn, cleanupFn,
		); err != nil {
			_ = stageMat.Close()
			_ = tx1.Abort()
			t.Fatalf("stage tx1: %v", err)
		}
		_ = stageMat.Close()

		// Concurrent update triggers slow-path rebase on tx1.Commit.
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatalf("BeginTransaction tx2: %v", err)
		}
		cur, err := tx2.Get(col.Name(), id)
		if err != nil || cur == nil {
			_ = tx2.Abort()
			_ = tx1.Abort()
			t.Fatalf("tx2.Get: len=%d err=%v", len(cur), err)
		}
		m2, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			_ = tx2.Abort()
			_ = tx1.Abort()
			t.Fatalf("m2: %v", err)
		}
		patched, chg, err := m2.PatchTemplateV1Document(cur, []TemplateV1FieldPatch{PatchIncInt64("val", 3)})
		_ = m2.Close()
		if err != nil || !chg {
			_ = tx2.Abort()
			_ = tx1.Abort()
			t.Fatalf("m2 patch: chg=%v err=%v", chg, err)
		}
		if _, err := tx2.Replace(col.Name(), id, patched); err != nil {
			_ = tx2.Abort()
			_ = tx1.Abort()
			t.Fatalf("tx2 Replace: %v", err)
		}
		if err := tx2.Commit(ctx); err != nil {
			_ = tx1.Abort()
			t.Fatalf("tx2.Commit: %v", err)
		}

		// Register a Watch inside attempt 1's beforeNativeCommit to force
		// retryForOldDoc (attempt 2), verifying releaseFn ran before write replay
		// on BOTH attempts.
		tx1.setBeforeNativeCommit(func() {
			n := attemptHooks.Add(1)
			if commitMat != nil {
				t.Errorf("attempt %d: commitMat still open in beforeNativeCommit", n)
			}
			if got := releases.Load(); got != n {
				t.Errorf("attempt %d: releases=%d want %d", n, got, n)
			}
			if n == 1 {
				watchStream, watchErr = mgr.Watch(ctx, WatchOptions{
					Collection:   col.Name(),
					FullDocument: "updateLookup",
				})
			}
		})

		if err := tx1.Commit(ctx); err != nil {
			if watchStream != nil {
				_ = watchStream.Close()
			}
			t.Fatalf("tx1.Commit: %v", err)
		}
		if watchErr != nil {
			t.Fatalf("Watch: %v", watchErr)
		}
		if watchStream != nil {
			_ = watchStream.Close()
		}

		if got := attemptHooks.Load(); got != 2 {
			t.Fatalf("attemptHooks=%d want 2", got)
		}
		if got := opens.Load(); got != 2 {
			t.Fatalf("opens=%d want 2", got)
		}
		if got := closes.Load(); got != 2 {
			t.Fatalf("closes=%d want 2", got)
		}
		if got := releases.Load(); got != 2 {
			t.Fatalf("releases=%d want 2", got)
		}
		if got := cleanups.Load(); got != 2 {
			t.Fatalf("cleanups=%d want 2 (1 between attempts + 1 on close)", got)
		}
		if got := cowStatUint64(t, owner, "treedb.cache.cow.views"); got != 0 {
			t.Fatalf("post-commit cow.views=%d want 0", got)
		}
	})
}
