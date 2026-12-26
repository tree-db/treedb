package collections

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sync"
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

		got1, cached1, err := read.lookupTemplateV1Cached(tplID1)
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
		got2Probe, cached2Probe, err := read.lookupTemplateV1Cached(tplID2)
		if err != nil || got2Probe == nil || cached2Probe {
			t.Fatalf("probe 2nd lookup = (%v, cached=%v, err=%v)", got2Probe, cached2Probe, err)
		}
		tempPeak2 := mockAlloc.maxTotalDelta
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
