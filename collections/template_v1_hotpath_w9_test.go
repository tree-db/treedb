package collections

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/retainedalloc"
)

func w9MakeTemplateRecord(tb testing.TB, fields []string) templateV1Record {
	tb.Helper()
	rec, err := buildTemplateV1Record(fields)
	if err != nil {
		tb.Fatalf("buildTemplateV1Record(%v): %v", fields, err)
	}
	if rec.tpl == nil {
		rec.tpl = &templateV1Template{
			hash:   rec.hash,
			fields: append([]string(nil), fields...),
		}
	}
	return rec
}

func TestW9_1433_TemplateV1MemoryResolverSingleAndMultiParity(t *testing.T) {
	rec1 := w9MakeTemplateRecord(t, []string{"a", "b"})
	rec1.id = 1
	rec1.tpl.id = 1
	rec2 := w9MakeTemplateRecord(t, []string{"c", "d"})
	rec2.id = 2
	rec2.tpl.id = 2
	rec3 := w9MakeTemplateRecord(t, []string{"e", "f", "g"})
	rec3.id = 7
	rec3.tpl.id = 7

	var r templateV1MemoryResolver
	if !r.empty() {
		t.Fatalf("new resolver should be empty")
	}
	if next, err := r.nextTemplateV1ID(); err != nil || next != 1 {
		t.Fatalf("empty nextTemplateV1ID = (%d, %v), want (1, nil)", next, err)
	}
	if _, err := r.lookupTemplateV1(1); !errors.Is(err, errTemplateV1TemplateNotFound) {
		t.Fatalf("empty lookupTemplateV1 = %v, want errTemplateV1TemplateNotFound", err)
	}
	if _, err := r.lookupTemplateV1ByHash(rec1.hash); !errors.Is(err, errTemplateV1TemplateNotFound) {
		t.Fatalf("empty lookupTemplateV1ByHash = %v, want errTemplateV1TemplateNotFound", err)
	}

	// Single template stays in inline fast slot with 0 map allocations.
	if err := r.addRecord(rec1); err != nil {
		t.Fatalf("addRecord(rec1): %v", err)
	}
	if r.empty() {
		t.Fatalf("resolver should not be empty after addRecord")
	}
	if r.single != rec1.tpl || r.templatesByID != nil || r.templatesByHash != nil {
		t.Fatalf("single-template fast slot not active: single=%v byID=%v byHash=%v", r.single != nil, r.templatesByID != nil, r.templatesByHash != nil)
	}
	if got, err := r.lookupTemplateV1(1); err != nil || got != rec1.tpl {
		t.Fatalf("single lookupTemplateV1(1) = (%v, %v), want rec1.tpl", got, err)
	}
	if got, err := r.lookupTemplateV1ByHash(rec1.hash); err != nil || got != rec1.tpl {
		t.Fatalf("single lookupTemplateV1ByHash = (%v, %v), want rec1.tpl", got, err)
	}
	if _, err := r.lookupTemplateV1(2); !errors.Is(err, errTemplateV1TemplateNotFound) {
		t.Fatalf("single miss by ID = %v, want errTemplateV1TemplateNotFound", err)
	}
	if _, err := r.lookupTemplateV1ByHash(rec2.hash); !errors.Is(err, errTemplateV1TemplateNotFound) {
		t.Fatalf("single miss by hash = %v, want errTemplateV1TemplateNotFound", err)
	}
	if next, err := r.nextTemplateV1ID(); err != nil || next != 2 {
		t.Fatalf("single nextTemplateV1ID = (%d, %v), want (2, nil)", next, err)
	}

	// Idempotent re-add of identical template keeps single slot (0 map allocs).
	if err := r.addTemplate(&templateV1Template{id: 1, hash: rec1.hash, fields: []string{"a", "b"}}); err != nil {
		t.Fatalf("idempotent re-add failed: %v", err)
	}
	if r.templatesByID != nil || r.templatesByHash != nil {
		t.Fatalf("idempotent re-add unexpectedly materialized maps")
	}

	// Single-slot ID collision & hash collision errors.
	if err := r.addTemplate(&templateV1Template{id: 1, hash: rec2.hash, fields: []string{"c", "d"}}); err == nil {
		t.Fatalf("expected ID collision error on single slot")
	}
	if err := r.addTemplate(&templateV1Template{id: 99, hash: rec1.hash, fields: []string{"a", "b"}}); err == nil {
		t.Fatalf("expected hash collision error on single slot")
	}
	if err := r.addTemplate(&templateV1Template{id: 1, hash: rec1.hash, fields: []string{"a", "z"}}); err == nil {
		t.Fatalf("expected field mismatch ID collision error on single slot")
	}

	// Adding 2nd distinct template lazily promotes single into maps.
	if err := r.addRecord(rec2); err != nil {
		t.Fatalf("addRecord(rec2): %v", err)
	}
	if r.single != nil || len(r.templatesByID) != 2 || len(r.templatesByHash) != 2 {
		t.Fatalf("expected map promotion on 2nd template: single=%v lenID=%d lenHash=%d", r.single, len(r.templatesByID), len(r.templatesByHash))
	}
	if err := r.addRecord(rec3); err != nil {
		t.Fatalf("addRecord(rec3): %v", err)
	}
	for _, want := range []templateV1Record{rec1, rec2, rec3} {
		gotID, err := r.lookupTemplateV1(want.id)
		if err != nil || gotID.id != want.id || gotID.hash != want.hash {
			t.Fatalf("multi lookupTemplateV1(%d) = (%v, %v)", want.id, gotID, err)
		}
		gotHash, err := r.lookupTemplateV1ByHash(want.hash)
		if err != nil || gotHash.id != want.id || gotHash.hash != want.hash {
			t.Fatalf("multi lookupTemplateV1ByHash(%d) = (%v, %v)", want.id, gotHash, err)
		}
	}
	if next, err := r.nextTemplateV1ID(); err != nil || next != 8 {
		t.Fatalf("multi nextTemplateV1ID = (%d, %v), want (8, nil)", next, err)
	}
	// Multi-template collision errors.
	if err := r.addTemplate(&templateV1Template{id: 2, hash: rec3.hash, fields: rec3.tpl.fields}); err == nil {
		t.Fatalf("expected multi ID collision error")
	}
	if err := r.addTemplate(&templateV1Template{id: 100, hash: rec2.hash, fields: rec2.tpl.fields}); err == nil {
		t.Fatalf("expected multi hash collision error")
	}

	// Backwards compatibility: struct-literal initialized maps without single.
	lit := &templateV1MemoryResolver{
		templatesByID:   map[uint64]*templateV1Template{rec1.id: rec1.tpl},
		templatesByHash: map[[32]byte]*templateV1Template{rec1.hash: rec1.tpl},
	}
	if lit.empty() {
		t.Fatalf("map-literal resolver should not be empty")
	}
	if got, err := lit.lookupTemplateV1(rec1.id); err != nil || got != rec1.tpl {
		t.Fatalf("map-literal lookupTemplateV1 failed: %v", err)
	}
	if err := lit.addRecord(rec2); err != nil {
		t.Fatalf("map-literal addRecord(rec2) failed: %v", err)
	}
	if got, err := lit.lookupTemplateV1ByHash(rec2.hash); err != nil || got != rec2.tpl {
		t.Fatalf("map-literal lookupTemplateV1ByHash(rec2) failed: %v", err)
	}
}

func TestW9_1433_AssignTemplateV1RecordIDsExistingLazyAndCollision(t *testing.T) {
	rec1 := w9MakeTemplateRecord(t, []string{"a", "b"})
	rec2 := w9MakeTemplateRecord(t, []string{"c", "d"})
	rec3 := w9MakeTemplateRecord(t, []string{"x", "y", "z"})

	fallback := &templateV1MemoryResolver{}
	existing1 := &templateV1Template{id: 1, hash: rec1.hash, fields: rec1.tpl.fields}
	if err := fallback.addTemplate(existing1); err != nil {
		t.Fatalf("fallback.addTemplate: %v", err)
	}

	// 1. Empty records => nil returns, 0 allocs.
	mem, pub, learned, err := assignTemplateV1RecordIDs(nil, fallback, false)
	if err != nil || mem != nil || pub != nil || learned != nil {
		t.Fatalf("empty assign = (%v, %v, %v, %v), want all nil", mem, pub, learned, err)
	}

	// 2. Single existing template in fallback => 0 allocs, nil memory & publish.
	oneExisting := []templateV1Record{rec1}
	allocs := testing.AllocsPerRun(100, func() {
		m, p, l, aErr := assignTemplateV1RecordIDs(oneExisting, fallback, false)
		if aErr != nil || m != nil || p != nil || l != nil {
			t.Fatalf("existing assign = (%v, %v, %v, %v), want all nil", m, p, l, aErr)
		}
	})
	if allocs != 0 {
		t.Fatalf("assignTemplateV1RecordIDs(single existing) allocs = %v, want 0", allocs)
	}

	// 3. Hash collision against fallback must fail.
	colliding := templateV1Record{
		hash:       rec1.hash,
		raw:        rec1.raw,
		tpl:        &templateV1Template{hash: rec1.hash, fields: []string{"different", "fields"}},
		fieldCount: 2,
	}
	if _, _, _, err := assignTemplateV1RecordIDs([]templateV1Record{colliding}, fallback, false); err == nil {
		t.Fatalf("expected hash collision error against fallback")
	}

	// 4. Single new template => single-slot memory (0 maps!), 1 publish record.
	memNew, pubNew, learnedNew, err := assignTemplateV1RecordIDs([]templateV1Record{rec2}, fallback, true)
	if err != nil {
		t.Fatalf("assign single new: %v", err)
	}
	if memNew == nil || memNew.single == nil || memNew.templatesByID != nil || memNew.templatesByHash != nil {
		t.Fatalf("single new should use inline fast slot without maps")
	}
	if len(pubNew) != 1 || pubNew[0].id != 2 {
		t.Fatalf("publish = %+v, want 1 record with id=2", pubNew)
	}
	if len(learnedNew) != 1 || learnedNew[0].id != 2 || learnedNew[0].hash != rec2.hash {
		t.Fatalf("learned = %+v, want [{hash:rec2, id:2}]", learnedNew)
	}

	// 5. Mixed (1 existing + 2 new) => promotes maps for the 2 new templates, publishes only the 2 new ones.
	memMix, pubMix, learnedMix, err := assignTemplateV1RecordIDs([]templateV1Record{rec3, rec1, rec2}, fallback, true)
	if err != nil {
		t.Fatalf("assign mixed: %v", err)
	}
	if memMix == nil || memMix.single != nil || len(memMix.templatesByID) < 2 {
		t.Fatalf("expected promoted maps for >=2 new templates")
	}
	if len(pubMix) != 2 {
		t.Fatalf("mixed publish len = %d, want 2", len(pubMix))
	}
	if len(learnedMix) != 3 {
		t.Fatalf("mixed learned len = %d, want 3", len(learnedMix))
	}
}

func TestW9_1433_AppendSingleTemplateV1IngestEnvelopeParityAndZeroAlloc(t *testing.T) {
	rec := w9MakeTemplateRecord(t, []string{"a", "b"})
	rawValues := []byte{templateV1KindInt64, 1, 0, 0, 0, 0, 0, 0, 0, templateV1KindString, 3, 'f', 'o', 'o'}

	want := wrapSingleTemplateV1IngestEnvelope(rec, rec.hash, rawValues)
	gotNil := appendSingleTemplateV1IngestEnvelope(nil, rec, rec.hash, rawValues)
	if !bytes.Equal(gotNil, want) {
		t.Fatalf("appendSingle(nil) mismatch:\n got=%x\nwant=%x", gotNil, want)
	}

	prefix := []byte("PREFIX:")
	dstWithPrefix := append(make([]byte, 0, len(prefix)+len(want)+16), prefix...)
	gotPrefix := appendSingleTemplateV1IngestEnvelope(dstWithPrefix, rec, rec.hash, rawValues)
	if !bytes.HasPrefix(gotPrefix, prefix) || !bytes.Equal(gotPrefix[len(prefix):], want) {
		t.Fatalf("appendSingle(prefix) mismatch")
	}

	buf := make([]byte, 0, len(want)+32)
	allocs := testing.AllocsPerRun(200, func() {
		buf = appendSingleTemplateV1IngestEnvelope(buf[:0], rec, rec.hash, rawValues)
	})
	if allocs != 0 {
		t.Fatalf("appendSingleTemplateV1IngestEnvelope into preallocated dst allocs = %v, want 0", allocs)
	}
	if !bytes.Equal(buf, want) {
		t.Fatalf("prealloc output mismatch")
	}
}

func TestW9_1433_ExportedPatchAndEnvelopeOwnershipIndependence(t *testing.T) {
	owner, mgr, col, _, storedDocs := w5PatchSetupRowSchemaBench(t, 4)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

	// Exported StoredDocumentTemplateV1IngestEnvelope must return independent slices.
	env0, err := mat.StoredDocumentTemplateV1IngestEnvelope(storedDocs[0])
	if err != nil {
		t.Fatalf("StoredDocumentTemplateV1IngestEnvelope(0): %v", err)
	}
	snapEnv0 := bytes.Clone(env0)
	env1, err := mat.StoredDocumentTemplateV1IngestEnvelope(storedDocs[1])
	if err != nil {
		t.Fatalf("StoredDocumentTemplateV1IngestEnvelope(1): %v", err)
	}
	if !bytes.Equal(env0, snapEnv0) {
		t.Fatalf("StoredDocumentTemplateV1IngestEnvelope mutated prior output")
	}
	if byteSlicesAlias(env0, env1) || byteSlicesAlias(env0, mat.patchDocBuf) || byteSlicesAlias(env0, mat.hashDocBuf) {
		t.Fatalf("StoredDocumentTemplateV1IngestEnvelope aliased another output or scratch")
	}

	// Exported PatchTemplateV1Document must return independent slices.
	p0, chg0, err := mat.PatchTemplateV1Document(storedDocs[0], []TemplateV1FieldPatch{PatchIncInt64("counter", 7), PatchSetString("tag", "alpha")})
	if err != nil || !chg0 {
		t.Fatalf("PatchTemplateV1Document(0): chg=%v err=%v", chg0, err)
	}
	snapP0 := bytes.Clone(p0)
	p1, chg1, err := mat.PatchTemplateV1Document(storedDocs[1], []TemplateV1FieldPatch{PatchIncInt64("counter", 9), PatchSetString("tag", "beta-longer-string")})
	if err != nil || !chg1 {
		t.Fatalf("PatchTemplateV1Document(1): chg=%v err=%v", chg1, err)
	}
	if !bytes.Equal(p0, snapP0) {
		t.Fatalf("PatchTemplateV1Document mutated prior output")
	}
	if byteSlicesAlias(p0, p1) || byteSlicesAlias(p0, mat.patchDocBuf) || byteSlicesAlias(p0, mat.hashDocBuf) {
		t.Fatalf("PatchTemplateV1Document aliased another output or scratch")
	}

	// Into variants: exact byte parity, 0 allocs into preallocated dst, and safe aliasing fallback.
	dst := make([]byte, 0, len(p0)+128)
	p0Into, chg0Into, err := mat.PatchTemplateV1DocumentInto(dst, storedDocs[0], []TemplateV1FieldPatch{PatchIncInt64("counter", 7), PatchSetString("tag", "alpha")})
	if err != nil || !chg0Into {
		t.Fatalf("PatchTemplateV1DocumentInto(0): chg=%v err=%v", chg0Into, err)
	}
	if !bytes.Equal(p0Into, p0) {
		t.Fatalf("PatchTemplateV1DocumentInto parity mismatch")
	}

	env0Into, err := mat.StoredDocumentTemplateV1IngestEnvelopeInto(dst, storedDocs[0])
	if err != nil {
		t.Fatalf("StoredDocumentTemplateV1IngestEnvelopeInto(0): %v", err)
	}
	if !bytes.Equal(env0Into, env0) {
		t.Fatalf("StoredDocumentTemplateV1IngestEnvelopeInto parity mismatch")
	}

	// Passing dst aliasing document must not corrupt document and must produce identical output.
	docCopy := bytes.Clone(storedDocs[0])
	aliasedOut, aliasedChg, err := mat.PatchTemplateV1DocumentInto(docCopy[:0], docCopy, []TemplateV1FieldPatch{PatchIncInt64("counter", 7), PatchSetString("tag", "alpha")})
	if err != nil || !aliasedChg {
		t.Fatalf("aliased PatchTemplateV1DocumentInto: chg=%v err=%v", aliasedChg, err)
	}
	if !bytes.Equal(docCopy, storedDocs[0]) {
		t.Fatalf("aliased PatchTemplateV1DocumentInto corrupted input document")
	}
	if !bytes.Equal(aliasedOut, p0) {
		t.Fatalf("aliased PatchTemplateV1DocumentInto output mismatch")
	}

	// Steady-state zero allocations for Into variants.
	patches := []TemplateV1FieldPatch{PatchIncInt64("counter", 1), PatchSetString("tag", "steady")}
	reuseDst := make([]byte, 0, len(p0)+128)
	// Warm up caches.
	reuseDst, _, err = mat.PatchTemplateV1DocumentInto(reuseDst[:0], storedDocs[0], patches)
	if err != nil {
		t.Fatalf("warmup PatchTemplateV1DocumentInto: %v", err)
	}
	patchAllocs := testing.AllocsPerRun(100, func() {
		var chg bool
		reuseDst, chg, err = mat.PatchTemplateV1DocumentInto(reuseDst[:0], storedDocs[0], patches)
		if err != nil || !chg {
			t.Fatalf("PatchTemplateV1DocumentInto: chg=%v err=%v", chg, err)
		}
	})
	if patchAllocs != 0 {
		t.Fatalf("PatchTemplateV1DocumentInto steady allocs = %v, want 0", patchAllocs)
	}
	envAllocs := testing.AllocsPerRun(100, func() {
		reuseDst, err = mat.StoredDocumentTemplateV1IngestEnvelopeInto(reuseDst[:0], storedDocs[0])
		if err != nil {
			t.Fatalf("StoredDocumentTemplateV1IngestEnvelopeInto: %v", err)
		}
	})
	if envAllocs != 0 {
		t.Fatalf("StoredDocumentTemplateV1IngestEnvelopeInto steady allocs = %v, want 0", envAllocs)
	}

	// Verify patched JSON decodes cleanly.
	j, err := mat.StoredDocumentJSON(p0)
	if err != nil {
		t.Fatalf("StoredDocumentJSON(p0): %v", err)
	}
	var obj map[string]any
	if err := json.Unmarshal(j, &obj); err != nil {
		t.Fatalf("Unmarshal(j): %v", err)
	}
	if obj["tag"] != "alpha" || obj["counter"] != float64(7) {
		t.Fatalf("unexpected patched doc: %s", string(j))
	}
}

func TestW9_1433_MaterializerNativeTemplateResolverCacheCloseAndRace(t *testing.T) {
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	var enc TemplateV1Encoder
	ids := make([]uint64, 0, 3)
	for i := 0; i < 3; i++ {
		raw := fmt.Sprintf(`{"v":%d,"k%d":"hello"}`, i, i)
		env, err := enc.EncodeDocumentJSON([]byte(raw))
		if err != nil {
			t.Fatalf("EncodeDocumentJSON(%d): %v", i, err)
		}
		docID := []byte(fmt.Sprintf("doc-%d", i))
		if _, err := col.Insert(docID, env); err != nil {
			t.Fatalf("Insert(%d): %v", i, err)
		}
		stored, err := col.Get(docID)
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		ref, err := parseTemplateV1StoredDocument(stored)
		if err != nil {
			t.Fatalf("parseTemplateV1StoredDocument(%d): %v", i, err)
		}
		ids = append(ids, ref.templateID)
	}

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}

	// Exercise m.nativeResolver 1-slot cache hit, skipOptionalCache, releaseRetainedMemory, and Close.
	mat.mu.Lock()
	res := mat.activeTemplateV1ResolverLocked().(*materializerNativeTemplateResolver)
	tpl0, err := res.lookupTemplateV1(ids[0])
	if err != nil || tpl0 == nil || tpl0.id != ids[0] {
		mat.mu.Unlock()
		t.Fatalf("lookupTemplateV1(%d) = (%v, %v)", ids[0], tpl0, err)
	}
	if cached := res.lastTpl.Load(); cached != tpl0 {
		mat.mu.Unlock()
		t.Fatalf("expected 1-slot cache populated with tpl0")
	}

	// Hit path must be 0 allocs.
	hitAllocs := testing.AllocsPerRun(100, func() {
		got, lErr := res.lookupTemplateV1(ids[0])
		if lErr != nil || got != tpl0 {
			t.Fatalf("cached lookup = (%v, %v), want tpl0", got, lErr)
		}
	})
	if hitAllocs != 0 {
		mat.mu.Unlock()
		t.Fatalf("materializerNativeTemplateResolver 1-slot hit allocs = %v, want 0", hitAllocs)
	}

	// skipOptionalCache bypasses 1-slot cache and still resolves.
	res.skipOptionalCache = true
	tpl0NoCache, err := res.lookupTemplateV1(ids[0])
	res.skipOptionalCache = false
	if err != nil || tpl0NoCache == nil || tpl0NoCache.id != ids[0] {
		mat.mu.Unlock()
		t.Fatalf("skipOptionalCache lookup = (%v, %v)", tpl0NoCache, err)
	}

	// releaseRetainedMemoryLocked must clear lastTpl.
	mat.releaseRetainedMemoryLocked()
	if res.lastTpl.Load() != nil {
		mat.mu.Unlock()
		t.Fatalf("releaseRetainedMemoryLocked did not clear lastTpl")
	}
	mat.mu.Unlock()

	// Concurrent -race safety on shared materializerNativeTemplateResolver across all 3 IDs.
	sharedRes := mat.activeTemplateV1Resolver().(*materializerNativeTemplateResolver)
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				wantID := ids[(gid+i)%len(ids)]
				got, lErr := sharedRes.lookupTemplateV1(wantID)
				if lErr != nil {
					errCh <- fmt.Errorf("g%d iter%d id=%d: %w", gid, i, wantID, lErr)
					return
				}
				if got == nil || got.id != wantID {
					errCh <- fmt.Errorf("g%d iter%d got=%v wantID=%d", gid, i, got, wantID)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for lErr := range errCh {
		t.Fatalf("concurrent lookupTemplateV1 error: %v", lErr)
	}

	// Close() clears cached state and fails subsequent lookups.
	if err := mat.Close(); err != nil {
		t.Fatalf("mat.Close: %v", err)
	}
	if mat.nativeResolver.read != nil || mat.nativeResolver.lastTpl.Load() != nil {
		t.Fatalf("Close() did not clear nativeResolver")
	}
	if _, err := mat.nativeResolver.lookupTemplateV1(ids[0]); !errors.Is(err, errTemplateV1MissingResolver) {
		t.Fatalf("lookup after Close = %v, want errTemplateV1MissingResolver", err)
	}
}

// w9MockFallbackAllocator implements backenddb.NativeSemanticAllocator WITHOUT
// nativeExternalResizableValueAllocator to verify the AdmitNativeBytes(0) fallback.
type w9MockFallbackAllocator struct {
	budget     *memtable.COWBudget
	admitCalls atomic.Int64
}

func (a *w9MockFallbackAllocator) Limits() memtable.COWLimits { return a.budget.Limits() }
func (a *w9MockFallbackAllocator) AdmitNativeBytes(n uint64) (*memtable.COWExternalLease, error) {
	a.admitCalls.Add(1)
	return a.budget.AcquireExternal(n)
}
func (a *w9MockFallbackAllocator) AcquireRetention(n uint64) (retainedalloc.Lease, error) {
	return a.budget.AcquireRetention(n)
}
func (a *w9MockFallbackAllocator) NewNativeCOWWriter(n uint64) (*memtable.COWWriter, error) {
	return memtable.NewCOWWriter(a.budget)
}

// w9MockResizableValueAllocator implements BOTH backenddb.NativeSemanticAllocator
// AND nativeExternalResizableValueAllocator.
type w9MockResizableValueAllocator struct {
	w9MockFallbackAllocator
	resizableCalls atomic.Int64
}

func (a *w9MockResizableValueAllocator) AcquireExternalResizableValue(n uint64) (memtable.COWExternalLease, error) {
	a.resizableCalls.Add(1)
	p, err := a.budget.AcquireExternal(n)
	if err != nil {
		return memtable.COWExternalLease{}, err
	}
	// Move once into caller's value slot before any Resize/Close; discard p.
	return *p, nil
}

type w9MockCaptureWithAllocator struct {
	backenddb.NativeSemanticCapture
	alloc backenddb.NativeSemanticAllocator
}

func (c *w9MockCaptureWithAllocator) NativeAllocator() backenddb.NativeSemanticAllocator {
	return c.alloc
}

func TestW9_1433_NativeExternalResizableValueAllocatorMissPathAndFallback(t *testing.T) {
	// 1. Direct unit test of nativeResizableTempLease with both mock allocators + ErrCOWCapacity.
	limits := memtable.DefaultCOWLimits()
	limits.MaxGenerationBytes = 1 << 20
	limits.MaxTotalBytes = 1 << 20
	limits.MaxInFlightBytes = 1 << 20
	limits.MaxRetiredBytes = 1 << 20

	t.Run("resizable_value_allocator", func(t *testing.T) {
		budget, err := memtable.NewCOWBudget(limits)
		if err != nil {
			t.Fatalf("NewCOWBudget: %v", err)
		}
		defer budget.Close()
		alloc := &w9MockResizableValueAllocator{w9MockFallbackAllocator: w9MockFallbackAllocator{budget: budget}}

		var lease nativeResizableTempLease
		if err := lease.acquire(alloc); err != nil {
			t.Fatalf("acquire: %v", err)
		}
		if !lease.useVal || alloc.resizableCalls.Load() != 1 || alloc.admitCalls.Load() != 0 {
			t.Fatalf("expected AcquireExternalResizableValue path: useVal=%v resizable=%d admit=%d",
				lease.useVal, alloc.resizableCalls.Load(), alloc.admitCalls.Load())
		}
		if err := lease.admit(4096); err != nil {
			t.Fatalf("admit(4096): %v", err)
		}
		if err := lease.admit(8192); err != nil {
			t.Fatalf("admit(8192): %v", err)
		}
		if lease.charge != 12288 {
			t.Fatalf("charge = %d, want 12288", lease.charge)
		}
		if err := lease.admit(2 << 20); !errors.Is(err, memtable.ErrCOWCapacity) {
			t.Fatalf("oversized admit = %v, want ErrCOWCapacity", err)
		}
		lease.close()
		if st := budget.Stats(); st.ExternalBytes != 0 || st.ReservedBytes != 0 || st.ExternalLeases != 0 || st.TotalBytes != st.ControlBytes {
			t.Fatalf("budget leak after close: %+v", st)
		}
	})

	t.Run("fallback_admit_native_bytes", func(t *testing.T) {
		budget, err := memtable.NewCOWBudget(limits)
		if err != nil {
			t.Fatalf("NewCOWBudget: %v", err)
		}
		defer budget.Close()
		alloc := &w9MockFallbackAllocator{budget: budget}

		var lease nativeResizableTempLease
		if err := lease.acquire(alloc); err != nil {
			t.Fatalf("acquire: %v", err)
		}
		if lease.useVal || alloc.admitCalls.Load() != 1 {
			t.Fatalf("expected AdmitNativeBytes fallback: useVal=%v admit=%d", lease.useVal, alloc.admitCalls.Load())
		}
		if err := lease.admit(4096); err != nil {
			t.Fatalf("admit(4096): %v", err)
		}
		if err := lease.admit(2 << 20); !errors.Is(err, memtable.ErrCOWCapacity) {
			t.Fatalf("oversized admit = %v, want ErrCOWCapacity", err)
		}
		lease.close()
		if st := budget.Stats(); st.ExternalBytes != 0 || st.ReservedBytes != 0 || st.ExternalLeases != 0 || st.TotalBytes != st.ControlBytes {
			t.Fatalf("budget leak after close: %+v", st)
		}
	})

	// 2. End-to-end miss path through NativeJSONRead.lookupTemplateV1 and
	//    materializerNativeTemplateResolver.lookupTemplateV1NoCache with mock resizable allocator.
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()
	var enc TemplateV1Encoder
	env, err := enc.EncodeDocumentJSON([]byte(`{"a":42,"b":"hello"}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), env); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	stored, err := col.Get([]byte("k1"))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	ref, err := parseTemplateV1StoredDocument(stored)
	if err != nil {
		t.Fatalf("parseTemplateV1StoredDocument: %v", err)
	}

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

	budget, err := memtable.NewCOWBudget(limits)
	if err != nil {
		t.Fatalf("NewCOWBudget: %v", err)
	}
	defer budget.Close()
	mockAlloc := &w9MockResizableValueAllocator{w9MockFallbackAllocator: w9MockFallbackAllocator{budget: budget}}

	// Temporarily wrap nr.capture so NativeAllocator() returns mockAlloc,
	// then restore before Close() so native ownership releases cleanly.
	nr := mat.nativeRead
	nr.mu.Lock()
	origCapture := nr.capture
	nr.capture = &w9MockCaptureWithAllocator{NativeSemanticCapture: origCapture, alloc: mockAlloc}
	nr.mu.Unlock()
	defer func() {
		nr.mu.Lock()
		if nr.templateCacheLease != nil {
			nr.templateCacheLease.Close()
			nr.templateCacheLease = nil
			nr.templateCache = nil
			nr.templateCacheBytes = 0
			nr.templateCacheRetainedBytes = 0
		}
		nr.capture = origCapture
		nr.mu.Unlock()
	}()

	// Miss via lookupTemplateV1NoCache must invoke AcquireExternalResizableValue.
	res := &materializerNativeTemplateResolver{read: nr, skipOptionalCache: true}
	tpl, err := res.lookupTemplateV1(ref.templateID)
	if err != nil || tpl == nil || tpl.id != ref.templateID {
		t.Fatalf("lookupTemplateV1NoCache miss = (%v, %v)", tpl, err)
	}
	if mockAlloc.resizableCalls.Load() != 1 || mockAlloc.admitCalls.Load() != 0 {
		t.Fatalf("lookupTemplateV1NoCache alloc counts: resizable=%d admit=%d, want (1, 0)",
			mockAlloc.resizableCalls.Load(), mockAlloc.admitCalls.Load())
	}
	if st := budget.Stats(); st.ExternalBytes != 0 || st.ReservedBytes != 0 || st.ExternalLeases != 0 || st.TotalBytes != st.ControlBytes {
		t.Fatalf("budget leak after lookupTemplateV1NoCache: %+v", st)
	}

	// Miss via NativeJSONRead.lookupTemplateV1 must invoke AcquireExternalResizableValue for temp lease.
	tpl2, err := nr.lookupTemplateV1(ref.templateID)
	if err != nil || tpl2 == nil || tpl2.id != ref.templateID {
		t.Fatalf("NativeJSONRead.lookupTemplateV1 miss = (%v, %v)", tpl2, err)
	}
	if mockAlloc.resizableCalls.Load() != 2 {
		t.Fatalf("NativeJSONRead.lookupTemplateV1 resizableCalls = %d, want 2", mockAlloc.resizableCalls.Load())
	}
	// Release templateCacheLease and confirm zero budget leak.
	nr.mu.Lock()
	if lease := nr.detachTemplateCache(); lease != nil {
		lease.Close()
	}
	nr.mu.Unlock()
	if st := budget.Stats(); st.ExternalBytes != 0 || st.ReservedBytes != 0 || st.ExternalLeases != 0 || st.TotalBytes != st.ControlBytes {
		t.Fatalf("budget leak after detaching template cache: %+v", st)
	}
}

// --- Wave 9 W9-3 (#1433) Benchmarks ---

func BenchmarkW9_3_AssignTemplateV1SingleExisting(b *testing.B) {
	rec := w9MakeTemplateRecord(b, []string{"account_id", "amount", "created_at", "currency", "id", "status"})
	fallback := &templateV1MemoryResolver{}
	if err := fallback.addTemplate(&templateV1Template{id: 1, hash: rec.hash, fields: rec.tpl.fields}); err != nil {
		b.Fatalf("fallback.addTemplate: %v", err)
	}
	records := []templateV1Record{rec}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		mem, pub, learned, err := assignTemplateV1RecordIDs(records, fallback, false)
		if err != nil || len(pub) != 0 || len(learned) != 0 {
			b.Fatalf("assignTemplateV1RecordIDs: mem=%v pub=%d learned=%d err=%v", mem, len(pub), len(learned), err)
		}
	}
}

func BenchmarkW9_3_PrepareTemplateV1SingleExisting(b *testing.B) {
	var enc TemplateV1Encoder
	env, err := enc.EncodeDocumentJSON([]byte(`{"id":1,"account_id":42,"amount":100,"currency":"USD","status":"ok","created_at":1700000000}`))
	if err != nil {
		b.Fatalf("EncodeDocumentJSON: %v", err)
	}
	parsed, err := parseTemplateV1InsertEnvelope(env)
	if err != nil || len(parsed.records) != 1 {
		b.Fatalf("parseTemplateV1InsertEnvelope: len=%d err=%v", len(parsed.records), err)
	}
	fallback := &templateV1MemoryResolver{}
	if err := fallback.addTemplate(&templateV1Template{id: 1, hash: parsed.records[0].hash, fields: parsed.records[0].tpl.fields}); err != nil {
		b.Fatalf("fallback.addTemplate: %v", err)
	}
	docs := [][]byte{env}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		prepared, pub, _, _, err := prepareTemplateV1InsertDocumentsWithOptions(docs, fallback, false, true, true, nil)
		if err != nil || len(prepared) != 1 || len(pub) != 0 {
			b.Fatalf("prepareTemplateV1InsertDocumentsWithOptions: prepared=%d pub=%d err=%v", len(prepared), len(pub), err)
		}
	}
}

func BenchmarkW9_3_PatchTemplateV1SingleSchema(b *testing.B) {
	const numRows = 64
	owner, mgr, col, _, storedDocs := w5PatchSetupRowSchemaBench(b, numRows)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		b.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

	patches := []TemplateV1FieldPatch{
		PatchIncInt64("counter", 1),
		PatchSetString("tag", "updated-hot"),
	}
	// Warm up one call.
	warm, chg, err := mat.PatchTemplateV1Document(storedDocs[0], patches)
	if err != nil || !chg {
		b.Fatalf("warmup PatchTemplateV1Document: chg=%v err=%v", chg, err)
	}

	b.Run("Owned", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var sink []byte
		for i := 0; i < b.N; i++ {
			out, changed, err := mat.PatchTemplateV1Document(storedDocs[i&(numRows-1)], patches)
			if err != nil || !changed {
				b.Fatalf("PatchTemplateV1Document: changed=%v err=%v", changed, err)
			}
			sink = out
		}
		_ = sink
	})

	b.Run("Into", func(b *testing.B) {
		dst := make([]byte, 0, len(warm)+128)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, changed, err := mat.PatchTemplateV1DocumentInto(dst[:0], storedDocs[i&(numRows-1)], patches)
			if err != nil || !changed {
				b.Fatalf("PatchTemplateV1DocumentInto: changed=%v err=%v", changed, err)
			}
			dst = out
		}
	})
}

func BenchmarkW9_3_MaterializerLookupTemplateV1(b *testing.B) {
	owner, mgr, col, _, storedDocs := w5PatchSetupRowSchemaBench(b, 4)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	ref, err := parseTemplateV1StoredDocument(storedDocs[0])
	if err != nil {
		b.Fatalf("parseTemplateV1StoredDocument: %v", err)
	}

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		b.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

	res := mat.activeTemplateV1Resolver().(*materializerNativeTemplateResolver)
	if _, err := res.lookupTemplateV1(ref.templateID); err != nil {
		b.Fatalf("warmup lookupTemplateV1: %v", err)
	}

	b.Run("CacheHit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var sink *templateV1Template
		for i := 0; i < b.N; i++ {
			tpl, err := res.lookupTemplateV1(ref.templateID)
			if err != nil {
				b.Fatalf("lookupTemplateV1: %v", err)
			}
			sink = tpl
		}
		_ = sink
	})

	b.Run("NoCacheMiss", func(b *testing.B) {
		nr := mat.nativeRead
		nr.mu.Lock()
		if lease := nr.detachTemplateCache(); lease != nil {
			lease.Close()
		}
		nr.mu.Unlock()
		noCacheRes := &materializerNativeTemplateResolver{read: nr, skipOptionalCache: true}
		b.ReportAllocs()
		b.ResetTimer()
		var sink *templateV1Template
		for i := 0; i < b.N; i++ {
			tpl, err := noCacheRes.lookupTemplateV1(ref.templateID)
			if err != nil {
				b.Fatalf("lookupTemplateV1NoCache: %v", err)
			}
			sink = tpl
		}
		_ = sink
	})
}

func BenchmarkW9_3_NativeJSONTxnTemplateOptions(b *testing.B) {
	owner, mgr, col, _, _ := w5PatchSetupRowSchemaBench(b, 1)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	opts := collectionOptions{documentFormat: DocumentFormatTemplateV1}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := col.nativeJSON.Begin(col.name)
		if err != nil {
			b.Fatalf("Begin: %v", err)
		}
		g := tx.binding(col.name)
		gotOpts, err := tx.templateOptions(g, opts)
		if err != nil || gotOpts.templateResolver == nil {
			_ = tx.Close()
			b.Fatalf("templateOptions: opts=%+v err=%v", gotOpts, err)
		}
		if err := tx.Close(); err != nil {
			b.Fatalf("Close: %v", err)
		}
	}
}
