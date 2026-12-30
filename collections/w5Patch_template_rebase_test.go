package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/memtable"
)

func w5PatchSetupRowSchemaBench(tb testing.TB, count int) (borrowedScanFixtureDB, *CollectionManager, *Collection, [][]byte, [][]byte) {
	tb.Helper()
	owner, mgr, _ := openBorrowedScanFixture(tb, tb.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	schema := &RowSchema{
		OrderedPrimaryKeyIDs: true,
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: RowColInt64},
			{Name: "counter", Type: RowColInt64},
			{Name: "score", Type: RowColFloat64},
			{Name: "tag", Type: RowColString},
			{Name: "payload", Type: RowColBytes},
		},
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "w5_patch_rows",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema:      schema,
		},
	}); err != nil {
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("w5_patch_rows")
	if err != nil {
		tb.Fatalf("OpenCollection: %v", err)
	}

	ids := make([][]byte, count)
	rows := make([][]RowValue, count)
	payload := []byte("0123456789abcdef0123456789abcdef")
	for i := 0; i < count; i++ {
		idBytes, err := EncodeRowPrimaryKeyID(schema.Columns[0], RowInt64(int64(i+1)))
		if err != nil {
			tb.Fatalf("EncodeRowPrimaryKeyID(%d): %v", i, err)
		}
		ids[i] = idBytes
		rows[i] = []RowValue{
			RowInt64(int64(i + 1)),
			RowInt64(int64(i % 16)),
			RowInt64(int64(i * 10)),
			RowFloat64(float64(i) * 0.5),
			RowString(fmt.Sprintf("tag-%04d", i%32)),
			RowBytes(payload),
		}
	}
	if _, err := col.InsertRowBatch(ids, rows); err != nil {
		tb.Fatalf("InsertRowBatch: %v", err)
	}

	storedDocs := make([][]byte, count)
	for i := 0; i < count; i++ {
		doc, err := col.Get(ids[i])
		if err != nil {
			tb.Fatalf("Get(%d): %v", i, err)
		}
		storedDocs[i] = doc
	}
	return owner, mgr, col, ids, storedDocs
}

func TestW5Patch_PatchTemplateV1Document_SingleAndMultiTemplateAndAliasing(t *testing.T) {
	for _, native := range []bool{false, true} {
		name := "legacy"
		if native {
			name = "native"
		}
		t.Run(name, func(t *testing.T) {
			owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), native, 64, DocumentFormatTemplateV1, true)
			defer func() {
				_ = mgr.Close()
				_ = owner.Close()
			}()

			// Insert:
			// 1) flat slotted TD1D (>= 4 fields) with scalar array
			// 2) flat unslotted TD1D (< 4 fields)
			// 3) nested multi-template TD1D (nested object + array of objects)
			// 4) second flat template with different schema
			docs := []struct {
				id  string
				raw string
			}{
				{"flat_slotted", `{"a":1,"b":"hello","c":true,"d":3.5,"e":[1,2,3]}`},
				{"flat_unslotted", `{"x":10,"y":"short"}`},
				{"nested_multi", `{"a":1,"b":"keep","meta":{"k":"v1","n":7},"items":[{"sku":"s1","qty":2},{"sku":"s2","qty":5}]}`},
				{"other_flat", `{"alpha":100,"beta":"b","gamma":false,"delta":99}`},
			}
			var enc TemplateV1Encoder
			stored := make(map[string][]byte, len(docs))
			for _, d := range docs {
				env, err := enc.EncodeDocumentJSON([]byte(d.raw))
				if err != nil {
					t.Fatalf("EncodeDocumentJSON(%s): %v", d.id, err)
				}
				if _, err := col.Insert([]byte(d.id), env); err != nil {
					t.Fatalf("Insert(%s): %v", d.id, err)
				}
				raw, err := col.Get([]byte(d.id))
				if err != nil {
					t.Fatalf("Get(%s): %v", d.id, err)
				}
				stored[d.id] = raw
			}

			mat, err := col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
			}
			defer func() { _ = mat.Close() }()

			// 1. Flat slotted patch + verify byte-for-byte parity with reference envelope.
			out1, chg1, err := mat.PatchTemplateV1Document(stored["flat_slotted"], []TemplateV1FieldPatch{
				PatchIncInt64("a", 5),
				PatchSetString("b", "world-longer-value"),
			})
			if err != nil || !chg1 {
				t.Fatalf("flat_slotted patch: chg=%v err=%v", chg1, err)
			}
			snap1 := bytes.Clone(out1)

			// Verify JSON materialization of returned TD1I+TD1H envelope.
			j1, err := mat.StoredDocumentJSON(out1)
			if err != nil {
				t.Fatalf("StoredDocumentJSON(out1): %v", err)
			}
			var m1 map[string]any
			if err := json.Unmarshal(j1, &m1); err != nil {
				t.Fatalf("Unmarshal(j1): %v", err)
			}
			if m1["a"] != float64(6) || m1["b"] != "world-longer-value" || m1["c"] != true {
				t.Fatalf("unexpected flat_slotted patched JSON: %s", string(j1))
			}

			// 2. Flat unslotted patch (< 4 fields).
			out2, chg2, err := mat.PatchTemplateV1Document(stored["flat_unslotted"], []TemplateV1FieldPatch{
				PatchIncInt64("x", 3),
			})
			if err != nil || !chg2 {
				t.Fatalf("flat_unslotted patch: chg=%v err=%v", chg2, err)
			}
			snap2 := bytes.Clone(out2)

			// 3. Nested multi-template patch (both direct nested update & schema-changing field addition).
			out3, chg3, err := mat.PatchTemplateV1Document(stored["nested_multi"], []TemplateV1FieldPatch{
				PatchIncInt64("meta.n", 10),
				PatchSetString("b", "mutated"),
			})
			if err != nil || !chg3 {
				t.Fatalf("nested_multi patch: chg=%v err=%v", chg3, err)
			}
			snap3 := bytes.Clone(out3)
			j3, err := mat.StoredDocumentJSON(out3)
			if err != nil {
				t.Fatalf("StoredDocumentJSON(out3): %v", err)
			}
			var m3 map[string]any
			if err := json.Unmarshal(j3, &m3); err != nil {
				t.Fatalf("Unmarshal(j3): %v", err)
			}
			if m3["b"] != "mutated" || m3["meta"].(map[string]any)["n"] != float64(17) {
				t.Fatalf("unexpected nested_multi JSON: %s", string(j3))
			}

			// 4. Schema-changing patch on nested_multi (introduces new root template while keeping nested templates!).
			out4, chg4, err := mat.PatchTemplateV1Document(stored["nested_multi"], []TemplateV1FieldPatch{
				PatchSetString("brand_new_field", "added"),
			})
			if err != nil || !chg4 {
				t.Fatalf("nested_multi schema-change patch: chg=%v err=%v", chg4, err)
			}
			j4, err := mat.StoredDocumentJSON(out4)
			if err != nil {
				t.Fatalf("StoredDocumentJSON(out4): %v", err)
			}
			var m4 map[string]any
			if err := json.Unmarshal(j4, &m4); err != nil {
				t.Fatalf("Unmarshal(j4): %v", err)
			}
			if m4["brand_new_field"] != "added" || m4["meta"].(map[string]any)["k"] != "v1" {
				t.Fatalf("unexpected schema-changed nested_multi JSON: %s", string(j4))
			}

			// 5. Patch different flat template and verify out1/out2/out3 NEVER aliased scratch!
			out5, chg5, err := mat.PatchTemplateV1Document(stored["other_flat"], []TemplateV1FieldPatch{
				PatchIncInt64("alpha", 1),
				PatchSetString("beta", "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"),
			})
			if err != nil || !chg5 {
				t.Fatalf("other_flat patch: chg=%v err=%v", chg5, err)
			}
			if !bytes.Equal(out1, snap1) {
				t.Fatalf("out1 mutated after subsequent calls (scratch aliasing!)")
			}
			if !bytes.Equal(out2, snap2) {
				t.Fatalf("out2 mutated after subsequent calls (scratch aliasing!)")
			}
			if !bytes.Equal(out3, snap3) {
				t.Fatalf("out3 mutated after subsequent calls (scratch aliasing!)")
			}
			if byteSlicesAlias(out1, mat.patchDocBuf) || byteSlicesAlias(out1, mat.hashDocBuf) ||
				byteSlicesAlias(out3, mat.patchDocBuf) || byteSlicesAlias(out3, mat.hashDocBuf) ||
				byteSlicesAlias(out5, mat.patchDocBuf) || byteSlicesAlias(out5, mat.hashDocBuf) {
				t.Fatalf("returned envelope aliases materializer scratch buffer")
			}

			// 6. No-op patch returns (nil, false, nil) and leaves materializer intact.
			outNoop, chgNoop, err := mat.PatchTemplateV1Document(stored["flat_slotted"], []TemplateV1FieldPatch{
				PatchSetInt64("a", 1),
				PatchSetString("b", "hello"),
			})
			if err != nil || chgNoop || outNoop != nil {
				t.Fatalf("noop patch: out=%v chg=%v err=%v, want (nil,false,nil)", outNoop, chgNoop, err)
			}

			// 7. Staged TD1I+TD1H input (chaining PatchTemplateV1Document on out1 and out4).
			out1Chained, chg1Chained, err := mat.PatchTemplateV1Document(out1, []TemplateV1FieldPatch{
				PatchIncInt64("a", 4),
			})
			if err != nil || !chg1Chained {
				t.Fatalf("staged TD1I input patch: chg=%v err=%v", chg1Chained, err)
			}
			j1c, err := mat.StoredDocumentJSON(out1Chained)
			if err != nil {
				t.Fatalf("StoredDocumentJSON(out1Chained): %v", err)
			}
			var m1c map[string]any
			if err := json.Unmarshal(j1c, &m1c); err != nil {
				t.Fatalf("Unmarshal(j1c): %v", err)
			}
			if m1c["a"] != float64(10) || m1c["b"] != "world-longer-value" {
				t.Fatalf("unexpected staged chained JSON: %s", string(j1c))
			}

			// Verify StoredDocumentTemplateV1IngestEnvelope on flat, nested, and staged inputs.
			for _, id := range []string{"flat_slotted", "flat_unslotted", "nested_multi", "other_flat"} {
				env, err := mat.StoredDocumentTemplateV1IngestEnvelope(stored[id])
				if err != nil {
					t.Fatalf("StoredDocumentTemplateV1IngestEnvelope(%s): %v", id, err)
				}
				jOrig, err := mat.StoredDocumentJSON(stored[id])
				if err != nil {
					t.Fatalf("StoredDocumentJSON(orig %s): %v", id, err)
				}
				jEnv, err := mat.StoredDocumentJSON(env)
				if err != nil {
					t.Fatalf("StoredDocumentJSON(env %s): %v", id, err)
				}
				if !bytes.Equal(jOrig, jEnv) {
					t.Fatalf("envelope JSON mismatch for %s:\n got: %s\nwant: %s", id, jEnv, jOrig)
				}
			}

			// Verify Close() clears all cached materializer state.
			if err := mat.Close(); err != nil {
				t.Fatalf("mat.Close: %v", err)
			}
			if mat.nativeResolver.read != nil || mat.patchDocBuf != nil || mat.hashDocBuf != nil || mat.recByID != nil || mat.lastTplID != 0 {
				t.Fatalf("Close() did not clear cached materializer fields")
			}
		})
	}
}

func TestW5Patch_PatchTemplateV1Document_ManyTemplateIDsAndCacheBound(t *testing.T) {
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	var enc TemplateV1Encoder
	const distinctTemplates = materializerTemplateRecordCacheMaxEntries + 12
	storedDocs := make([][]byte, distinctTemplates)
	for i := 0; i < distinctTemplates; i++ {
		id := []byte(fmt.Sprintf("doc-%03d", i))
		raw := fmt.Sprintf(`{"v":%d,"k%03d":"val","c":1,"d":2}`, i, i)
		env, err := enc.EncodeDocumentJSON([]byte(raw))
		if err != nil {
			t.Fatalf("EncodeDocumentJSON(%d): %v", i, err)
		}
		if _, err := col.Insert(id, env); err != nil {
			t.Fatalf("Insert(%d): %v", i, err)
		}
		doc, err := col.Get(id)
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		storedDocs[i] = doc
	}

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

	// Interleave patches across > 64 distinct template IDs and verify cache stays bounded.
	for i := 0; i < distinctTemplates; i++ {
		env, chg, err := mat.PatchTemplateV1Document(storedDocs[i], []TemplateV1FieldPatch{PatchIncInt64("v", 100)})
		if err != nil || !chg {
			t.Fatalf("PatchTemplateV1Document(%d): chg=%v err=%v", i, chg, err)
		}
		if len(mat.recByID) > materializerTemplateRecordCacheMaxEntries {
			t.Fatalf("recByID exceeded bound: %d > %d", len(mat.recByID), materializerTemplateRecordCacheMaxEntries)
		}
		j, err := mat.StoredDocumentJSON(env)
		if err != nil {
			t.Fatalf("StoredDocumentJSON(%d): %v", i, err)
		}
		var m map[string]any
		if err := json.Unmarshal(j, &m); err != nil {
			t.Fatalf("Unmarshal(%d): %v", i, err)
		}
		if m["v"] != float64(i+100) {
			t.Fatalf("doc %d v = %v, want %d", i, m["v"], i+100)
		}
	}
}

func TestW5Patch_PrepareUpdateBatchItems_Contracts(t *testing.T) {
	noop := func(doc []byte) ([]byte, bool, error) { return doc, false, nil }

	if got, err := prepareUpdateBatchItems(nil); err != nil || got != nil {
		t.Fatalf("empty batch: got=%v err=%v", got, err)
	}
	id0 := []byte("id-alpha")
	one, err := prepareUpdateBatchItems([]UpdateBatchItem{{DocumentID: id0, Update: noop}})
	if err != nil || len(one) != 1 || !bytes.Equal(one[0].DocumentID, id0) {
		t.Fatalf("single item: got=%v err=%v", one, err)
	}
	id0[0] = 'X'
	if string(one[0].DocumentID) != "id-alpha" {
		t.Fatalf("single item DocumentID aliased caller slice: %q", one[0].DocumentID)
	}

	idA := []byte("doc-a")
	idB := []byte("doc-b")
	many, err := prepareUpdateBatchItems([]UpdateBatchItem{
		{DocumentID: idA, Update: noop},
		{DocumentID: idB, Update: noop},
	})
	if err != nil || len(many) != 2 {
		t.Fatalf("multi item: len=%d err=%v", len(many), err)
	}
	// Mutating caller slices must not affect prepared IDs.
	idA[0] = 'Z'
	idB[0] = 'Y'
	if string(many[0].DocumentID) != "doc-a" || string(many[1].DocumentID) != "doc-b" {
		t.Fatalf("multi item DocumentIDs aliased caller: %q, %q", many[0].DocumentID, many[1].DocumentID)
	}
	// Appending to many[0].DocumentID must NOT overwrite many[1].DocumentID (3-index cap check).
	_ = append(many[0].DocumentID, '!', '!', '!')
	if string(many[1].DocumentID) != "doc-b" {
		t.Fatalf("append to many[0].DocumentID corrupted many[1].DocumentID: %q", many[1].DocumentID)
	}

	// Duplicate ID must fail with ErrDuplicateDocumentID, taking input-order
	// precedence over a later empty ID or nil Update.
	if _, err := prepareUpdateBatchItems([]UpdateBatchItem{
		{DocumentID: []byte("dup"), Update: noop},
		{DocumentID: []byte("dup"), Update: noop},
		{DocumentID: nil, Update: nil},
	}); !errors.Is(err, ErrDuplicateDocumentID) {
		t.Fatalf("duplicate-before-empty err = %v, want ErrDuplicateDocumentID", err)
	}
}

func TestW5Patch_PatchTemplateV1Document_OversizedScratchReleasedOnExitAndError(t *testing.T) {
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	// Build a wide document with > materializerPatchScratchMaxRetainSliceCap fields.
	const wideFields = materializerPatchScratchMaxRetainSliceCap + 16
	var rawBuf bytes.Buffer
	rawBuf.WriteByte('{')
	for i := 0; i < wideFields; i++ {
		if i > 0 {
			rawBuf.WriteByte(',')
		}
		fmt.Fprintf(&rawBuf, `"f%03d":%d`, i, i)
	}
	rawBuf.WriteByte('}')

	var enc TemplateV1Encoder
	env, err := enc.EncodeDocumentJSON(rawBuf.Bytes())
	if err != nil {
		t.Fatalf("EncodeDocumentJSON: %v", err)
	}
	if _, err := col.Insert([]byte("wide"), env); err != nil {
		t.Fatalf("Insert wide: %v", err)
	}
	stored, err := col.Get([]byte("wide"))
	if err != nil {
		t.Fatalf("Get wide: %v", err)
	}

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

	// 1. Rejected oversized patch list (> 64 patches with a duplicate path at end):
	// oversized parsed backing array must be dropped on error exit!
	badPatches := make([]TemplateV1FieldPatch, 0, wideFields+1)
	for i := 0; i < wideFields; i++ {
		badPatches = append(badPatches, PatchSetInt64(fmt.Sprintf("f%03d", i), int64(i+1)))
	}
	badPatches = append(badPatches, PatchSetInt64("f000", 999))
	if _, _, err := mat.PatchTemplateV1Document(stored, badPatches); err == nil {
		t.Fatalf("expected duplicate path error on badPatches")
	}
	if cap(mat.patchScratch.parsed) > materializerPatchScratchMaxRetainSliceCap {
		t.Fatalf("oversized patchScratch.parsed retained after error: cap=%d", cap(mat.patchScratch.parsed))
	}

	// 2. Successful oversized patch (> 64 fields & > 64 KiB payload):
	// all oversized scratch slices and patchDocBuf must be released on exit!
	bigPatches := make([]TemplateV1FieldPatch, 0, wideFields)
	bigStr := string(bytes.Repeat([]byte("a"), templateV1PatchScratchMaxRetainBytes+1024))
	for i := 0; i < wideFields; i++ {
		if i == 0 {
			bigPatches = append(bigPatches, PatchSetString("f000", bigStr))
		} else {
			bigPatches = append(bigPatches, PatchIncInt64(fmt.Sprintf("f%03d", i), 1))
		}
	}
	if _, chg, err := mat.PatchTemplateV1Document(stored, bigPatches); err != nil || !chg {
		t.Fatalf("bigPatches: chg=%v err=%v", chg, err)
	}
	if cap(mat.patchScratch.parsed) > materializerPatchScratchMaxRetainSliceCap ||
		cap(mat.patchScratch.replacements) > materializerPatchScratchMaxRetainSliceCap ||
		cap(mat.patchScratch.offsets) > materializerPatchScratchMaxRetainSliceCap ||
		cap(mat.patchScratch.encBuf) > templateV1PatchScratchMaxRetainBytes ||
		cap(mat.patchDocBuf) > templateV1PatchScratchMaxRetainBytes {
		t.Fatalf("oversized patch scratch retained: parsed=%d repls=%d offsets=%d encBuf=%d patchDocBuf=%d",
			cap(mat.patchScratch.parsed), cap(mat.patchScratch.replacements),
			cap(mat.patchScratch.offsets), cap(mat.patchScratch.encBuf), cap(mat.patchDocBuf))
	}
}

func TestW5Patch_StoredDocumentJSONMaterializer_NativeBudgetAccountingAndTightSkip(t *testing.T) {
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	var enc TemplateV1Encoder
	env, err := enc.EncodeDocumentJSON([]byte(`{"a":1,"b":"hello","c":true,"d":2.5}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), env); err != nil {
		t.Fatalf("Insert k1: %v", err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint k1: %v", err)
	}
	stored, err := col.Get([]byte("k1"))
	if err != nil {
		t.Fatalf("Get k1: %v", err)
	}

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

	// Warm NativeJSONRead.templateCache so lookupTemplateV1 hits cache when we
	// saturate the COW budget for optional materializer retention.
	if _, err := mat.StoredDocumentJSON(stored); err != nil {
		t.Fatalf("warm StoredDocumentJSON: %v", err)
	}

	// Drain remaining native allocator capacity via temporary test leases so
	// optional record/scratch retention cannot be admitted.
	mat.nativeRead.mu.Lock()
	alloc := mat.nativeRead.capture.NativeAllocator()
	mat.nativeRead.mu.Unlock()
	if alloc == nil {
		t.Fatalf("expected non-nil NativeAllocator")
	}
	var drainLeases []interface{ Close() }
	for step := uint64(64 << 20); step >= 1; step >>= 1 {
		for {
			l, lErr := alloc.AdmitNativeBytes(step)
			if lErr != nil {
				break
			}
			drainLeases = append(drainLeases, l)
		}
	}
	releaseDrain := func() {
		for _, l := range drainLeases {
			l.Close()
		}
		drainLeases = nil
	}
	defer releaseDrain()

	// Under exhausted native budget, PatchTemplateV1Document must STILL succeed
	// while gracefully skipping optional record/scratch retention!
	outTight, chg, err := mat.PatchTemplateV1Document(stored, []TemplateV1FieldPatch{PatchIncInt64("a", 5)})
	if err != nil || !chg || len(outTight) == 0 {
		t.Fatalf("PatchTemplateV1Document under tight budget: chg=%v len=%d err=%v", chg, len(outTight), err)
	}
	mat.mu.Lock()
	tightLease := mat.retainLease
	tightBytes := mat.retainLeaseBytes
	tightTplID := mat.lastTplID
	tightPatchCap := cap(mat.patchDocBuf)
	tightParsedCap := cap(mat.patchScratch.parsed)
	mat.mu.Unlock()
	if tightLease != nil || tightBytes != 0 || tightTplID != 0 || tightPatchCap != 0 || tightParsedCap != 0 {
		t.Fatalf("expected optional retention skipped under tight budget: lease=%v bytes=%d tplID=%d patchCap=%d parsedCap=%d",
			tightLease, tightBytes, tightTplID, tightPatchCap, tightParsedCap)
	}

	// Release budget pressure; subsequent patch must retain and charge its lease.
	releaseDrain()
	outWarm, chg, err := mat.PatchTemplateV1Document(stored, []TemplateV1FieldPatch{PatchIncInt64("a", 7)})
	if err != nil || !chg || len(outWarm) == 0 {
		t.Fatalf("PatchTemplateV1Document after releasing budget: chg=%v len=%d err=%v", chg, len(outWarm), err)
	}
	mat.mu.Lock()
	warmLease := mat.retainLease
	warmBytes := mat.retainLeaseBytes
	warmRecBytes := mat.recRetainedBytes
	warmExpected := warmRecBytes + mat.computeRetainedScratchBytesLocked()
	mat.mu.Unlock()
	if warmLease == nil || warmBytes == 0 || warmRecBytes == 0 || warmBytes != warmExpected {
		t.Fatalf("expected retained lease matching retained bytes: lease=%v bytes=%d recBytes=%d expected=%d",
			warmLease, warmBytes, warmRecBytes, warmExpected)
	}

	// Close must release the native retention lease cleanly.
	if err := mat.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if mat.retainLease != nil || mat.retainLeaseBytes != 0 || mat.recRetainedBytes != 0 {
		t.Fatalf("expected retainLease released on Close: lease=%v bytes=%d recBytes=%d",
			mat.retainLease, mat.retainLeaseBytes, mat.recRetainedBytes)
	}
}

func TestW5Patch_StoredDocumentJSONMaterializer_NativeBudgetReclaimOnCacheMiss(t *testing.T) {
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	var enc TemplateV1Encoder
	insertDoc := func(id, rawJSON string) []byte {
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
		return stored
	}

	// Build 32 distinct wide templates to warm materializer retained memory (>= 64 KiB),
	// exceeding both uncached template lookup charge and StoredDocumentJSON materialization charge.
	warmDocs := make([][]byte, 32)
	for w := 0; w < len(warmDocs); w++ {
		var buf bytes.Buffer
		buf.WriteString(`{"v":1`)
		for f := 0; f < 40; f++ {
			fmt.Fprintf(&buf, `,"warm_tpl_%02d_long_field_name_%02d":"%s"`, w, f, "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
		}
		buf.WriteByte('}')
		warmDocs[w] = insertDoc(fmt.Sprintf("warm-%02d", w), buf.String())
	}

	// Uncached target documents with distinct templates (never touched during warm-up).
	docB := insertDoc("uncached-b", `{"b1":10,"b2":"beta","b3":true,"b4":2.5}`)
	docC := insertDoc("uncached-c", `{"c1":20,"c2":"gamma","c3":false,"c4":3.5}`)
	docD := insertDoc("uncached-d", `{"d1":30,"d2":"delta","d3":true,"d4":4.5}`)
	docE := insertDoc("uncached-e", `{"e1":40,"e2":"epsilon","e3":false,"e4":5.5}`)
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint docs: %v", err)
	}

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

	mat.nativeRead.mu.Lock()
	alloc := mat.nativeRead.capture.NativeAllocator()
	mat.nativeRead.mu.Unlock()
	if alloc == nil {
		t.Fatalf("expected non-nil NativeAllocator")
	}

	var drainLeases []interface{ Close() }
	releaseDrain := func() {
		for _, l := range drainLeases {
			l.Close()
		}
		drainLeases = nil
	}
	defer releaseDrain()

	warmAndDrain := func(stepName string) {
		t.Helper()
		releaseDrain()
		for i, wd := range warmDocs {
			if _, chg, err := mat.PatchTemplateV1Document(wd, []TemplateV1FieldPatch{PatchIncInt64("v", int64(i+1))}); err != nil || !chg {
				t.Fatalf("%s warm(%d): chg=%v err=%v", stepName, i, chg, err)
			}
		}
		mat.mu.Lock()
		retained := mat.retainLeaseBytes
		mat.mu.Unlock()
		if retained < 8<<10 {
			t.Fatalf("%s: expected >= 8 KiB retained lease bytes before drain, got %d", stepName, retained)
		}
		for step := uint64(64 << 20); step >= 1; step >>= 1 {
			for {
				l, lErr := alloc.AdmitNativeBytes(step)
				if lErr != nil {
					break
				}
				drainLeases = append(drainLeases, l)
			}
		}
		if probe, pErr := alloc.AdmitNativeBytes(64); pErr == nil {
			probe.Close()
			t.Fatalf("%s: expected native allocator saturated below 64 bytes", stepName)
		}
	}

	// 1. PatchTemplateV1Document on uncached Template B must reclaim retained memory and succeed.
	warmAndDrain("patch_docB")
	outB, chgB, err := mat.PatchTemplateV1Document(docB, []TemplateV1FieldPatch{PatchIncInt64("b1", 5)})
	if err != nil || !chgB || len(outB) == 0 {
		t.Fatalf("PatchTemplateV1Document(docB) after reclaim: chg=%v len=%d err=%v", chgB, len(outB), err)
	}
	releaseDrain()
	jB, err := mat.StoredDocumentJSON(outB)
	if err != nil {
		t.Fatalf("StoredDocumentJSON(outB): %v", err)
	}
	var mB map[string]any
	if err := json.Unmarshal(jB, &mB); err != nil || mB["b1"] != float64(15) {
		t.Fatalf("unexpected docB JSON: %s err=%v", jB, err)
	}

	// 2. StoredDocumentJSON on uncached Template C must reclaim retained memory and succeed.
	warmAndDrain("json_docC")
	jC, err := mat.StoredDocumentJSON(docC)
	if err != nil {
		t.Fatalf("StoredDocumentJSON(docC) after reclaim: %v", err)
	}
	var mC map[string]any
	if err := json.Unmarshal(jC, &mC); err != nil || mC["c1"] != float64(20) {
		t.Fatalf("unexpected docC JSON: %s err=%v", jC, err)
	}

	// 3. MaterializeJSONInto on uncached Template D must reclaim retained memory and succeed.
	warmAndDrain("materialize_docD")
	jD, err := mat.MaterializeJSONInto([]byte("stale-prefix"), docD)
	if err != nil {
		t.Fatalf("MaterializeJSONInto(docD) after reclaim: %v", err)
	}
	var mD map[string]any
	if err := json.Unmarshal(jD, &mD); err != nil || mD["d1"] != float64(30) {
		t.Fatalf("unexpected docD JSON: %s err=%v", jD, err)
	}

	// 4. StoredDocumentTemplateV1IngestEnvelope on uncached Template E must reclaim and succeed.
	warmAndDrain("envelope_docE")
	envE, err := mat.StoredDocumentTemplateV1IngestEnvelope(docE)
	if err != nil || len(envE) == 0 {
		t.Fatalf("StoredDocumentTemplateV1IngestEnvelope(docE) after reclaim: len=%d err=%v", len(envE), err)
	}
	releaseDrain()
	jE, err := mat.StoredDocumentJSON(envE)
	if err != nil {
		t.Fatalf("StoredDocumentJSON(envE): %v", err)
	}
	var mE map[string]any
	if err := json.Unmarshal(jE, &mE); err != nil || mE["e1"] != float64(40) {
		t.Fatalf("unexpected docE JSON: %s err=%v", jE, err)
	}
}

func TestW5Patch_StoredDocumentJSONMaterializer_ReclaimNativeTemplateCacheOnCapacity(t *testing.T) {
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	var enc TemplateV1Encoder
	insertDoc := func(id, rawJSON string) []byte {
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
		return stored
	}

	// Populate NativeJSONRead.templateCache ONLY (via StoredDocumentJSON, so
	// mat.retainLeaseBytes remains 0) with 32 distinct wide templates.
	warmDocs := make([][]byte, 32)
	for w := 0; w < len(warmDocs); w++ {
		var buf bytes.Buffer
		buf.WriteString(`{"v":1`)
		for f := 0; f < 32; f++ {
			fmt.Fprintf(&buf, `,"parsed_cache_tpl_%02d_field_%02d":"%s"`, w, f, "yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy")
		}
		buf.WriteByte('}')
		warmDocs[w] = insertDoc(fmt.Sprintf("pc-%02d", w), buf.String())
	}
	targetDoc := insertDoc("pc-target", `{"t1":7,"t2":"target","t3":true,"t4":1.25}`)
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint pc-target: %v", err)
	}

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

	for i, wd := range warmDocs {
		if _, err := mat.StoredDocumentJSON(wd); err != nil {
			t.Fatalf("warm StoredDocumentJSON(%d): %v", i, err)
		}
	}
	mat.mu.Lock()
	matRetain := mat.retainLeaseBytes
	mat.mu.Unlock()
	mat.nativeRead.mu.Lock()
	parsedCacheEntries := len(mat.nativeRead.templateCache)
	parsedCacheBytes := mat.nativeRead.templateCacheBytes
	alloc := mat.nativeRead.capture.NativeAllocator()
	mat.nativeRead.mu.Unlock()
	if matRetain != 0 {
		t.Fatalf("expected mat.retainLeaseBytes == 0 before patch, got %d", matRetain)
	}
	if parsedCacheEntries < len(warmDocs) || parsedCacheBytes == 0 {
		t.Fatalf("expected NativeJSONRead.templateCache populated: entries=%d bytes=%d", parsedCacheEntries, parsedCacheBytes)
	}

	// Saturate remaining native budget so ONLY reclaiming NativeJSONRead.templateCache
	// can free enough COW budget to load targetDoc's uncached template.
	var drainLeases []interface{ Close() }
	defer func() {
		for _, l := range drainLeases {
			l.Close()
		}
	}()
	for step := uint64(64 << 20); step >= 1; step >>= 1 {
		for {
			l, lErr := alloc.AdmitNativeBytes(step)
			if lErr != nil {
				break
			}
			drainLeases = append(drainLeases, l)
		}
	}

	out, chg, err := mat.PatchTemplateV1Document(targetDoc, []TemplateV1FieldPatch{PatchIncInt64("t1", 3)})
	if err != nil || !chg || len(out) == 0 {
		t.Fatalf("PatchTemplateV1Document(targetDoc) after reclaiming NativeJSONRead.templateCache: chg=%v len=%d err=%v", chg, len(out), err)
	}
	mat.nativeRead.mu.Lock()
	afterEntries := len(mat.nativeRead.templateCache)
	mat.nativeRead.mu.Unlock()
	if afterEntries >= parsedCacheEntries {
		t.Fatalf("expected NativeJSONRead.templateCache reclaimed: before=%d after=%d", parsedCacheEntries, afterEntries)
	}
	for _, l := range drainLeases {
		l.Close()
	}
	drainLeases = nil
	jOut, err := mat.StoredDocumentJSON(out)
	if err != nil {
		t.Fatalf("StoredDocumentJSON(out): %v", err)
	}
	var mOut map[string]any
	if err := json.Unmarshal(jOut, &mOut); err != nil || mOut["t1"] != float64(10) {
		t.Fatalf("unexpected targetDoc JSON: %s err=%v", jOut, err)
	}
}

func TestW5Patch_StoredDocumentJSONMaterializer_StagedTD1ISelfContainedUnderTightBudget(t *testing.T) {
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	var enc TemplateV1Encoder
	stagedFlat, err := enc.EncodeDocumentJSON([]byte(`{"a":10,"b":"staged","c":true,"d":2.5}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON flat: %v", err)
	}
	stagedNested, err := enc.EncodeDocumentJSON([]byte(`{"a":20,"b":"nested","meta":{"k":"v1","n":5}}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON nested: %v", err)
	}
	if _, err := col.Insert([]byte("flat"), stagedFlat); err != nil {
		t.Fatalf("Insert flat: %v", err)
	}
	if _, err := col.Insert([]byte("nested"), stagedNested); err != nil {
		t.Fatalf("Insert nested: %v", err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint staged: %v", err)
	}

	// Open a fresh materializer with empty caches, then saturate the native COW
	// budget to 0 free bytes so ANY fallback native lookup would fail with ErrCOWCapacity.
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

	mat.nativeRead.mu.Lock()
	alloc := mat.nativeRead.capture.NativeAllocator()
	mat.nativeRead.mu.Unlock()
	var drainLeases []interface{ Close() }
	defer func() {
		for _, l := range drainLeases {
			l.Close()
		}
	}()
	for step := uint64(64 << 20); step >= 1; step >>= 1 {
		for {
			l, lErr := alloc.AdmitNativeBytes(step)
			if lErr != nil {
				break
			}
			drainLeases = append(drainLeases, l)
		}
	}

	// Same-shape patch on self-contained staged flat TD1I must NOT touch native fallback.
	patchedFlat, chg, err := mat.PatchTemplateV1Document(stagedFlat, []TemplateV1FieldPatch{
		PatchIncInt64("a", 5),
		PatchSetString("b", "updated"),
	})
	if err != nil || !chg {
		t.Fatalf("same-shape staged flat patch under tight budget: chg=%v err=%v", chg, err)
	}
	jFlat, err := mat.StoredDocumentJSON(patchedFlat)
	if err != nil {
		t.Fatalf("StoredDocumentJSON(patchedFlat): %v", err)
	}
	var mFlat map[string]any
	if err := json.Unmarshal(jFlat, &mFlat); err != nil || mFlat["a"] != float64(15) || mFlat["b"] != "updated" {
		t.Fatalf("unexpected patchedFlat JSON: %s err=%v", jFlat, err)
	}

	// Same-shape patch on self-contained staged nested TD1I must NOT touch native fallback.
	patchedNested, chg, err := mat.PatchTemplateV1Document(stagedNested, []TemplateV1FieldPatch{
		PatchIncInt64("meta.n", 7),
	})
	if err != nil || !chg {
		t.Fatalf("same-shape staged nested patch under tight budget: chg=%v err=%v", chg, err)
	}
	jNested, err := mat.StoredDocumentJSON(patchedNested)
	if err != nil {
		t.Fatalf("StoredDocumentJSON(patchedNested): %v", err)
	}
	var mNested map[string]any
	if err := json.Unmarshal(jNested, &mNested); err != nil || mNested["meta"].(map[string]any)["n"] != float64(12) {
		t.Fatalf("unexpected patchedNested JSON: %s err=%v", jNested, err)
	}

	// StoredDocumentTemplateV1IngestEnvelope on self-contained staged TD1I must NOT touch native fallback.
	envFlat, err := mat.StoredDocumentTemplateV1IngestEnvelope(stagedFlat)
	if err != nil || len(envFlat) == 0 {
		t.Fatalf("StoredDocumentTemplateV1IngestEnvelope(stagedFlat) under tight budget: len=%d err=%v", len(envFlat), err)
	}
	envNested, err := mat.StoredDocumentTemplateV1IngestEnvelope(stagedNested)
	if err != nil || len(envNested) == 0 {
		t.Fatalf("StoredDocumentTemplateV1IngestEnvelope(stagedNested) under tight budget: len=%d err=%v", len(envNested), err)
	}
}

func TestW5Patch_StoredDocumentJSONMaterializer_NoCacheRetryNestedUnderTightBudget(t *testing.T) {
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	var enc TemplateV1Encoder
	insertDoc := func(id, rawJSON string) []byte {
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
		return stored
	}

	// Build a nested document referencing 3 distinct templates (root, childA, childB).
	var nestedBuf bytes.Buffer
	nestedBuf.WriteString(`{"v":1,"child_a":{"a_n":10`)
	for i := 0; i < 16; i++ {
		fmt.Fprintf(&nestedBuf, `,"nested_child_a_field_%02d":"va"`, i)
	}
	nestedBuf.WriteString(`},"child_b":{"b_n":20`)
	for i := 0; i < 16; i++ {
		fmt.Fprintf(&nestedBuf, `,"nested_child_b_field_%02d":"vb"`, i)
	}
	nestedBuf.WriteString(`},"tail":"ok"}`)
	nestedStored := insertDoc("nested-tight", nestedBuf.String())

	// Build warm templates so materializer retains ~20+ KiB before tight-budget retry.
	warmDocs := make([][]byte, 16)
	for w := 0; w < len(warmDocs); w++ {
		var buf bytes.Buffer
		buf.WriteString(`{"v":1`)
		for f := 0; f < 32; f++ {
			fmt.Fprintf(&buf, `,"warm_nc_%02d_field_%02d":"zzzzzzzzzzzzzzzz"`, w, f)
		}
		buf.WriteByte('}')
		warmDocs[w] = insertDoc(fmt.Sprintf("warm-nc-%02d", w), buf.String())
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint warm-nc: %v", err)
	}

	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()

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

	warmAndDrain := func(name string) {
		t.Helper()
		releaseDrain()
		for i, wd := range warmDocs {
			if _, chg, err := mat.PatchTemplateV1Document(wd, []TemplateV1FieldPatch{PatchIncInt64("v", int64(i+1))}); err != nil || !chg {
				t.Fatalf("%s warm(%d): chg=%v err=%v", name, i, chg, err)
			}
		}
		for step := uint64(64 << 20); step >= 1; step >>= 1 {
			for {
				l, lErr := alloc.AdmitNativeBytes(step)
				if lErr != nil {
					break
				}
				drainLeases = append(drainLeases, l)
			}
		}
	}

	// 1. Nested PatchTemplateV1Document retry must succeed WITHOUT repopulating optional caches.
	warmAndDrain("nested_patch")
	outPatch, chg, err := mat.PatchTemplateV1Document(nestedStored, []TemplateV1FieldPatch{PatchIncInt64("child_a.a_n", 5)})
	if err != nil || !chg || len(outPatch) == 0 {
		t.Fatalf("nested PatchTemplateV1Document retry: chg=%v len=%d err=%v", chg, len(outPatch), err)
	}
	mat.mu.Lock()
	afterPatchRetain := mat.retainLeaseBytes
	mat.mu.Unlock()
	mat.nativeRead.mu.Lock()
	afterPatchCacheLen := len(mat.nativeRead.templateCache)
	mat.nativeRead.mu.Unlock()
	if afterPatchRetain != 0 || afterPatchCacheLen != 0 {
		t.Fatalf("expected no-cache retry to leave optional caches empty: retainLeaseBytes=%d templateCacheLen=%d",
			afterPatchRetain, afterPatchCacheLen)
	}
	releaseDrain()
	jPatch, err := mat.StoredDocumentJSON(outPatch)
	if err != nil {
		t.Fatalf("StoredDocumentJSON(outPatch): %v", err)
	}
	var mPatch map[string]any
	if err := json.Unmarshal(jPatch, &mPatch); err != nil || mPatch["child_a"].(map[string]any)["a_n"] != float64(15) {
		t.Fatalf("unexpected nested patched JSON: %s err=%v", jPatch, err)
	}

	// 2. Nested StoredDocumentTemplateV1IngestEnvelope retry must succeed WITHOUT repopulating optional caches.
	warmAndDrain("nested_env")
	outEnv, err := mat.StoredDocumentTemplateV1IngestEnvelope(nestedStored)
	if err != nil || len(outEnv) == 0 {
		t.Fatalf("nested StoredDocumentTemplateV1IngestEnvelope retry: len=%d err=%v", len(outEnv), err)
	}
	mat.mu.Lock()
	afterEnvRetain := mat.retainLeaseBytes
	mat.mu.Unlock()
	mat.nativeRead.mu.Lock()
	afterEnvCacheLen := len(mat.nativeRead.templateCache)
	mat.nativeRead.mu.Unlock()
	if afterEnvRetain != 0 || afterEnvCacheLen != 0 {
		t.Fatalf("expected no-cache envelope retry to leave optional caches empty: retainLeaseBytes=%d templateCacheLen=%d",
			afterEnvRetain, afterEnvCacheLen)
	}

	// 3. Nested StoredDocumentJSON retry (needs larger warm set for materialization charge) must NOT repopulate templateCache.
	releaseDrain()
	warmDocsBig := make([][]byte, 32)
	for w := 0; w < len(warmDocsBig); w++ {
		var buf bytes.Buffer
		buf.WriteString(`{"v":1`)
		for f := 0; f < 40; f++ {
			fmt.Fprintf(&buf, `,"warm_big_%02d_long_field_%02d":"wwwwwwwwwwwwwwwwwwwwwwwwwwwwwwww"`, w, f)
		}
		buf.WriteByte('}')
		warmDocsBig[w] = insertDoc(fmt.Sprintf("warm-big-%02d", w), buf.String())
	}
	// Reopen mat so warmDocsBig templates are visible in capture.
	_ = mat.Close()
	mat, err = col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("reopen NewStoredDocumentJSONMaterializer: %v", err)
	}
	mat.nativeRead.mu.Lock()
	alloc = mat.nativeRead.capture.NativeAllocator()
	mat.nativeRead.mu.Unlock()
	smallNested := insertDoc("small-nested", `{"x":1,"sub":{"y":2}}`)
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint small-nested: %v", err)
	}
	_ = mat.Close()
	mat, err = col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("reopen2 NewStoredDocumentJSONMaterializer: %v", err)
	}
	mat.nativeRead.mu.Lock()
	alloc = mat.nativeRead.capture.NativeAllocator()
	mat.nativeRead.mu.Unlock()
	for i, wd := range warmDocsBig {
		if _, chg, err := mat.PatchTemplateV1Document(wd, []TemplateV1FieldPatch{PatchIncInt64("v", int64(i+1))}); err != nil || !chg {
			t.Fatalf("warmDocsBig(%d): chg=%v err=%v", i, chg, err)
		}
	}
	for step := uint64(64 << 20); step >= 1; step >>= 1 {
		for {
			l, lErr := alloc.AdmitNativeBytes(step)
			if lErr != nil {
				break
			}
			drainLeases = append(drainLeases, l)
		}
	}
	jSmall, err := mat.StoredDocumentJSON(smallNested)
	if err != nil {
		t.Fatalf("StoredDocumentJSON(smallNested) no-cache retry: %v", err)
	}
	mat.nativeRead.mu.Lock()
	afterJSONCacheLen := len(mat.nativeRead.templateCache)
	mat.nativeRead.mu.Unlock()
	if afterJSONCacheLen != 0 {
		t.Fatalf("expected no-cache StoredDocumentJSON retry not to repopulate templateCache, got len=%d", afterJSONCacheLen)
	}
	var mSmall map[string]any
	if err := json.Unmarshal(jSmall, &mSmall); err != nil || mSmall["sub"].(map[string]any)["y"] != float64(2) {
		t.Fatalf("unexpected smallNested JSON: %s err=%v", jSmall, err)
	}
}

type w5ErrCOWResolver struct{}

func (w5ErrCOWResolver) lookupTemplateV1(uint64) (*templateV1Template, error) {
	return nil, memtable.ErrCOWCapacity
}
func (w5ErrCOWResolver) lookupTemplateV1ByHash([32]byte) (*templateV1Template, error) {
	return nil, memtable.ErrCOWCapacity
}
func (w5ErrCOWResolver) nextTemplateV1ID() (uint64, error) {
	return 0, memtable.ErrCOWCapacity
}

func TestW5Patch_DistinctPropagatesErrCOWCapacity(t *testing.T) {
	owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	var enc TemplateV1Encoder
	env, err := enc.EncodeDocumentJSON([]byte(`{"cat":"books","grp":"g1","v":1}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON: %v", err)
	}
	if _, err := col.Insert([]byte("d1"), env); err != nil {
		t.Fatalf("Insert d1: %v", err)
	}
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	stored, err := col.Get([]byte("d1"))
	if err != nil {
		t.Fatalf("Get d1: %v", err)
	}

	// 1. Direct unit check: extractTemplateV1DistinctValues must propagate ErrCOWCapacity instead of falling back.
	if _, _, err := extractTemplateV1DistinctValues(stored, "cat", w5ErrCOWResolver{}); !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("extractTemplateV1DistinctValues err = %v, want ErrCOWCapacity", err)
	}

	// 2. Direct unit check: extractStoredDistinctValues must propagate ErrCOWCapacity from native materializer.
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()
	mat.nativeRead.mu.Lock()
	alloc := mat.nativeRead.capture.NativeAllocator()
	mat.nativeRead.mu.Unlock()

	// Wait for queued asynchronous semantic cleanup refunds from the preceding
	// Insert/Checkpoint/Get before draining the COW budget.
	if err := mat.nativeRead.database.JoinNativeSemanticCleanup(); err != nil {
		t.Fatalf("JoinNativeSemanticCleanup: %v", err)
	}
	var drainLeases []interface{ Close() }
	defer func() {
		for _, l := range drainLeases {
			l.Close()
		}
	}()
	for step := uint64(64 << 20); step >= 1; step >>= 1 {
		for {
			l, lErr := alloc.AdmitNativeBytes(step)
			if lErr != nil {
				break
			}
			drainLeases = append(drainLeases, l)
		}
	}
	var scratch []byte
	if _, err := extractStoredDistinctValues(DocumentFormatTemplateV1, stored, "cat", mat, &scratch); !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("extractStoredDistinctValues err = %v, want ErrCOWCapacity", err)
	}

	// 3. End-to-end Distinct full-scan path under exhausted COW budget must propagate ErrCOWCapacity (never return nil err with empty values).
	if _, err := col.Distinct(context.Background(), "cat", DocumentFilter{}, DistinctOptions{}); !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("Collection.Distinct under exhausted budget err = %v, want ErrCOWCapacity", err)
	}
}

func TestW5Patch_StoredDocumentJSONMaterializer_ConcurrentPatchAndEnvelope(t *testing.T) {
	for _, native := range []bool{false, true} {
		name := "legacy"
		if native {
			name = "native"
		}
		t.Run(name, func(t *testing.T) {
			owner, mgr, col := openBorrowedScanFixture(t, t.TempDir(), native, 64, DocumentFormatTemplateV1, true)
			defer func() {
				_ = mgr.Close()
				_ = owner.Close()
			}()

			var enc TemplateV1Encoder
			flatEnv, err := enc.EncodeDocumentJSON([]byte(`{"a":10,"b":"base","c":true,"d":1.5}`))
			if err != nil {
				t.Fatalf("EncodeDocumentJSON flat: %v", err)
			}
			nestedEnv, err := enc.EncodeDocumentJSON([]byte(`{"a":20,"b":"nested","meta":{"k":"v","n":3}}`))
			if err != nil {
				t.Fatalf("EncodeDocumentJSON nested: %v", err)
			}
			if _, err := col.Insert([]byte("flat"), flatEnv); err != nil {
				t.Fatalf("Insert flat: %v", err)
			}
			if _, err := col.Insert([]byte("nested"), nestedEnv); err != nil {
				t.Fatalf("Insert nested: %v", err)
			}
			flatStored, err := col.Get([]byte("flat"))
			if err != nil {
				t.Fatalf("Get flat: %v", err)
			}
			nestedStored, err := col.Get([]byte("nested"))
			if err != nil {
				t.Fatalf("Get nested: %v", err)
			}

			mat, err := col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
			}
			defer func() { _ = mat.Close() }()

			const (
				goroutines = 8
				iters      = 32
			)
			var wg sync.WaitGroup
			errCh := make(chan error, goroutines*iters)
			for g := 0; g < goroutines; g++ {
				wg.Add(1)
				go func(gid int) {
					defer wg.Done()
					var matBuf []byte
					for i := 0; i < iters; i++ {
						delta := int64(gid*100 + i + 1)
						outFlat, chg, err := mat.PatchTemplateV1Document(flatStored, []TemplateV1FieldPatch{
							PatchIncInt64("a", delta),
							PatchSetString("b", fmt.Sprintf("g%d-%d", gid, i)),
						})
						if err != nil || !chg {
							errCh <- fmt.Errorf("g%d i%d flat patch: chg=%v err=%v", gid, i, chg, err)
							return
						}
						jFlat, err := mat.StoredDocumentJSON(outFlat)
						if err != nil {
							errCh <- fmt.Errorf("g%d i%d flat json: %w", gid, i, err)
							return
						}
						var mFlat map[string]any
						if err := json.Unmarshal(jFlat, &mFlat); err != nil || mFlat["a"] != float64(10+delta) {
							errCh <- fmt.Errorf("g%d i%d flat decode mismatch: %s err=%v", gid, i, jFlat, err)
							return
						}

						// Concurrent StoredDocumentJSON & MaterializeJSONInto on stored TD1D docs.
						if rawFlat, err := mat.StoredDocumentJSON(flatStored); err != nil || len(rawFlat) == 0 {
							errCh <- fmt.Errorf("g%d i%d stored flat json: len=%d err=%v", gid, i, len(rawFlat), err)
							return
						}
						matBuf, err = mat.MaterializeJSONInto(matBuf, nestedStored)
						if err != nil || len(matBuf) == 0 {
							errCh <- fmt.Errorf("g%d i%d materialize nested json: len=%d err=%v", gid, i, len(matBuf), err)
							return
						}

						outNested, chg, err := mat.PatchTemplateV1Document(nestedStored, []TemplateV1FieldPatch{
							PatchIncInt64("meta.n", delta),
						})
						if err != nil || !chg {
							errCh <- fmt.Errorf("g%d i%d nested patch: chg=%v err=%v", gid, i, chg, err)
							return
						}
						jNested, err := mat.StoredDocumentJSON(outNested)
						if err != nil {
							errCh <- fmt.Errorf("g%d i%d nested json: %w", gid, i, err)
							return
						}
						var mNested map[string]any
						if err := json.Unmarshal(jNested, &mNested); err != nil || mNested["meta"].(map[string]any)["n"] != float64(3+delta) {
							errCh <- fmt.Errorf("g%d i%d nested decode mismatch: %s err=%v", gid, i, jNested, err)
							return
						}

						envFlat, err := mat.StoredDocumentTemplateV1IngestEnvelope(flatStored)
						if err != nil || len(envFlat) == 0 {
							errCh <- fmt.Errorf("g%d i%d env flat: len=%d err=%v", gid, i, len(envFlat), err)
							return
						}
						envNested, err := mat.StoredDocumentTemplateV1IngestEnvelope(nestedStored)
						if err != nil || len(envNested) == 0 {
							errCh <- fmt.Errorf("g%d i%d env nested: len=%d err=%v", gid, i, len(envNested), err)
							return
						}
					}
				}(g)
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Error(err)
			}
		})
	}
}

func TestW5Patch_StageReadCommittedRebase_MutatingCallbackIsolation(t *testing.T) {
	ctx := context.Background()
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
	elrMustSeedBalance(t, mgr, "accounts", "1", 100)

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatal(err)
	}

	// Public callback that aggressively mutates liveDoc IN PLACE AND mutates returned slice later!
	var retainedNewDoc []byte
	mutatingRebase := func(delta int64) TxnReadCommittedRebaseFunc {
		return func(liveDoc []byte) ([]byte, bool, error) {
			var acct rebaseAccountDoc
			if err := json.Unmarshal(liveDoc, &acct); err != nil {
				return nil, false, err
			}
			// Corrupt liveDoc in place!
			for i := range liveDoc {
				liveDoc[i] = 'X'
			}
			acct.Balance += delta
			encoded, err := json.Marshal(acct)
			if err != nil {
				return nil, false, err
			}
			retainedNewDoc = encoded
			return encoded, true, nil
		}
	}

	// First write (!hasPrev): liveDoc mutated in place must NOT corrupt snapDocCache / priorDocument / rebaseInput.
	matched, changed, err := tx.StageReadCommittedRebase("accounts", []byte("1"), mutatingRebase(10))
	if err != nil || !matched || !changed {
		_ = tx.Abort()
		t.Fatalf("first mutating rebase: matched=%v changed=%v err=%v", matched, changed, err)
	}
	// Mutate returned newDoc after StageReadCommittedRebase returns!
	for i := range retainedNewDoc {
		retainedNewDoc[i] = 'Z'
	}

	tx.mu.Lock()
	st := tx.collectionState("accounts")
	sb, _ := st.staged.getBaselineString("1")
	snapDoc := string(sb.doc)
	w1, _ := st.staged.getWriteString("1")
	tx.mu.Unlock()
	if snapDoc != `{"balance":100}` {
		_ = tx.Abort()
		t.Fatalf("snapDocCache corrupted by mutating callback: %q", snapDoc)
	}
	if string(w1.priorDocument) != `{"balance":100}` || string(w1.rebaseInput) != `{"balance":100}` {
		_ = tx.Abort()
		t.Fatalf("priorDocument/rebaseInput corrupted: prior=%q input=%q", w1.priorDocument, w1.rebaseInput)
	}
	if string(w1.document) != `{"balance":110}` {
		_ = tx.Abort()
		t.Fatalf("w1.document corrupted by post-call mutation: %q", w1.document)
	}

	// Second write (hasPrev): mutating callback must STILL not corrupt prior state or w2.document.
	matched, changed, err = tx.StageReadCommittedRebase("accounts", []byte("1"), mutatingRebase(25))
	if err != nil || !matched || !changed {
		_ = tx.Abort()
		t.Fatalf("second mutating rebase: matched=%v changed=%v err=%v", matched, changed, err)
	}
	for i := range retainedNewDoc {
		retainedNewDoc[i] = 'Q'
	}
	tx.mu.Lock()
	w2, _ := tx.collectionState("accounts").staged.getWriteString("1")
	tx.mu.Unlock()
	if string(w2.priorDocument) != `{"balance":100}` || string(w2.rebaseInput) != `{"balance":100}` {
		_ = tx.Abort()
		t.Fatalf("chained priorDocument/rebaseInput corrupted: prior=%q input=%q", w2.priorDocument, w2.rebaseInput)
	}
	if string(w2.document) != `{"balance":135}` {
		_ = tx.Abort()
		t.Fatalf("w2.document corrupted: %q", w2.document)
	}

	// Intervening concurrent commit (+50) -> commit-time rebase must yield 100+50+10+25 = 185.
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		_ = tx.Abort()
		t.Fatal(err)
	}
	if _, err := tx2.Replace("accounts", []byte("1"), []byte(`{"balance":150}`)); err != nil {
		_ = tx.Abort()
		_ = tx2.Abort()
		t.Fatal(err)
	}
	if err := tx2.Commit(ctx); err != nil {
		_ = tx.Abort()
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit tx: %v", err)
	}
	if got := mustGetRebaseBalance(t, col, "1"); got != 185 {
		t.Fatalf("final balance = %d, want 185", got)
	}
}

func TestW5Patch_StageReadCommittedRebaseReadOnly_ContractsAndSavepoints(t *testing.T) {
	ctx := context.Background()
	errCheck := errors.New("check constraint violated")
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
	elrMustSeedBalance(t, mgr, "accounts", "1", 100)

	// Guard checks mirror StageReadCommittedRebase.
	var nilTx *Transaction
	if _, _, err := nilTx.StageReadCommittedRebaseReadOnly("accounts", []byte("1"), rebaseAddDelta(1, 0, errCheck)); !errors.Is(err, ErrTxnClosed) {
		t.Fatalf("nil tx err = %v, want ErrTxnClosed", err)
	}
	roTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := roTx.StageReadCommittedRebaseReadOnly("accounts", []byte("1"), rebaseAddDelta(1, 0, errCheck)); !errors.Is(err, ErrTxnReadOnly) {
		_ = roTx.Abort()
		t.Fatalf("ro tx err = %v, want ErrTxnReadOnly", err)
	}
	_ = roTx.Abort()

	rrTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := rrTx.StageReadCommittedRebaseReadOnly("accounts", []byte("1"), rebaseAddDelta(1, 0, errCheck)); !errors.Is(err, ErrTxnRebaseUnsupported) {
		_ = rrTx.Abort()
		t.Fatalf("rr tx err = %v, want ErrTxnRebaseUnsupported", err)
	}
	_ = rrTx.Abort()

	// Chained ReadOnly rebases + savepoint rollback + re-read + aliasing guard + commit-time rebase.
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	if matched, changed, err := tx.StageReadCommittedRebaseReadOnly("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil || !matched || !changed {
		_ = tx.Abort()
		t.Fatalf("first ReadOnly rebase: matched=%v changed=%v err=%v", matched, changed, err)
	}
	if err := tx.Savepoint("sp1"); err != nil {
		_ = tx.Abort()
		t.Fatal(err)
	}
	// Chained rebase inside savepoint (+50) -> RYOW = 160.
	if matched, changed, err := tx.StageReadCommittedRebaseReadOnly("accounts", []byte("1"), rebaseAddDelta(50, 0, errCheck)); err != nil || !matched || !changed {
		_ = tx.Abort()
		t.Fatalf("second ReadOnly rebase: matched=%v changed=%v err=%v", matched, changed, err)
	}
	raw, err := tx.Get("accounts", []byte("1"))
	if err != nil || decodeRebaseBalance(t, raw) != 160 {
		_ = tx.Abort()
		t.Fatalf("RYOW before rollback = %q err=%v, want 160", raw, err)
	}
	// Rollback to savepoint -> RYOW must revert to 110.
	if err := tx.RollbackToSavepoint("sp1"); err != nil {
		_ = tx.Abort()
		t.Fatal(err)
	}
	raw, err = tx.Get("accounts", []byte("1"))
	if err != nil || decodeRebaseBalance(t, raw) != 110 {
		_ = tx.Abort()
		t.Fatalf("RYOW after rollback = %q err=%v, want 110", raw, err)
	}

	// Verify defensive aliasing guard if a callback returns a subslice of liveDoc.
	var observedLiveDoc []byte
	if matched, changed, err := tx.StageReadCommittedRebaseReadOnly("accounts", []byte("1"), func(liveDoc []byte) ([]byte, bool, error) {
		observedLiveDoc = liveDoc
		return liveDoc[:len(liveDoc)], true, nil
	}); err != nil || !matched || !changed {
		_ = tx.Abort()
		t.Fatalf("aliasing guard rebase: matched=%v changed=%v err=%v", matched, changed, err)
	}
	tx.mu.Lock()
	wAlias, _ := tx.collectionState("accounts").staged.getWriteString("1")
	tx.mu.Unlock()
	if byteSlicesAlias(wAlias.document, observedLiveDoc) || byteSlicesAlias(wAlias.document, wAlias.priorDocument) || byteSlicesAlias(wAlias.document, wAlias.rebaseInput) {
		_ = tx.Abort()
		t.Fatalf("expected defensive clone when callback returns slice aliasing liveDoc")
	}

	// Rollback back to sp1 (which has +10), then chain +15 => net +25.
	if err := tx.RollbackToSavepoint("sp1"); err != nil {
		_ = tx.Abort()
		t.Fatal(err)
	}
	if matched, changed, err := tx.StageReadCommittedRebaseReadOnly("accounts", []byte("1"), rebaseAddDelta(15, 0, errCheck)); err != nil || !matched || !changed {
		_ = tx.Abort()
		t.Fatalf("post-rollback chained rebase: matched=%v changed=%v err=%v", matched, changed, err)
	}

	// Intervening commit sets balance to 200 -> commit-time rebase produces 200+10+15 = 225.
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		_ = tx.Abort()
		t.Fatal(err)
	}
	if _, err := tx2.Replace("accounts", []byte("1"), []byte(`{"balance":200}`)); err != nil {
		_ = tx.Abort()
		_ = tx2.Abort()
		t.Fatal(err)
	}
	if err := tx2.Commit(ctx); err != nil {
		_ = tx.Abort()
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit tx: %v", err)
	}
	if got := mustGetRebaseBalance(t, col, "1"); got != 225 {
		t.Fatalf("final balance = %d, want 225", got)
	}
}

func TestW5Patch_StageReadCommittedRebaseReadOnly_LockedReadCacheHitMiss(t *testing.T) {
	ctx := context.Background()
	errCheck := errors.New("check")
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
	elrMustSeedBalance(t, mgr, "accounts", "k_hit", 100)
	elrMustSeedBalance(t, mgr, "accounts", "k_miss", 200)

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatal(err)
	}

	// Populate lockedReadCache for k_hit only.
	acquired, _, _, _, err := tx.LockKeyForReadCommittedRefresh(ctx, "accounts", []byte("k_hit"), RowLockModeUpdate, false, false)
	if err != nil || !acquired {
		_ = tx.Abort()
		t.Fatalf("LockKeyForReadCommittedRefresh: acquired=%v err=%v", acquired, err)
	}
	rawHit, err := col.Get([]byte("k_hit"))
	if err != nil {
		_ = tx.Abort()
		t.Fatal(err)
	}
	tx.RecordLockedReadDoc("accounts", []byte("k_hit"), rawHit)

	// StageReadCommittedRebaseReadOnly on lockedReadCache HIT.
	if matched, changed, err := tx.StageReadCommittedRebaseReadOnly("accounts", []byte("k_hit"), rebaseAddDelta(7, 0, errCheck)); err != nil || !matched || !changed {
		_ = tx.Abort()
		t.Fatalf("lockedReadCache hit rebase: matched=%v changed=%v err=%v", matched, changed, err)
	}
	// lockedReadCache entry for k_hit must be evicted once staged, and priorDocument must not alias lockedReadArena.
	tx.mu.Lock()
	st := tx.collectionState("accounts")
	_, stillCached := st.lockedReadCache["k_hit"]
	wHit, _ := st.staged.getWriteString("k_hit")
	arena := st.lockedReadArena
	tx.mu.Unlock()
	if stillCached {
		_ = tx.Abort()
		t.Fatalf("expected k_hit evicted from lockedReadCache after StageReadCommittedRebaseReadOnly")
	}
	if byteSlicesAlias(wHit.priorDocument, arena) || byteSlicesAlias(wHit.document, arena) {
		_ = tx.Abort()
		t.Fatalf("staged write aliased lockedReadArena")
	}

	// StageReadCommittedRebaseReadOnly on lockedReadCache MISS.
	if matched, changed, err := tx.StageReadCommittedRebaseReadOnly("accounts", []byte("k_miss"), rebaseAddDelta(13, 0, errCheck)); err != nil || !matched || !changed {
		_ = tx.Abort()
		t.Fatalf("lockedReadCache miss rebase: matched=%v changed=%v err=%v", matched, changed, err)
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if got := mustGetRebaseBalance(t, col, "k_hit"); got != 107 {
		t.Fatalf("k_hit balance = %d, want 107", got)
	}
	if got := mustGetRebaseBalance(t, col, "k_miss"); got != 213 {
		t.Fatalf("k_miss balance = %d, want 213", got)
	}
}

func TestW5Patch_StageReadCommittedRebaseReadOnly_ConcurrentHotKey(t *testing.T) {
	const (
		goroutines = 16
		itersPerG  = 4
		delta      = int64(5)
		initialVal = int64(1000)
	)
	ctx := context.Background()
	owner, mgr, col, ids, _ := w5PatchSetupRowSchemaBench(t, 1)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()
	// Seed row 0 counter to initialVal via UpdateTemplateV1Patch.
	if _, _, _, err := col.UpdateTemplateV1Patch(ids[0], []TemplateV1FieldPatch{PatchSetInt64("counter", initialVal)}); err != nil {
		t.Fatalf("seed counter: %v", err)
	}

	var startBarrier sync.WaitGroup
	startBarrier.Add(goroutines)
	release := make(chan struct{})
	var conflictCount atomic.Int64
	errCh := make(chan error, goroutines*itersPerG)

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(gid int) {
			defer wg.Done()
			startBarrier.Done()
			<-release
			patches := []TemplateV1FieldPatch{PatchIncInt64("counter", delta)}
			for iter := 0; iter < itersPerG; iter++ {
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					errCh <- fmt.Errorf("g%d iter%d begin: %w", gid, iter, err)
					return
				}
				rebaseFn := func(liveDoc []byte) ([]byte, bool, error) {
					mat, mErr := col.NewStoredDocumentJSONMaterializer()
					if mErr != nil {
						return nil, false, mErr
					}
					defer func() { _ = mat.Close() }()
					return mat.PatchTemplateV1Document(liveDoc, patches)
				}
				matched, changed, err := tx.StageReadCommittedRebaseReadOnly("w5_patch_rows", ids[0], rebaseFn)
				if err != nil || !matched || !changed {
					_ = tx.Abort()
					errCh <- fmt.Errorf("g%d iter%d stage: matched=%v changed=%v err=%v", gid, iter, matched, changed, err)
					return
				}
				if err := tx.Commit(ctx); err != nil {
					if errors.Is(err, ErrTxnConflict) {
						conflictCount.Add(1)
					}
					errCh <- fmt.Errorf("g%d iter%d commit: %w", gid, iter, err)
					return
				}
			}
		}(g)
	}
	startBarrier.Wait()
	close(release)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Errorf("worker error: %v", err)
	}
	if got := conflictCount.Load(); got != 0 {
		t.Fatalf("expected 0 ErrTxnConflict, got %d", got)
	}

	finalRaw, err := col.Get(ids[0])
	if err != nil {
		t.Fatalf("Get final: %v", err)
	}
	finalJSON, err := col.StoredDocumentJSON(finalRaw)
	if err != nil {
		t.Fatalf("StoredDocumentJSON final: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(finalJSON, &doc); err != nil {
		t.Fatalf("Unmarshal final: %v", err)
	}
	want := float64(initialVal + int64(goroutines*itersPerG)*delta)
	if doc["counter"] != want {
		t.Fatalf("final counter = %v, want %v (json=%s)", doc["counter"], want, finalJSON)
	}
}

func BenchmarkPatchTemplateV1Document_RowSchema_1024(b *testing.B) {
	const numRows = 1024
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
	// Warm up one call so one-time setup is outside the loop.
	if _, chg, err := mat.PatchTemplateV1Document(storedDocs[0], patches); err != nil || !chg {
		b.Fatalf("warmup PatchTemplateV1Document: chg=%v err=%v", chg, err)
	}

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
}

func BenchmarkStageReadCommittedRebaseReadOnly_RowSchema_1024(b *testing.B) {
	const numRows = 1024
	owner, mgr, col, ids, _ := w5PatchSetupRowSchemaBench(b, numRows)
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
	}
	patchRebaseFn := func(liveDoc []byte) ([]byte, bool, error) {
		return mat.PatchTemplateV1Document(liveDoc, patches)
	}
	pureRebaseFn := func(liveDoc []byte) ([]byte, bool, error) {
		out := make([]byte, len(liveDoc))
		copy(out, liveDoc)
		return out, true, nil
	}

	runFirstWrite := func(b *testing.B, readOnly bool, cb TxnReadCommittedRebaseFunc) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				b.Fatalf("BeginTransaction: %v", err)
			}
			b.StartTimer()
			for r := 0; r < numRows; r++ {
				var (
					matched, changed bool
					err              error
				)
				if readOnly {
					matched, changed, err = tx.StageReadCommittedRebaseReadOnly("w5_patch_rows", ids[r], cb)
				} else {
					matched, changed, err = tx.StageReadCommittedRebase("w5_patch_rows", ids[r], cb)
				}
				if err != nil || !matched || !changed {
					b.Fatalf("stage(%d): matched=%v changed=%v err=%v", r, matched, changed, err)
				}
			}
			b.StopTimer()
			_ = tx.Abort()
		}
	}

	runChained := func(b *testing.B, readOnly bool, cb TxnReadCommittedRebaseFunc) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				b.Fatalf("BeginTransaction: %v", err)
			}
			for r := 0; r < numRows; r++ {
				if _, _, err := tx.StageReadCommittedRebaseReadOnly("w5_patch_rows", ids[r], cb); err != nil {
					b.Fatalf("seed(%d): %v", r, err)
				}
			}
			b.StartTimer()
			for r := 0; r < numRows; r++ {
				var (
					matched, changed bool
					err              error
				)
				if readOnly {
					matched, changed, err = tx.StageReadCommittedRebaseReadOnly("w5_patch_rows", ids[r], cb)
				} else {
					matched, changed, err = tx.StageReadCommittedRebase("w5_patch_rows", ids[r], cb)
				}
				if err != nil || !matched || !changed {
					b.Fatalf("chained(%d): matched=%v changed=%v err=%v", r, matched, changed, err)
				}
			}
			b.StopTimer()
			_ = tx.Abort()
		}
	}

	b.Run("Public_FirstWrite", func(b *testing.B) { runFirstWrite(b, false, patchRebaseFn) })
	b.Run("ReadOnly_FirstWrite", func(b *testing.B) { runFirstWrite(b, true, patchRebaseFn) })
	b.Run("Public_Chained", func(b *testing.B) { runChained(b, false, patchRebaseFn) })
	b.Run("ReadOnly_Chained", func(b *testing.B) { runChained(b, true, patchRebaseFn) })
	b.Run("Public_Pure_FirstWrite", func(b *testing.B) { runFirstWrite(b, false, pureRebaseFn) })
	b.Run("ReadOnly_Pure_FirstWrite", func(b *testing.B) { runFirstWrite(b, true, pureRebaseFn) })
	b.Run("Public_Pure_Chained", func(b *testing.B) { runChained(b, false, pureRebaseFn) })
	b.Run("ReadOnly_Pure_Chained", func(b *testing.B) { runChained(b, true, pureRebaseFn) })
}
