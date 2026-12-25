package collections

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/tree"
)

func TestW5OpenProj_OpenNativeCollectionMissingWarmCut(t *testing.T) {
	_, mgr, budget, _ := openNativeJSONPoolTestManager(t, "present")

	// Warm cut is active because "present" was created and captured.
	// Verify missing collection returns sentinel matching both ErrCollectionNotFound and tree.ErrKeyNotFound.
	col, err := mgr.OpenCollection("missing_coll")
	if col != nil {
		t.Fatalf("expected nil collection for missing_coll, got %v", col)
	}
	if !errors.Is(err, ErrCollectionNotFound) {
		t.Fatalf("OpenCollection(missing) err=%v, want errors.Is(ErrCollectionNotFound)", err)
	}
	if !errors.Is(err, tree.ErrKeyNotFound) {
		t.Fatalf("OpenCollection(missing) err=%v, want errors.Is(tree.ErrKeyNotFound)", err)
	}
	// Verify Unwrap() returns a fresh slice (mutating it must not corrupt sentinel).
	unwrapped := err.(interface{ Unwrap() []error }).Unwrap()
	if len(unwrapped) != 2 || unwrapped[0] != ErrCollectionNotFound || unwrapped[1] != tree.ErrKeyNotFound {
		t.Fatalf("unexpected Unwrap(): %+v", unwrapped)
	}
	unwrapped[0] = nil
	unwrapped[1] = nil
	unwrapped2 := err.(interface{ Unwrap() []error }).Unwrap()
	if len(unwrapped2) != 2 || unwrapped2[0] != ErrCollectionNotFound || unwrapped2[1] != tree.ErrKeyNotFound {
		t.Fatalf("Unwrap() returned aliased slice that was mutated: %+v", unwrapped2)
	}

	if err := mgr.nativeJSON.db.JoinNativeSemanticCleanup(); err != nil {
		t.Fatal(err)
	}
	beforeBudget := budget.Stats()
	allocsDirect := testing.AllocsPerRun(200, func() {
		c, openErr := mgr.openNativeCollection("missing_coll")
		if c != nil || !errors.Is(openErr, ErrCollectionNotFound) || !errors.Is(openErr, tree.ErrKeyNotFound) {
			t.Fatalf("unexpected result: c=%v err=%v", c, openErr)
		}
	})
	if allocsDirect != 0 {
		t.Fatalf("openNativeCollection(missing) allocated %.1f allocs/op on warm cut, want 0", allocsDirect)
	}
	allocsPublic := testing.AllocsPerRun(200, func() {
		c, openErr := mgr.OpenCollection("missing_coll")
		if c != nil || !errors.Is(openErr, ErrCollectionNotFound) || !errors.Is(openErr, tree.ErrKeyNotFound) {
			t.Fatalf("unexpected public result: c=%v err=%v", c, openErr)
		}
	})
	if allocsPublic != 0 {
		t.Fatalf("OpenCollection(missing) allocated %.1f allocs/op on warm cut, want 0", allocsPublic)
	}
	afterBudget := budget.Stats()
	if afterBudget.ReservedBytes != beforeBudget.ReservedBytes || afterBudget.ExternalLeases != beforeBudget.ExternalLeases {
		t.Fatalf("warm negative open leaked COW budget: before=%+v after=%+v", beforeBudget, afterBudget)
	}

	// Create "missing_coll" and verify it is immediately visible.
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "missing_coll",
		Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("CreateCollection(missing_coll): %v", err)
	}
	opened, err := mgr.OpenCollection("missing_coll")
	if err != nil || opened == nil {
		t.Fatalf("OpenCollection(missing_coll) after create: col=%v err=%v", opened, err)
	}
	if _, ok := mgr.nativeJSON.openCache.Load("missing_coll"); !ok {
		t.Fatalf("expected missing_coll in openCache after open")
	}

	// Drop "missing_coll" and verify immediate not-found + openCache cleanup.
	dropped, err := mgr.DropCollection("missing_coll")
	if err != nil || !dropped {
		t.Fatalf("DropCollection(missing_coll): dropped=%v err=%v", dropped, err)
	}
	// Seed a stale cache entry to ensure the borrowed-cut negative path deletes it.
	mgr.nativeJSON.openCache.Store("missing_coll", &nativeOpenCacheEntry{incarnation: 999})
	colAfterDrop, err := mgr.OpenCollection("missing_coll")
	if colAfterDrop != nil || !errors.Is(err, ErrCollectionNotFound) || !errors.Is(err, tree.ErrKeyNotFound) {
		t.Fatalf("OpenCollection(missing_coll) after drop: col=%v err=%v", colAfterDrop, err)
	}
	if _, ok := mgr.nativeJSON.openCache.Load("missing_coll"); ok {
		t.Fatalf("expected stale openCache entry to be deleted on negative borrowed cut")
	}

	// Verify engine.inventory != nil falls through to CaptureNativeSemanticState (does NOT trust borrowed cut negative).
	cut, err := mgr.nativeJSON.db.BorrowNativeSemanticCut()
	if err != nil {
		t.Fatalf("BorrowNativeSemanticCut: %v", err)
	}
	engine, ok := cut.State().(*nativeEngineVersion)
	if !ok || engine == nil {
		_ = cut.Release()
		t.Fatalf("expected *nativeEngineVersion on warm cut, got %T", cut.State())
	}
	if engine.inventory != nil {
		_ = cut.Release()
		t.Fatalf("expected nil inventory on plain native fixture")
	}
	engine.inventory = &nativeResourceInventory{}
	if err := cut.Release(); err != nil {
		engine.inventory = nil
		t.Fatalf("cut.Release: %v", err)
	}
	defer func() {
		engine.inventory = nil
	}()
	allocsWithInventory := testing.AllocsPerRun(5, func() {
		c, openErr := mgr.openNativeCollection("missing_coll")
		if c != nil || !errors.Is(openErr, ErrCollectionNotFound) || !errors.Is(openErr, tree.ErrKeyNotFound) {
			t.Fatalf("with inventory: c=%v err=%v", c, openErr)
		}
	})
	if allocsWithInventory == 0 {
		t.Fatalf("expected engine.inventory != nil to fall through to CaptureNativeSemanticState (allocs > 0), got 0")
	}
}

func TestW5OpenProj_RowFieldProjectorTransactionalFastPathAndSnapshotIsolation(t *testing.T) {
	owner, mgr, _ := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	schema := &RowSchema{
		OrderedPrimaryKeyIDs: true,
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: RowColInt64},
			{Name: "payload", Type: RowColBytes},
			{Name: "note", Type: RowColString, Nullable: true},
			{Name: "extra", Type: RowColString, Nullable: true},
		},
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "row_tx_fast",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema:      schema,
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("row_tx_fast")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	id1, err := EncodeRowPrimaryKeyID(schema.Columns[0], RowInt64(1))
	if err != nil {
		t.Fatalf("EncodeRowPrimaryKeyID(1): %v", err)
	}
	if _, err := col.InsertRowBatch(
		[][]byte{id1},
		[][]RowValue{{RowInt64(1), RowInt64(10), RowBytes([]byte("p1")), RowString("n1"), RowString("e1")}},
	); err != nil {
		t.Fatalf("InsertRowBatch(1): %v", err)
	}
	stored1, err := col.Get(id1)
	if err != nil {
		t.Fatalf("Get(1): %v", err)
	}

	// Insert a non-canonical template-v1 document (omitting nullable "extra") BEFORE capturing readBefore.
	id2, err := EncodeRowPrimaryKeyID(schema.Columns[0], RowInt64(2))
	if err != nil {
		t.Fatalf("EncodeRowPrimaryKeyID(2): %v", err)
	}
	var enc TemplateV1Encoder
	doc2Input, err := enc.EncodeDocument([]string{"id", "bucket", "payload", "note"}, []any{int64(2), int64(20), []byte("p2"), "n2"})
	if err != nil {
		t.Fatalf("EncodeDocument(2): %v", err)
	}
	if _, err := col.Insert(id2, doc2Input); err != nil {
		t.Fatalf("Insert(2): %v", err)
	}
	stored2, err := col.Get(id2)
	if err != nil {
		t.Fatalf("Get(2): %v", err)
	}

	// Pin transactional NativeJSONRead snapshot BEFORE inserting a third template shape.
	readBefore, err := mgr.nativeJSON.Capture("row_tx_fast")
	if err != nil {
		t.Fatalf("Capture(readBefore): %v", err)
	}
	defer func() {
		if err := readBefore.Close(); err != nil {
			t.Errorf("readBefore.Close: %v", err)
		}
	}()

	// Concurrently write a new row with a third distinct template shape (omitting nullable "note")
	// AFTER readBefore was pinned. This template ID does NOT exist in readBefore!
	id3, err := EncodeRowPrimaryKeyID(schema.Columns[0], RowInt64(3))
	if err != nil {
		t.Fatalf("EncodeRowPrimaryKeyID(3): %v", err)
	}
	doc3Input, err := enc.EncodeDocument([]string{"id", "bucket", "payload", "extra"}, []any{int64(3), int64(30), []byte("p3"), "e3"})
	if err != nil {
		t.Fatalf("EncodeDocument(3): %v", err)
	}
	if _, err := col.Insert(id3, doc3Input); err != nil {
		t.Fatalf("Insert(3): %v", err)
	}
	stored3, err := col.Get(id3)
	if err != nil {
		t.Fatalf("Get(3): %v", err)
	}

	// Warm a fresh Collection handle via OpenCollection to also verify nativeOpenCacheEntry.rowTemplateCache propagation.
	colFresh, err := mgr.OpenCollection("row_tx_fast")
	if err != nil {
		t.Fatalf("OpenCollection fresh: %v", err)
	}
	if colFresh.rowTemplateID.Load() == 0 {
		t.Fatalf("expected fresh OpenCollection handle to inherit warm rowTemplateID")
	}

	paths := []string{"id", "bucket", "note", "extra"}
	proj, err := colFresh.newRowFieldProjectorWithNativeRead(paths, RowFieldProjectorOptions{}, readBefore)
	if err != nil {
		t.Fatalf("newRowFieldProjectorWithNativeRead: %v", err)
	}
	if proj.shared != nil {
		t.Fatalf("expected fast path with proj.shared == nil when externalNativeRead != nil")
	}
	if proj.rowSchemaFastID == 0 || proj.rowSchemaFastPlan == nil {
		t.Fatalf("expected non-zero rowSchemaFastID and rowSchemaFastPlan")
	}
	if proj.externalNativeRead != readBefore {
		t.Fatalf("expected proj.externalNativeRead == readBefore")
	}

	// 1. Canonical row extracts via fast path without initializing proj.shared.
	out := make([]ProjectedScalar, len(paths))
	ok, err := proj.Extract(stored1, out)
	if err != nil || !ok {
		t.Fatalf("Extract(stored1): ok=%v err=%v", ok, err)
	}
	if proj.shared != nil {
		t.Fatalf("expected proj.shared to remain nil after fast-path Extract")
	}
	if out[0].Int64 != 1 || out[1].Int64 != 10 || string(out[2].Bytes) != "n1" || string(out[3].Bytes) != "e1" {
		t.Fatalf("unexpected stored1 projection: %+v", out)
	}

	// 2. Clone before fallback preserves externalNativeRead + fast plan without touching shared state.
	cloneSnapIso, err := proj.Clone()
	if err != nil {
		t.Fatalf("Clone: %v", err)
	}
	if cloneSnapIso.shared != nil || cloneSnapIso.externalNativeRead != readBefore || cloneSnapIso.rowSchemaFastID != proj.rowSchemaFastID {
		t.Fatalf("Clone lost fast-path or externalNativeRead state")
	}
	// Verify snapshot isolation on fallback: stored3 uses a template committed AFTER readBefore.
	// If ensureTemplateState fell back to a live capture (nil), this would erroneously succeed!
	if _, err := cloneSnapIso.Extract(stored3, out); err == nil {
		t.Fatalf("expected snapshot-isolated fallback on stored3 (post-snapshot template) to fail, got nil err")
	}
	if cloneSnapIso.shared == nil || cloneSnapIso.shared.nativeRead != readBefore {
		t.Fatalf("expected cloneSnapIso.ensureTemplateState to bind shared.nativeRead to readBefore")
	}
	if err := cloneSnapIso.Close(); err != nil {
		t.Fatalf("cloneSnapIso.Close: %v", err)
	}

	// 3. Positive non-fast-template fallback: stored2's template existed in readBefore.
	ok, err = proj.Extract(stored2, out)
	if err != nil || !ok {
		t.Fatalf("Extract(stored2): ok=%v err=%v", ok, err)
	}
	if proj.shared == nil || proj.shared.nativeRead != readBefore {
		t.Fatalf("expected proj.ensureTemplateState to bind shared.nativeRead to readBefore")
	}
	if out[0].Int64 != 2 || out[1].Int64 != 20 || string(out[2].Bytes) != "n2" || out[3].Kind != ProjectedScalarMissing {
		t.Fatalf("unexpected stored2 projection: %+v", out)
	}

	// Clone after fallback retains shared state and still never closes readBefore.
	cloneAfterFallback, err := proj.Clone()
	if err != nil {
		t.Fatalf("Clone after fallback: %v", err)
	}
	if err := cloneAfterFallback.Close(); err != nil {
		t.Fatalf("cloneAfterFallback.Close: %v", err)
	}
	if err := proj.Close(); err != nil {
		t.Fatalf("proj.Close: %v", err)
	}
	// Close() must NOT close caller's externalNativeRead!
	gotAfterClose, err := readBefore.Get(id1)
	if err != nil || !bytes.Equal(gotAfterClose, stored1) {
		t.Fatalf("externalNativeRead was closed or corrupted by projector.Close(): err=%v len=%d", err, len(gotAfterClose))
	}

	// 4. RLS enabled propagates fullJSONObjectScan on transactional fast path too.
	colFresh.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "note"})
	projRLS, err := colFresh.newRowFieldProjectorWithNativeRead(paths, RowFieldProjectorOptions{}, readBefore)
	if err != nil {
		t.Fatalf("newRowFieldProjectorWithNativeRead(RLS): %v", err)
	}
	if !projRLS.fullJSONObjectScan {
		t.Fatalf("expected fullJSONObjectScan=true when RLS is enabled")
	}
	if err := projRLS.Close(); err != nil {
		t.Fatalf("projRLS.Close: %v", err)
	}
	colFresh.SetRLSPolicy(RLSPolicy{})

	// 5. ALTER TABLE (drop + recreate with altered RowSchema) immediately updates fast plan for new schema.
	if _, err := mgr.DropCollection("row_tx_fast"); err != nil {
		t.Fatalf("DropCollection: %v", err)
	}
	alteredSchema := &RowSchema{
		OrderedPrimaryKeyIDs: true,
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "bucket", Type: RowColInt64},
			{Name: "score", Type: RowColInt64},
		},
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "row_tx_fast",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema:      alteredSchema,
		},
	}); err != nil {
		t.Fatalf("CreateCollection altered: %v", err)
	}
	colAltered, err := mgr.OpenCollection("row_tx_fast")
	if err != nil {
		t.Fatalf("OpenCollection altered: %v", err)
	}
	if _, err := colAltered.InsertRowBatch(
		[][]byte{id1},
		[][]RowValue{{RowInt64(1), RowInt64(99), RowInt64(777)}},
	); err != nil {
		t.Fatalf("InsertRowBatch altered: %v", err)
	}
	storedAltered, err := colAltered.Get(id1)
	if err != nil {
		t.Fatalf("Get altered: %v", err)
	}
	readAltered, err := mgr.nativeJSON.Capture("row_tx_fast")
	if err != nil {
		t.Fatalf("Capture altered: %v", err)
	}
	defer func() { _ = readAltered.Close() }()
	alteredPaths := []string{"id", "bucket", "score"}
	projAltered, err := colAltered.newRowFieldProjectorWithNativeRead(alteredPaths, RowFieldProjectorOptions{}, readAltered)
	if err != nil {
		t.Fatalf("newRowFieldProjectorWithNativeRead altered: %v", err)
	}
	defer func() { _ = projAltered.Close() }()
	outAltered := make([]ProjectedScalar, len(alteredPaths))
	if ok, err := projAltered.Extract(storedAltered, outAltered); err != nil || !ok {
		t.Fatalf("Extract altered: ok=%v err=%v", ok, err)
	}
	if outAltered[0].Int64 != 1 || outAltered[1].Int64 != 99 || outAltered[2].Int64 != 777 {
		t.Fatalf("unexpected altered projection: %+v", outAltered)
	}

	// 6. Uncacheable tries (repeated copies of one path exceeding max paths, or long unknown path
	// exceeding max path bytes) still build and run a local fast plan, but MUST NOT be admitted to
	// rowSchemaFastPlanCache.
	compiledAltered, err := colAltered.compiledRowSchema()
	if err != nil {
		t.Fatalf("compiledRowSchema altered: %v", err)
	}
	repeatedPaths := make([]string, projectorTrieCacheMaxPaths+16)
	for i := range repeatedPaths {
		repeatedPaths[i] = "id"
	}
	repProj, err := colAltered.newRowFieldProjectorWithNativeRead(repeatedPaths, RowFieldProjectorOptions{}, readAltered)
	if err != nil {
		t.Fatalf("newRowFieldProjectorWithNativeRead repeated: %v", err)
	}
	defer func() { _ = repProj.Close() }()
	if repProj.rowSchemaFastID == 0 || repProj.rowSchemaFastPlan == nil {
		t.Fatalf("expected local fast plan for uncacheable repeated paths")
	}
	repSlot := rowSchemaFastPlanCacheSlot(compiledAltered, repProj.root)
	if cached := rowSchemaFastPlanCache[repSlot].Load(); cached != nil && cached.root == repProj.root {
		t.Fatalf("uncacheable repeated-path trie must NOT be admitted to rowSchemaFastPlanCache")
	}
	repOut := make([]ProjectedScalar, len(repeatedPaths))
	if ok, err := repProj.Extract(storedAltered, repOut); err != nil || !ok || repOut[0].Int64 != 1 || repOut[len(repOut)-1].Int64 != 1 {
		t.Fatalf("repeated-path fast Extract failed: ok=%v err=%v first=%+v last=%+v", ok, err, repOut[0], repOut[len(repOut)-1])
	}

	longUnknownPaths := []string{"id", strings.Repeat("u", projectorTrieCacheMaxPathBytes+32)}
	longProj, err := colAltered.newRowFieldProjectorWithNativeRead(longUnknownPaths, RowFieldProjectorOptions{}, readAltered)
	if err != nil {
		t.Fatalf("newRowFieldProjectorWithNativeRead long unknown: %v", err)
	}
	defer func() { _ = longProj.Close() }()
	if longProj.rowSchemaFastID == 0 || longProj.rowSchemaFastPlan == nil {
		t.Fatalf("expected local fast plan for uncacheable long unknown path")
	}
	longSlot := rowSchemaFastPlanCacheSlot(compiledAltered, longProj.root)
	if cached := rowSchemaFastPlanCache[longSlot].Load(); cached != nil && cached.root == longProj.root {
		t.Fatalf("uncacheable long-unknown-path trie must NOT be admitted to rowSchemaFastPlanCache")
	}
	longOut := make([]ProjectedScalar, len(longUnknownPaths))
	if ok, err := longProj.Extract(storedAltered, longOut); err != nil || !ok || longOut[0].Int64 != 1 || longOut[1].Kind != ProjectedScalarMissing {
		t.Fatalf("long-unknown fast Extract failed: ok=%v err=%v out=%+v", ok, err, longOut)
	}
}

func TestW5OpenProj_RowFieldProjectorDropRecreateReusedTemplateID(t *testing.T) {
	owner, mgr, _ := openBorrowedScanFixture(t, t.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	// Incarnation 1: sorted fields = ["alpha", "beta", "id"] -> template ID 1.
	schema1 := &RowSchema{
		OrderedPrimaryKeyIDs: true,
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "alpha", Type: RowColString},
			{Name: "beta", Type: RowColInt64},
		},
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "drop_recreate_tpl",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema:      schema1,
		},
	}); err != nil {
		t.Fatalf("CreateCollection inc1: %v", err)
	}
	col1, err := mgr.OpenCollection("drop_recreate_tpl")
	if err != nil {
		t.Fatalf("OpenCollection inc1: %v", err)
	}
	id1, err := EncodeRowPrimaryKeyID(schema1.Columns[0], RowInt64(1))
	if err != nil {
		t.Fatalf("EncodeRowPrimaryKeyID: %v", err)
	}
	if _, err := col1.InsertRowBatch(
		[][]byte{id1},
		[][]RowValue{{RowInt64(1), RowString("inc1-alpha"), RowInt64(1111)}},
	); err != nil {
		t.Fatalf("InsertRowBatch inc1: %v", err)
	}
	oldRead, err := mgr.nativeJSON.Capture("drop_recreate_tpl")
	if err != nil {
		t.Fatalf("Capture inc1: %v", err)
	}
	defer func() {
		if err := oldRead.Close(); err != nil {
			t.Errorf("oldRead.Close: %v", err)
		}
	}()
	oldDoc, err := oldRead.Get(id1)
	if err != nil {
		t.Fatalf("oldRead.Get: %v", err)
	}
	oldRef, err := parseTemplateV1StoredDocument(oldDoc)
	if err != nil {
		t.Fatalf("parseTemplateV1StoredDocument(oldDoc): %v", err)
	}

	// Drop and recreate under the same collection name with a DIFFERENT column layout
	// (sorted fields = ["aaa_pad", "alpha", "beta", "id"]) which reuses template ID 1!
	if _, err := mgr.DropCollection("drop_recreate_tpl"); err != nil {
		t.Fatalf("DropCollection: %v", err)
	}
	schema2 := &RowSchema{
		OrderedPrimaryKeyIDs: true,
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "aaa_pad", Type: RowColInt64},
			{Name: "beta", Type: RowColString},
			{Name: "alpha", Type: RowColInt64},
		},
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "drop_recreate_tpl",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema:      schema2,
		},
	}); err != nil {
		t.Fatalf("CreateCollection inc2: %v", err)
	}
	col2, err := mgr.OpenCollection("drop_recreate_tpl")
	if err != nil {
		t.Fatalf("OpenCollection inc2: %v", err)
	}
	if _, err := col2.InsertRowBatch(
		[][]byte{id1},
		[][]RowValue{{RowInt64(1), RowInt64(99), RowString("inc2-beta"), RowInt64(2222)}},
	); err != nil {
		t.Fatalf("InsertRowBatch inc2: %v", err)
	}
	newDoc, err := col2.Get(id1)
	if err != nil {
		t.Fatalf("col2.Get: %v", err)
	}
	newRef, err := parseTemplateV1StoredDocument(newDoc)
	if err != nil {
		t.Fatalf("parseTemplateV1StoredDocument(newDoc): %v", err)
	}
	if oldRef.templateID != newRef.templateID {
		t.Fatalf("expected drop+recreate to reuse template ID: old=%d new=%d", oldRef.templateID, newRef.templateID)
	}
	if col2.rowTemplateID.Load() != newRef.templateID {
		t.Fatalf("expected col2.rowTemplateID=%d, got %d", newRef.templateID, col2.rowTemplateID.Load())
	}

	// Projecting oldDoc with new handle col2 + old capture oldRead MUST NOT use col2's fast plan!
	paths := []string{"id", "alpha", "beta"}
	proj, err := col2.newRowFieldProjectorWithNativeRead(paths, RowFieldProjectorOptions{}, oldRead)
	if err != nil {
		t.Fatalf("newRowFieldProjectorWithNativeRead(col2, oldRead): %v", err)
	}
	defer func() { _ = proj.Close() }()
	if proj.rowSchemaFastID != 0 || proj.rowSchemaFastPlan != nil {
		t.Fatalf("must NOT attach col2 fast plan to older-incarnation externalNativeRead: fastID=%d plan=%v", proj.rowSchemaFastID, proj.rowSchemaFastPlan)
	}
	if proj.shared == nil || proj.shared.nativeRead != oldRead {
		t.Fatalf("expected fallback to oldRead captured template resolver")
	}
	out := make([]ProjectedScalar, len(paths))
	if ok, err := proj.Extract(oldDoc, out); err != nil || !ok {
		t.Fatalf("Extract(oldDoc): ok=%v err=%v", ok, err)
	}
	if out[0].Kind != ProjectedScalarInt64 || out[0].Int64 != 1 ||
		out[1].Kind != ProjectedScalarString || string(out[1].Bytes) != "inc1-alpha" ||
		out[2].Kind != ProjectedScalarInt64 || out[2].Int64 != 1111 {
		t.Fatalf("inc1 doc decoded with wrong layout: %+v", out)
	}
}

func TestW5OpenProj_ProjectorTrieCacheConcurrentRaceAndImmutability(t *testing.T) {
	paths := []string{"user.name", "balance", "meta.flags.active", "id"}
	r1, err := buildProjectorTrie(paths)
	if err != nil {
		t.Fatalf("buildProjectorTrie 1: %v", err)
	}
	// Mutate caller slice in place; cache key must be defensively copied.
	pathsMut := append([]string(nil), paths...)
	pathsMut[0] = "corrupted"
	r2, err := buildProjectorTrie(paths)
	if err != nil {
		t.Fatalf("buildProjectorTrie 2: %v", err)
	}
	if r1 != r2 {
		t.Fatalf("expected cached *projectorPathNode pointer reuse")
	}
	allocs := testing.AllocsPerRun(200, func() {
		got, gerr := buildProjectorTrie(paths)
		if gerr != nil || got != r1 {
			t.Fatalf("unexpected trie cache miss: got=%p want=%p err=%v", got, r1, gerr)
		}
	})
	if allocs != 0 {
		t.Fatalf("buildProjectorTrie cache hit allocated %.1f allocs/op, want 0", allocs)
	}

	// Oversized path bytes (> 2 KiB) must still build cleanly without caching.
	hugePath := []string{strings.Repeat("a", projectorTrieCacheMaxPathBytes+16)}
	h1, err := buildProjectorTrie(hugePath)
	if err != nil {
		t.Fatalf("buildProjectorTrie oversized bytes 1: %v", err)
	}
	h2, err := buildProjectorTrie(hugePath)
	if err != nil {
		t.Fatalf("buildProjectorTrie oversized bytes 2: %v", err)
	}
	if h1 == h2 {
		t.Fatalf("expected oversized path-bytes trie not to be cached")
	}

	// Oversized node count (> 64 nodes) must still build cleanly without caching.
	deepSegs := make([]string, projectorTrieCacheMaxNodes+5)
	for i := range deepSegs {
		deepSegs[i] = fmt.Sprintf("n%d", i)
	}
	deepPath := []string{strings.Join(deepSegs, ".")}
	d1, err := buildProjectorTrie(deepPath)
	if err != nil {
		t.Fatalf("buildProjectorTrie deep nodes 1: %v", err)
	}
	d2, err := buildProjectorTrie(deepPath)
	if err != nil {
		t.Fatalf("buildProjectorTrie deep nodes 2: %v", err)
	}
	if d1 == d2 {
		t.Fatalf("expected oversized node-count trie not to be cached")
	}

	jsonDoc := []byte(`{"id":7,"balance":1234,"user":{"name":"alice"},"meta":{"flags":{"active":true}}}`)
	bsonDoc, err := bson.Marshal(bson.D{
		{Key: "id", Value: int64(7)},
		{Key: "balance", Value: int64(1234)},
		{Key: "user", Value: bson.D{{Key: "name", Value: "alice"}}},
		{Key: "meta", Value: bson.D{{Key: "flags", Value: bson.D{{Key: "active", Value: true}}}}},
	})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}

	const workers = 8
	const iters = 200
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			out := make([]ProjectedScalar, len(paths))
			for i := 0; i < iters; i++ {
				root, berr := buildProjectorTrie(paths)
				if berr != nil {
					errCh <- berr
					return
				}
				var p RowFieldProjector
				p.numPaths = len(paths)
				p.root = root
				if (worker+i)%2 == 0 {
					p.format = DocumentFormatJSON
					if ok, xerr := p.Extract(jsonDoc, out); xerr != nil || !ok {
						errCh <- fmt.Errorf("json extract: ok=%v err=%v", ok, xerr)
						return
					}
				} else {
					p.format = DocumentFormatBSON
					if ok, xerr := p.Extract(bsonDoc, out); xerr != nil || !ok {
						errCh <- fmt.Errorf("bson extract: ok=%v err=%v", ok, xerr)
						return
					}
				}
				if string(out[0].Bytes) != "alice" || out[1].Int64 != 1234 || !out[2].Bool || out[3].Int64 != 7 {
					errCh <- fmt.Errorf("unexpected extracted values: %+v", out)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

type failingCloseNativeCapture struct {
	backenddb.NativeSemanticCapture
	closeErr error
	closed   int
}

func (f *failingCloseNativeCapture) Close() error {
	f.closed++
	baseErr := f.NativeSemanticCapture.Close()
	if f.closeErr != nil {
		return joinErrors(baseErr, f.closeErr)
	}
	return baseErr
}

func TestW5OpenProj_NativeJSONReadDoubleCloseFailureRetentionAndCOWZeroLeak(t *testing.T) {
	_, mgr, budget, _ := openNativeJSONPoolTestManager(t, "docs")

	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	// 1. Public Capture() preserves double-Close idempotency & r.failure retention.
	pub, err := mgr.nativeJSON.Capture("docs")
	if err != nil {
		t.Fatalf("Capture: %v", err)
	}
	if pub.borrowedCapture {
		t.Fatalf("public Capture must not be borrowedCapture")
	}
	sentinelCloseErr := errors.New("w5-sentinel-close-failure")
	pub.capture = &failingCloseNativeCapture{NativeSemanticCapture: pub.capture, closeErr: sentinelCloseErr}
	err1 := pub.Close()
	err2 := pub.Close()
	if !errors.Is(err1, sentinelCloseErr) || !errors.Is(err2, sentinelCloseErr) {
		t.Fatalf("public Capture double-Close must retain r.failure: err1=%v err2=%v", err1, err2)
	}

	// Warm shared capture and baseline COW budget.
	sharedCap, err := mgr.nativeJSON.db.CaptureNativeSemanticState()
	if err != nil {
		t.Fatalf("CaptureNativeSemanticState: %v", err)
	}
	defer func() { _ = sharedCap.Close() }()

	warmView, err := col.openNativeReadViewFromCapture(sharedCap)
	if err != nil {
		t.Fatalf("warm openNativeReadViewFromCapture: %v", err)
	}
	if !warmView.nativeRead.borrowedCapture {
		t.Fatalf("expected borrowedCapture NativeJSONRead from openNativeReadViewFromCapture")
	}
	if err := warmView.Close(); err != nil {
		t.Fatalf("warmView.Close: %v", err)
	}
	if err := warmView.Close(); err != nil {
		t.Fatalf("warmView second Close: %v", err)
	}

	// Drain any background semantic cleanup and parked idle scratch / fast-ext shards
	// from setup before taking the baseline budget snapshot so after == before is exact.
	if err := mgr.nativeJSON.db.JoinNativeSemanticCleanup(); err != nil && !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
		t.Fatalf("JoinNativeSemanticCleanup before: %v", err)
	}
	if probe, perr := sharedCap.NativeAllocator().AdmitNativeBytes(budget.Limits().MaxInFlightBytes); perr == nil {
		probe.Close()
		t.Fatalf("expected MaxInFlightBytes probe to fail with ErrCOWCapacity")
	}
	before := budget.Stats()

	// 2. COW capacity refusal leaks zero receipts.
	blocker, err := budget.AcquireExternal(0)
	if err != nil {
		t.Fatalf("AcquireExternal: %v", err)
	}
	if err := blocker.Resize(budget.Limits().MaxInFlightBytes - budget.Stats().ReservedBytes); err != nil {
		blocker.Close()
		t.Fatalf("blocker.Resize: %v", err)
	}
	if refused, rerr := mgr.nativeJSON.captureFromSharedCapture(sharedCap, "docs"); refused != nil || !errors.Is(rerr, memtable.ErrCOWCapacity) {
		blocker.Close()
		if refused != nil {
			_ = refused.Close()
		}
		t.Fatalf("expected ErrCOWCapacity, got read=%v err=%v", refused, rerr)
	}
	blocker.Close()

	// 3. Concurrent -race stress over borrowed NativeJSONRead + Transaction reads + COW zero-leak check.
	const workers = 8
	const iters = 60
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				v, verr := col.openNativeReadViewFromCapture(sharedCap)
				if verr != nil {
					errCh <- verr
					return
				}
				got, _, found, gerr := v.GetIntoWithFormat([]byte("k1"), nil)
				cerr := v.Close()
				if gerr != nil || !found || string(got) != `{"v":1}` {
					errCh <- fmt.Errorf("view read: found=%v got=%q err=%v", found, got, gerr)
					return
				}
				if cerr != nil {
					errCh <- cerr
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Also exercise public Transaction path end-to-end.
	for i := 0; i < 16; i++ {
		tx, err := mgr.BeginTransaction()
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		got, err := tx.Get("docs", []byte("k1"))
		if err != nil || string(got) != `{"v":1}` {
			_ = tx.Abort()
			t.Fatalf("tx.Get: got=%q err=%v", got, err)
		}
		if err := tx.Abort(); err != nil {
			t.Fatalf("tx.Abort: %v", err)
		}
	}

	// Drain any background semantic cleanup and newly carved fast-ext shards from
	// the concurrent workers so we compare exact retained bytes/leases.
	if err := mgr.nativeJSON.db.JoinNativeSemanticCleanup(); err != nil && !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
		t.Fatalf("JoinNativeSemanticCleanup after: %v", err)
	}
	if probe, perr := sharedCap.NativeAllocator().AdmitNativeBytes(budget.Limits().MaxInFlightBytes); perr == nil {
		probe.Close()
		t.Fatalf("expected MaxInFlightBytes probe to fail with ErrCOWCapacity")
	}
	after := budget.Stats()
	if after.ReservedBytes != before.ReservedBytes || after.ExternalLeases != before.ExternalLeases {
		t.Fatalf("borrowed NativeJSONRead leaked COW budget: before=%+v after=%+v", before, after)
	}
}

func BenchmarkOpenCollectionMissing_WarmNative(b *testing.B) {
	_, mgr, _, _ := openNativeJSONPoolTestManager(b, "present")

	// Warm once.
	if _, err := mgr.OpenCollection("_treedb_types"); !errors.Is(err, ErrCollectionNotFound) {
		b.Fatalf("warmup err=%v, want ErrCollectionNotFound", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := mgr.OpenCollection("_treedb_types"); !errors.Is(err, ErrCollectionNotFound) {
			b.Fatalf("OpenCollection err=%v", err)
		}
	}
}

func BenchmarkNewRowFieldProjectorWithNativeRead_RowSchema(b *testing.B) {
	owner, mgr, _ := openBorrowedScanFixture(b, b.TempDir(), true, 64, DocumentFormatTemplateV1, true)
	defer func() {
		_ = mgr.Close()
		_ = owner.Close()
	}()

	schema := &RowSchema{
		OrderedPrimaryKeyIDs: true,
		Columns: []RowColumnDef{
			{Name: "id", Type: RowColInt64, PrimaryKey: true},
			{Name: "balance", Type: RowColInt64},
			{Name: "owner", Type: RowColString},
			{Name: "active", Type: RowColBool},
		},
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "accounts",
		Options: CollectionOptions{
			Engine:         EngineRow,
			DocumentFormat: DocumentFormatTemplateV1,
			RowSchema:      schema,
		},
	}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("accounts")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	idBytes, err := EncodeRowPrimaryKeyID(schema.Columns[0], RowInt64(1))
	if err != nil {
		b.Fatalf("EncodeRowPrimaryKeyID: %v", err)
	}
	if _, err := col.InsertRowBatch(
		[][]byte{idBytes},
		[][]RowValue{{RowInt64(1), RowInt64(1000), RowString("alice"), RowBool(true)}},
	); err != nil {
		b.Fatalf("InsertRowBatch: %v", err)
	}
	stored, err := col.Get(idBytes)
	if err != nil {
		b.Fatalf("Get: %v", err)
	}
	read, err := mgr.nativeJSON.Capture("accounts")
	if err != nil {
		b.Fatalf("Capture: %v", err)
	}
	defer func() { _ = read.Close() }()

	paths := []string{"id", "balance", "owner", "active"}
	out := make([]ProjectedScalar, len(paths))
	// Warm once.
	p0, err := col.newRowFieldProjectorWithNativeRead(paths, RowFieldProjectorOptions{}, read)
	if err != nil {
		b.Fatalf("warmup projector: %v", err)
	}
	if ok, err := p0.Extract(stored, out); err != nil || !ok {
		b.Fatalf("warmup extract: ok=%v err=%v", ok, err)
	}
	_ = p0.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p, err := col.newRowFieldProjectorWithNativeRead(paths, RowFieldProjectorOptions{}, read)
		if err != nil {
			b.Fatalf("newRowFieldProjectorWithNativeRead: %v", err)
		}
		if ok, err := p.Extract(stored, out); err != nil || !ok {
			b.Fatalf("Extract: ok=%v err=%v", ok, err)
		}
		if err := p.Close(); err != nil {
			b.Fatalf("Close: %v", err)
		}
	}
}

func BenchmarkOpenNativeReadViewFromCapture_WarmNative(b *testing.B) {
	_, mgr, _, _ := openNativeJSONPoolTestManager(b, "accounts")
	col, err := mgr.OpenCollection("accounts")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	sharedCap, err := mgr.nativeJSON.db.CaptureNativeSemanticState()
	if err != nil {
		b.Fatalf("CaptureNativeSemanticState: %v", err)
	}
	defer func() { _ = sharedCap.Close() }()

	// Warm once.
	v0, err := col.openNativeReadViewFromCapture(sharedCap)
	if err != nil {
		b.Fatalf("warmup openNativeReadViewFromCapture: %v", err)
	}
	_ = v0.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, err := col.openNativeReadViewFromCapture(sharedCap)
		if err != nil {
			b.Fatalf("openNativeReadViewFromCapture: %v", err)
		}
		if err := v.Close(); err != nil {
			b.Fatalf("Close: %v", err)
		}
	}
}
