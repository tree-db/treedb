package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
)

func newBufferedColumnStoreTestMeta(name string, asyncFlush bool, withSecondaryIndexes bool) CollectionMeta {
	meta := CollectionMeta{
		Name: name,
		Options: CollectionOptions{
			DocumentFormat:                   DocumentFormatJSON,
			PrimaryLayout:                    PrimaryLayoutRow,
			BufferedIndexedWrites:            true,
			BufferedIndexedAsyncFlush:        asyncFlush,
			BufferedIndexedWriteMaxDocuments: 64,
			BufferedIndexedWriteMaxBytes:     4 << 20,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				RetainedPayload:         ColumnRetainedPayloadFull,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
				Columns: []ColumnStoreColumn{
					{Name: "service", Path: "service", ValueType: ColumnStoreValueString},
					{Name: "duration_ms", Path: "duration_ms", ValueType: ColumnStoreValueInt64},
				},
			},
		},
		TextIndexes: []TextIndexDefinition{
			{
				Name:           "summary_v2",
				Version:        TextIndexVersionV2,
				StorePositions: true,
				Fields:         []TextIndexField{{Field: "summary", Weight: 1}},
			},
		},
	}
	if withSecondaryIndexes {
		meta.Indexes = []IndexDefinition{
			{Name: "service_idx", Field: "service", ValueType: IndexValueString},
			{Name: "duration_idx", Field: "duration_ms", ValueType: IndexValueInt64},
		}
	}
	return meta
}

func makeSpanBatchDocs(prefix string, start, count int) ([][]byte, [][]byte) {
	ids := make([][]byte, 0, count)
	docs := make([][]byte, 0, count)
	for i := 0; i < count; i++ {
		n := start + i
		id := fmt.Sprintf("%s-%05d", prefix, n)
		service := fmt.Sprintf("svc-%d", n%4)
		doc := fmt.Sprintf(`{"_id":%q,"service":%q,"duration_ms":%d,"summary":"trace span %s latency"}`, id, service, 10+n, id)
		ids = append(ids, []byte(id))
		docs = append(docs, []byte(doc))
	}
	return ids, docs
}

// TestBufferedWriteDomainSurvivesColumnStoreCompactManifestProgress deterministically
// reproduces tree-db/treedb#460: buffered writes stay in collectionWriteDomain
// (domain.count > 0 at ActiveManifest gen N) while ColumnStoreCompact advances
// ActiveManifest to gen N+1. Subsequent InsertBatch, reads, FlushAll, and Close
// must succeed with zero data loss and zero false schema modification errors.
func TestBufferedWriteDomainSurvivesColumnStoreCompactManifestProgress(t *testing.T) {
	cases := []struct {
		name                 string
		asyncFlush           bool
		withSecondaryIndexes bool
	}{
		{name: "indexed_sync", asyncFlush: false, withSecondaryIndexes: true},
		{name: "indexed_async", asyncFlush: true, withSecondaryIndexes: true},
		{name: "text_only_sync", asyncFlush: false, withSecondaryIndexes: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			rawDB, err := backenddb.Open(backenddb.Options{
				Dir:        dir,
				CommandWAL: true,
				Durability: backenddb.DurabilityDurable,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() {
				if rawDB != nil {
					_ = rawDB.Close()
				}
			}()

			mgr := NewCollectionManager(rawDB)
			meta := newBufferedColumnStoreTestMeta("spans", tc.asyncFlush, tc.withSecondaryIndexes)
			if _, err := mgr.CreateCollection(&meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("spans")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// Create >=2 flushed insert-only column parts so ColumnStoreCompact has work.
			allIDs := make([][]byte, 0, 24)
			allDocs := make([][]byte, 0, 24)
			for part := 0; part < 2; part++ {
				ids, docs := makeSpanBatchDocs("init", part*4, 4)
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch(init %d): %v", part, err)
				}
				if err := col.Flush(); err != nil {
					t.Fatalf("Flush(init %d): %v", part, err)
				}
				allIDs = append(allIDs, ids...)
				allDocs = append(allDocs, docs...)
			}

			// Buffer >=1 document in collectionWriteDomain WITHOUT flushing.
			buf1IDs, buf1Docs := makeSpanBatchDocs("buf1", 0, 3)
			if _, err := col.InsertBatch(buf1IDs, buf1Docs); err != nil {
				t.Fatalf("InsertBatch(buf1): %v", err)
			}
			allIDs = append(allIDs, buf1IDs...)
			allDocs = append(allDocs, buf1Docs...)

			col.writeDomain.mu.RLock()
			bufferedCount := col.writeDomain.count
			domainGenBefore := uint64(0)
			if col.writeDomain.meta.Options.ColumnStore != nil && col.writeDomain.meta.Options.ColumnStore.ActiveManifest != nil {
				domainGenBefore = col.writeDomain.meta.Options.ColumnStore.ActiveManifest.Generation
			}
			col.writeDomain.mu.RUnlock()
			if bufferedCount != len(buf1IDs) {
				t.Fatalf("expected %d buffered docs in writeDomain before compact, got %d", len(buf1IDs), bufferedCount)
			}

			// Advance ColumnStore.ActiveManifest concurrently with non-empty writeDomain.
			compactStats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				Force:                true,
			})
			if err != nil {
				t.Fatalf("ColumnStoreCompact: %v", err)
			}
			if !compactStats.Compacted || compactStats.NewGeneration <= domainGenBefore {
				t.Fatalf("expected ColumnStoreCompact to advance manifest gen > %d, got stats=%+v", domainGenBefore, compactStats)
			}

			// Confirm the exact race precondition: writeDomain still buffers buf1 at old gen.
			col.writeDomain.mu.RLock()
			stillBuffered := col.writeDomain.count
			stillGen := uint64(0)
			if col.writeDomain.meta.Options.ColumnStore != nil && col.writeDomain.meta.Options.ColumnStore.ActiveManifest != nil {
				stillGen = col.writeDomain.meta.Options.ColumnStore.ActiveManifest.Generation
			}
			col.writeDomain.mu.RUnlock()
			if stillBuffered != len(buf1IDs) || stillGen != domainGenBefore {
				t.Fatalf("expected writeDomain still holding count=%d gen=%d, got count=%d gen=%d", len(buf1IDs), domainGenBefore, stillBuffered, stillGen)
			}

			// Subsequent buffered InsertBatch must revalidate cleanly (no permanent wedge!).
			buf2IDs, buf2Docs := makeSpanBatchDocs("buf2", 0, 3)
			if _, err := col.InsertBatch(buf2IDs, buf2Docs); err != nil {
				t.Fatalf("InsertBatch(buf2) after manifest progress: %v", err)
			}
			allIDs = append(allIDs, buf2IDs...)
			allDocs = append(allDocs, buf2Docs...)

			// Verify reads see all persisted + buffered docs prior to flush.
			for i, id := range allIDs {
				got, err := col.Get(id)
				if err != nil {
					t.Fatalf("Get(%s) before FlushAll: %v", id, err)
				}
				if !bytes.Equal(got, allDocs[i]) {
					t.Fatalf("Get(%s) before FlushAll mismatch: got=%s want=%s", id, got, allDocs[i])
				}
			}

			if err := mgr.FlushAll(); err != nil {
				t.Fatalf("FlushAll after manifest progress: %v", err)
			}
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := rawDB.Close(); err != nil {
				t.Fatalf("rawDB.Close: %v", err)
			}
			rawDB = nil

			// Reopen and verify 100% durability and secondary/column index integrity.
			reopenedDB, err := backenddb.Open(backenddb.Options{
				Dir:        dir,
				CommandWAL: true,
				Durability: backenddb.DurabilityDurable,
			})
			if err != nil {
				t.Fatalf("reopen DB: %v", err)
			}
			defer func() { _ = reopenedDB.Close() }()
			reopenedMgr := NewCollectionManager(reopenedDB)
			defer func() { _ = reopenedMgr.Close() }()
			reopenedCol, err := reopenedMgr.OpenCollection("spans")
			if err != nil {
				t.Fatalf("reopen collection: %v", err)
			}
			for i, id := range allIDs {
				got, err := reopenedCol.Get(id)
				if err != nil {
					t.Fatalf("Get(%s) after reopen: %v", id, err)
				}
				if !bytes.Equal(got, allDocs[i]) {
					t.Fatalf("Get(%s) after reopen mismatch: got=%s want=%s", id, got, allDocs[i])
				}
			}
			if tc.withSecondaryIndexes {
				bySvc, err := reopenedCol.FindByIndex("service_idx", "svc-0")
				if err != nil {
					t.Fatalf("FindByIndex after reopen: %v", err)
				}
				if len(bySvc) == 0 {
					t.Fatalf("expected non-empty FindByIndex results after reopen")
				}
			}
		})
	}
}

// TestBufferedPublishPreflightManifestProgressAndAsyncRetry verifies:
//  1. bufferedIndexedRootPublishPreflight returns retriable errBufferedRootBaseMismatch
//     (NOT nil and NOT concurrent schema modification) when ActiveManifest advanced
//     after flush pinned an older base, so stale-base column deltas are never published.
//  2. prepareIndexedAsyncPublish + concurrent ColumnStoreCompact + publishPreparedIndexedFlush
//     requeues cleanly on manifest progress, and flushCollectionWriteDomainAsync / Flush succeeds.
//  3. Genuine schema drift at buffered_publish_preflight still fails closed with
//     "concurrent schema modification".
func TestBufferedPublishPreflightManifestProgressAndAsyncRetry(t *testing.T) {
	dir := t.TempDir()
	rawDB, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		CommandWAL: true,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = rawDB.Close() }()

	mgr := NewCollectionManager(rawDB)
	defer func() { _ = mgr.Close() }()

	meta := newBufferedColumnStoreTestMeta("spans_preflight", true, true)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("spans_preflight")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Build two flushed parts so compaction advances ActiveManifest.
	for part := 0; part < 2; part++ {
		ids, docs := makeSpanBatchDocs("p", part*4, 4)
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(p %d): %v", part, err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("Flush(p %d): %v", part, err)
		}
	}

	// Stage buffered docs and prepare an async flush work item pinned at gen N.
	bufIDs, bufDocs := makeSpanBatchDocs("async", 0, 3)
	if _, err := col.InsertBatch(bufIDs, bufDocs); err != nil {
		t.Fatalf("InsertBatch(async): %v", err)
	}
	work, err := col.prepareIndexedAsyncPublish()
	if err != nil {
		t.Fatalf("prepareIndexedAsyncPublish: %v", err)
	}
	if work == nil {
		t.Fatalf("expected non-nil async publish work")
	}

	// Capture a preflight closure pinned at gen N before compaction.
	preflight := col.bufferedIndexedRootPublishPreflight(
		work.pin.Pager(), work.baseSystemRoot, work.baseCommitSeq, work.meta, work.rootNames, work.rootBaseIDs,
	)

	// Advance ActiveManifest to gen N+1 while async work is already prepared at gen N.
	compactStats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		Force:                true,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact: %v", err)
	}
	if !compactStats.Compacted {
		t.Fatalf("expected ColumnStoreCompact to compact")
	}

	// 1. Preflight MUST NOT return nil (never publish stale-base column delta) and
	//    MUST return retriable errBufferedRootBaseMismatch, NOT schema modification.
	preflightErr := preflight()
	if preflightErr == nil {
		t.Fatalf("expected non-nil error from preflight after ActiveManifest progress")
	}
	if !isBufferedRootBaseMismatch(preflightErr) || !isBufferedColumnManifestRootMismatch(preflightErr) {
		t.Fatalf("preflight err=%v, want retriable buffered column manifest root mismatch", preflightErr)
	}
	if strings.Contains(preflightErr.Error(), "concurrent schema modification") {
		t.Fatalf("preflight err=%v must not report false concurrent schema modification", preflightErr)
	}

	// 2. Publishing the stale-base prepared async work must fail with retriable
	//    mismatch and requeue the unit cleanly; subsequent async flush retries & succeeds.
	pubErr := col.publishPreparedIndexedFlush(work)
	if pubErr == nil {
		t.Fatalf("expected stale-base async publish to reject and requeue")
	}
	if !isBufferedColumnManifestRootMismatch(pubErr) {
		t.Fatalf("publishPreparedIndexedFlush err=%v, want retriable column manifest mismatch", pubErr)
	}
	if err := flushCollectionWriteDomainAsync(rawDB, col.writeDomain); err != nil {
		t.Fatalf("flushCollectionWriteDomainAsync retry: %v", err)
	}

	// Verify all buffered async docs survived requeue + retry cleanly.
	for i, id := range bufIDs {
		got, err := col.Get(id)
		if err != nil {
			t.Fatalf("Get(%s) after async retry: %v", id, err)
		}
		if !bytes.Equal(got, bufDocs[i]) {
			t.Fatalf("Get(%s) mismatch: got=%s want=%s", id, got, bufDocs[i])
		}
	}

	// 3. Genuine schema drift at buffered_publish_preflight must still fail closed.
	snap := rawDB.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	cat, err := loadCollectionCatalog(snap, "spans_preflight")
	if err != nil || cat == nil {
		_ = snap.Close()
		t.Fatalf("loadCollectionCatalog: cat=%v err=%v", cat, err)
	}
	primaryRootName := collectionPrimaryRootName("spans_preflight")
	driftedExpected := copyCollectionMeta(cat.meta)
	driftedExpected.Indexes = append(driftedExpected.Indexes, IndexDefinition{Name: "extra_idx", Field: "summary", ValueType: IndexValueString})
	// Force preflight past the fast-path system-root equality check by using a
	// stale commitSeq/systemRoot (as if a concurrent DDL commit advanced the catalog).
	stalePreflight := col.bufferedIndexedRootPublishPreflight(
		snap.Pager(), 0, 0,
		driftedExpected, []string{primaryRootName}, map[string]uint64{primaryRootName: cat.rootID(primaryRootName)},
	)
	_ = snap.Close()

	driftErr := stalePreflight()
	if driftErr == nil || !strings.Contains(driftErr.Error(), "concurrent schema modification") || !strings.Contains(driftErr.Error(), "diff=indexes") {
		t.Fatalf("preflight after genuine schema change err=%v, want concurrent schema modification [diff=indexes]", driftErr)
	}
	if isBufferedRootBaseMismatch(driftErr) {
		t.Fatalf("genuine schema drift must not be classified as retriable root base mismatch: %v", driftErr)
	}
}

// TestBufferedWriteDomainRejectsGenuineSchemaChangeFailClosed verifies that a
// genuine schema change (such as adding an index or altering column schema) while
// buffered writes exist STILL fails closed with "concurrent schema modification"
// across revalidation, buffered insert, flush, and rebase paths.
func TestBufferedWriteDomainRejectsGenuineSchemaChangeFailClosed(t *testing.T) {
	t.Run("ddl_create_index_non_command_wal", func(t *testing.T) {
		dir := t.TempDir()
		rawDB, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			Durability: backenddb.DurabilityWALOnRelaxed,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = rawDB.Close() }()

		mgr := NewCollectionManager(rawDB)
		meta := CollectionMeta{
			Name: "spans_ddl_fail_closed",
			Options: CollectionOptions{
				DocumentFormat:                   DocumentFormatJSON,
				BufferedIndexedWrites:            true,
				BufferedIndexedWriteMaxDocuments: 64,
			},
			Indexes: []IndexDefinition{
				{Name: "service_idx", Field: "service", ValueType: IndexValueString},
			},
		}
		if _, err := mgr.CreateCollection(&meta); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("spans_ddl_fail_closed")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		// Stage buffered docs in writeDomain without flushing.
		bufIDs, bufDocs := makeSpanBatchDocs("buf", 0, 2)
		if _, err := col.InsertBatch(bufIDs, bufDocs); err != nil {
			t.Fatalf("InsertBatch(buf): %v", err)
		}

		// Perform a genuine concurrent DDL change (CreateIndex) via a separate
		// manager so col.writeDomain retains its buffered writes pinned to the old schema.
		otherMgr := NewCollectionManager(rawDB)
		defer func() { _ = otherMgr.Close() }()
		otherCol, err := otherMgr.OpenCollection("spans_ddl_fail_closed")
		if err != nil {
			t.Fatalf("otherMgr.OpenCollection: %v", err)
		}
		if _, err := otherCol.CreateIndex(IndexDefinition{
			Name:      "duration_idx",
			Field:     "duration_ms",
			ValueType: IndexValueInt64,
		}); err != nil {
			t.Fatalf("otherCol.CreateIndex: %v", err)
		}

		// Revalidation and rebase must fail closed with concurrent schema modification [diff=indexes].
		col.writeDomain.mu.Lock()
		_, revalErr := col.revalidateBufferedWriteDomainLocked(col.writeDomain)
		_, _, rebaseErr := col.tryRebaseBufferedIndexedInsertsLocked(col.writeDomain)
		col.writeDomain.mu.Unlock()
		if revalErr == nil || !strings.Contains(revalErr.Error(), "concurrent schema modification") || !strings.Contains(revalErr.Error(), "diff=indexes") {
			t.Fatalf("revalidateBufferedWriteDomainLocked err=%v, want concurrent schema modification [diff=indexes]", revalErr)
		}
		if rebaseErr == nil || !strings.Contains(rebaseErr.Error(), "concurrent schema modification") || !strings.Contains(rebaseErr.Error(), "diff=indexes") {
			t.Fatalf("tryRebaseBufferedIndexedInsertsLocked err=%v, want concurrent schema modification [diff=indexes]", rebaseErr)
		}

		// Subsequent InsertBatch and Flush must also fail closed.
		moreIDs, moreDocs := makeSpanBatchDocs("more", 0, 1)
		if _, err := col.InsertBatch(moreIDs, moreDocs); err == nil || !strings.Contains(err.Error(), "concurrent schema modification") {
			t.Fatalf("InsertBatch after genuine schema change err=%v, want concurrent schema modification", err)
		}
		if err := col.Flush(); err == nil || !strings.Contains(err.Error(), "concurrent schema modification") {
			t.Fatalf("Flush after genuine schema change err=%v, want concurrent schema modification", err)
		}
	})

	t.Run("column_store_schema_drift_plus_manifest_progress", func(t *testing.T) {
		dir := t.TempDir()
		rawDB, err := backenddb.Open(backenddb.Options{
			Dir:        dir,
			CommandWAL: true,
			Durability: backenddb.DurabilityDurable,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = rawDB.Close() }()

		mgr := NewCollectionManager(rawDB)
		meta := newBufferedColumnStoreTestMeta("spans_cs_fail_closed", false, true)
		if _, err := mgr.CreateCollection(&meta); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("spans_cs_fail_closed")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		for part := 0; part < 2; part++ {
			ids, docs := makeSpanBatchDocs("init", part*2, 2)
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch(init %d): %v", part, err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("Flush(init %d): %v", part, err)
			}
		}
		bufIDs, bufDocs := makeSpanBatchDocs("buf", 0, 2)
		if _, err := col.InsertBatch(bufIDs, bufDocs); err != nil {
			t.Fatalf("InsertBatch(buf): %v", err)
		}
		// Advance ActiveManifest AND simulate structural ColumnStore schema drift
		// (extra column in domain.meta) so both manifest progress and genuine schema
		// drift are present simultaneously — must still fail closed!
		if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			Force:                true,
		}); err != nil {
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
		col.writeDomain.mu.Lock()
		drifted := copyCollectionMeta(col.writeDomain.meta)
		drifted.Options.ColumnStore.Columns = append(drifted.Options.ColumnStore.Columns, ColumnStoreColumn{
			Name:      "region",
			Path:      "region",
			ValueType: ColumnStoreValueString,
		})
		col.writeDomain.meta = drifted
		_, revalErr := col.revalidateBufferedWriteDomainLocked(col.writeDomain)
		_, _, rebaseErr := col.tryRebaseBufferedIndexedInsertsLocked(col.writeDomain)
		col.writeDomain.mu.Unlock()
		if revalErr == nil || !strings.Contains(revalErr.Error(), "concurrent schema modification") || !strings.Contains(revalErr.Error(), "diff=options") {
			t.Fatalf("revalidateBufferedWriteDomainLocked err=%v, want concurrent schema modification [diff=options]", revalErr)
		}
		if rebaseErr == nil || !strings.Contains(rebaseErr.Error(), "concurrent schema modification") || !strings.Contains(rebaseErr.Error(), "diff=options") {
			t.Fatalf("tryRebaseBufferedIndexedInsertsLocked err=%v, want concurrent schema modification [diff=options]", rebaseErr)
		}
	})
}

// A writer can pin the catalog while an older batch is buffered and then
// acquire the buffer lock after its publication drains the buffer.
func TestBufferedColumnInsertRejectsStaleEmptyDomainBase(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{
		Dir: t.TempDir(), CommandWAL: true, Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	mgr := NewCollectionManager(db)
	t.Cleanup(func() { _ = mgr.Close() })
	meta := newBufferedColumnStoreTestMeta("stale_buffered_base", false, true)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatal(err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatal(err)
	}
	seedIDs, seedDocs := makeSpanBatchDocs("seed", 0, 1)
	if _, err := col.InsertBatch(seedIDs, seedDocs); err != nil {
		t.Fatal(err)
	}
	domain := col.writeDomain
	domain.mu.RLock()
	seedCount := domain.count
	domain.mu.RUnlock()
	if seedCount != len(seedIDs) {
		t.Fatalf("buffered seed count=%d, want %d", seedCount, len(seedIDs))
	}
	pin := db.AcquireSnapshot()
	if pin == nil {
		t.Fatal("missing planning snapshot")
	}
	t.Cleanup(func() { _ = pin.Close() })
	catalog, err := col.catalogForSnapshot(pin)
	if err != nil {
		t.Fatal(err)
	}
	opts, err := collectionPlannerOptionsForDB(db, catalog.meta)
	if err != nil {
		t.Fatal(err)
	}
	ids, docs := makeSpanBatchDocs("next", 0, 1)
	planner := insertBatchPlanner{
		collection: meta.Name, primaryRoot: catalog.primaryRootName,
		indexes: plannerIndexes(catalog.meta.Indexes), options: opts,
	}
	plan, err := planner.planInsertBatch(ids, docs)
	if err != nil {
		t.Fatal(err)
	}
	planOwned := true
	defer func() {
		if planOwned {
			resetCollectionRunTables(plan.runs)
		}
	}()
	walDocs := []commitlog.CollectionDocument{{ID: ids[0], Document: docs[0]}}
	columnDocs := columnWriteDocumentsFromCommitLog(walDocs)
	textInserts, err := prepareTextIndexInsertDocuments(catalog.meta, opts, columnDocs)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := col.newCollectionInsertCommandWALIntent(walDocs, nil, nil)
	if err != nil || intent == nil {
		t.Fatalf("new intent: intent=%v err=%v", intent, err)
	}
	if err := col.Flush(); err != nil {
		t.Fatal(err)
	}
	_, currentRoot := dbCommitSeqAndSystemRoot(db)
	if currentRoot == snapshotSystemRoot(pin) {
		t.Fatal("seed publication left the planning catalog current")
	}
	nextLSN := db.CommandWALNextLSN()
	unlock := col.lockMutation()
	_, stageErr := col.bufferIndexedInsertPlanLocked(pin, catalog, snapshotCommitSeq(pin), snapshotSystemRoot(pin),
		plan, columnDocs, nil, textInserts, columnWriteDocumentsBytes(columnDocs), intent, false, nil)
	unlock.Unlock()
	planOwned = stageErr != nil
	if !errors.Is(stageErr, ErrConcurrentMutation) || !errors.Is(stageErr, ErrMutationNotAccepted) {
		t.Fatalf("stale staging error=%v, want retryable rejection", stageErr)
	}
	if got := db.CommandWALNextLSN(); got != nextLSN || intent.AssignedLSN() != 0 {
		t.Fatalf("stale staging assigned intent=%d nextLSN=%d, want 0/%d", intent.AssignedLSN(), got, nextLSN)
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("insert with fresh catalog: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatal(err)
	}
	if got, err := col.Get(ids[0]); err != nil || !bytes.Equal(got, docs[0]) {
		t.Fatalf("Get(%q)=%s err=%v, want %s", ids[0], got, err, docs[0])
	}
}

// TestBufferedInsertBatchConcurrentColumnStoreCompactAndBgMaintainRace stresses
// concurrent buffered InsertBatch + ColumnStoreCompact + CompactStorage +
// RunStorageMaintenanceCoordinatorHooks under -race to verify zero write-domain
// wedge, zero manifest_progress schema errors, and 100% row integrity.
func TestBufferedInsertBatchConcurrentColumnStoreCompactAndBgMaintainRace(t *testing.T) {
	for _, asyncFlush := range []bool{false, true} {
		mode := "sync"
		if asyncFlush {
			mode = "async"
		}
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			rawDB, err := backenddb.Open(backenddb.Options{
				Dir:        dir,
				CommandWAL: true,
				Durability: backenddb.DurabilityDurable,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() {
				if rawDB != nil {
					_ = rawDB.Close()
				}
			}()

			mgr := NewCollectionManager(rawDB)
			meta := newBufferedColumnStoreTestMeta("spans_race", asyncFlush, true)
			meta.Options.BufferedIndexedWriteMaxDocuments = 16
			if _, err := mgr.CreateCollection(&meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("spans_race")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// Seed initial parts so compaction can trigger immediately.
			expected := make(map[string][]byte)
			var expectedMu sync.Mutex
			for p := 0; p < 2; p++ {
				ids, docs := makeSpanBatchDocs("seed", p*4, 4)
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("seed InsertBatch %d: %v", p, err)
				}
				if err := col.Flush(); err != nil {
					t.Fatalf("seed Flush %d: %v", p, err)
				}
				for i := range ids {
					expected[string(ids[i])] = bytes.Clone(docs[i])
				}
			}

			const (
				writerCount  = 3
				batchesPerW  = 15
				docsPerBatch = 4
			)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			errCh := make(chan error, 64)
			recordErr := func(err error) {
				if err == nil {
					return
				}
				select {
				case errCh <- err:
				default:
				}
			}

			var writersWG sync.WaitGroup
			for w := 0; w < writerCount; w++ {
				w := w
				writersWG.Add(1)
				go func() {
					defer writersWG.Done()
					handle, openErr := mgr.OpenCollection("spans_race")
					if openErr != nil {
						recordErr(fmt.Errorf("writer %d OpenCollection: %w", w, openErr))
						return
					}
					prefix := fmt.Sprintf("w%d", w)
					for b := 0; b < batchesPerW; b++ {
						ids, docs := makeSpanBatchDocs(prefix, b*docsPerBatch, docsPerBatch)
						if _, insertErr := handle.InsertBatch(ids, docs); insertErr != nil {
							recordErr(fmt.Errorf("writer %d batch %d InsertBatch: %w", w, b, insertErr))
							return
						}
						expectedMu.Lock()
						for i := range ids {
							expected[string(ids[i])] = bytes.Clone(docs[i])
						}
						expectedMu.Unlock()
					}
				}()
			}

			var compacts atomic.Int64
			var maintWG sync.WaitGroup
			maintWG.Add(2)
			// Goroutine 1: repeated ColumnStoreCompact while writes buffer.
			go func() {
				defer maintWG.Done()
				handle, openErr := mgr.OpenCollection("spans_race")
				if openErr != nil {
					recordErr(fmt.Errorf("compactor OpenCollection: %w", openErr))
					return
				}
				for ctx.Err() == nil {
					stats, compactErr := handle.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
						MergeInsertOnlyParts: true,
					})
					if compactErr != nil && !errors.Is(compactErr, context.Canceled) && !errors.Is(compactErr, ErrConcurrentMutation) {
						recordErr(fmt.Errorf("ColumnStoreCompact: %w", compactErr))
						return
					}
					if stats.Compacted {
						compacts.Add(1)
					}
					time.Sleep(2 * time.Millisecond)
				}
			}()
			// Goroutine 2: RunStorageMaintenanceCoordinatorHooks (bgStorageMaintainWorker path).
			go func() {
				defer maintWG.Done()
				for ctx.Err() == nil {
					if _, hookErr := rawDB.RunStorageMaintenanceCoordinatorHooks(ctx); hookErr != nil &&
						!errors.Is(hookErr, context.Canceled) &&
						!errors.Is(hookErr, ErrConcurrentMutation) {
						recordErr(fmt.Errorf("RunStorageMaintenanceCoordinatorHooks: %w", hookErr))
						return
					}
					time.Sleep(3 * time.Millisecond)
				}
			}()

			writersWG.Wait()
			cancel()
			maintWG.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("concurrent error: %v", err)
			}

			if err := mgr.FlushAll(); err != nil {
				t.Fatalf("FlushAll: %v", err)
			}
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := rawDB.Close(); err != nil {
				t.Fatalf("rawDB.Close: %v", err)
			}
			rawDB = nil

			// Reopen and verify 100% of inserted rows survived intact.
			reopenedDB, err := backenddb.Open(backenddb.Options{
				Dir:        dir,
				CommandWAL: true,
				Durability: backenddb.DurabilityDurable,
			})
			if err != nil {
				t.Fatalf("reopen DB: %v", err)
			}
			defer func() { _ = reopenedDB.Close() }()
			reopenedMgr := NewCollectionManager(reopenedDB)
			defer func() { _ = reopenedMgr.Close() }()
			reopenedCol, err := reopenedMgr.OpenCollection("spans_race")
			if err != nil {
				t.Fatalf("reopen collection: %v", err)
			}
			for id, want := range expected {
				got, err := reopenedCol.Get([]byte(id))
				if err != nil {
					t.Fatalf("Get(%s) after reopen: %v", id, err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("Get(%s) after reopen mismatch: got=%s want=%s", id, got, want)
				}
			}
		})
	}
}

// Observe the first Cond.Wait on one domain without sleeps or global hooks.
type indexedFlushWaitLocker struct {
	sync.Locker
	entered chan struct{}
	once    sync.Once
}

func (l *indexedFlushWaitLocker) Unlock() {
	l.once.Do(func() { close(l.entered) })
	l.Locker.Unlock()
}

func TestMaintenanceFlushRechecksAsyncPublisherAfterPrepareFreeze(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), CommandWAL: true, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mgr := NewCollectionManager(db)
	defer mgr.Close()
	meta := newBufferedColumnStoreTestMeta("freeze", true, true)
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatal(err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatal(err)
	}
	ids, docs := makeSpanBatchDocs("batch", 0, 3)
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatal(err)
	}

	domain := col.writeDomain
	// Pause preparation until maintenance drops domain.mu in Cond.Wait.
	freeze := &indexedFlushWaitLocker{Locker: &domain.mu, entered: make(chan struct{})}
	publisher := &indexedFlushWaitLocker{Locker: &domain.indexedAsyncMu, entered: make(chan struct{})}
	domain.indexedAsyncMu.Lock()
	domain.indexedAsyncCond = sync.NewCond(publisher)
	domain.indexedAsyncMu.Unlock()
	domain.mu.Lock()
	domain.indexedPrepareCond = sync.NewCond(freeze)
	domain.beginIndexedPrepareFreezeLocked()
	domain.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- col.flushBufferedWrites() }()
	select {
	case <-freeze.entered:
	case <-time.After(collectionTestTimeout(t, 5*time.Second)):
		domain.mu.Lock()
		domain.finishIndexedPrepareFreezeLocked()
		domain.mu.Unlock()
		t.Fatal("maintenance did not wait for prepare")
	}

	// Finish the freeze and claim the batch before maintenance can reacquire
	// the lock. Keep the publication open until maintenance joins it.
	domain.mu.Lock()
	domain.finishIndexedPrepareFreezeLocked()
	if !domain.beginIndexedAsyncFlush() {
		domain.mu.Unlock()
		t.Fatal("publisher already running")
	}
	work, err := col.prepareIndexedAsyncPublishLocked(domain)
	domain.mu.Unlock()
	if err != nil || work == nil {
		domain.finishIndexedAsyncFlush(err)
		t.Fatalf("expected prepared publication, got %v", err)
	}
	select {
	case <-publisher.entered:
	case err := <-done:
		t.Errorf("maintenance returned during async publication: %v", err)
		done = nil
	case <-time.After(collectionTestTimeout(t, 5*time.Second)):
		t.Error("maintenance did not join publisher")
	}
	err = col.publishPreparedIndexedFlush(work)
	domain.finishIndexedAsyncFlush(err)
	if err != nil {
		t.Fatal(err)
	}
	if done != nil {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	for i, id := range ids {
		if doc, err := col.Get(id); err != nil || !bytes.Equal(doc, docs[i]) {
			t.Fatalf("read %s after publication: %s, %v", id, doc, err)
		}
	}
}
