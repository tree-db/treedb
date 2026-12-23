package collections

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	treedb "treedb.dev"
)

func TestFlushBufferedWrites_EmptyFastPathUsesRLockAndPreservesOrdering(t *testing.T) {
	bopts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	bopts.BackgroundCheckpointInterval = -1
	bopts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(bopts)
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := NewCollectionManager(d)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = cleanupDB()
	})
	opts, err := NewHybridCollectionOptions(EnginePresetConfig{
		DocumentFormat: DocumentFormatTemplateV1,
		RowSchema: &RowSchema{
			Columns: []RowColumnDef{
				{Name: "id", Type: RowColInt64, Nullable: false, PrimaryKey: true},
				{Name: "tenant_id", Type: RowColString, Nullable: false},
			},
		},
		Columns: []ColumnStoreColumn{
			{Name: "tenant_id", Path: "tenant_id", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
		},
	})
	if err != nil {
		t.Fatalf("NewHybridCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "empty_flush_fast", Options: opts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("empty_flush_fast")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Ensure initial domain state is flushed and c.catalog is populated.
	if err := col.flushBufferedWrites(); err != nil {
		t.Fatalf("initial flushBufferedWrites: %v", err)
	}
	domain := col.writeDomain
	if domain == nil {
		t.Fatalf("expected non-nil writeDomain")
	}

	// 1. Holding domain.mu.RLock must NOT block flushBufferedWrites on an empty domain.
	domain.mu.RLock()
	done := make(chan error, 1)
	go func() {
		done <- col.flushBufferedWrites()
	}()
	select {
	case err := <-done:
		domain.mu.RUnlock()
		if err != nil {
			t.Fatalf("flushBufferedWrites under RLock: %v", err)
		}
	case <-time.After(2 * time.Second):
		domain.mu.RUnlock()
		t.Fatalf("flushBufferedWrites blocked on exclusive domain.mu.Lock when buffer was empty")
	}

	// 2. When indexedAsyncErr is set (even with count==0), slow path must consume and return it.
	sentinel := errors.New("injected async flush error")
	domain.indexedAsyncMu.Lock()
	domain.indexedAsyncErr = sentinel
	domain.indexedAsyncMu.Unlock()
	if col.tryFastEmptyFlushBufferedWrites(domain) {
		t.Fatalf("expected fast path to bail when indexedAsyncErr is non-nil")
	}
	if err := col.flushBufferedWrites(); !errors.Is(err, sentinel) {
		t.Fatalf("flushBufferedWrites err = %v, want %v", err, sentinel)
	}
	if err := col.flushBufferedWrites(); err != nil {
		t.Fatalf("flushBufferedWrites after consuming err = %v, want nil", err)
	}

	// 3. When indexedPrepareFreezes > 0, fast path must bail.
	domain.mu.Lock()
	domain.indexedPrepareFreezes = 1
	domain.mu.Unlock()
	if col.tryFastEmptyFlushBufferedWrites(domain) {
		t.Fatalf("expected fast path to bail when indexedPrepareFreezes > 0")
	}
	domain.mu.Lock()
	domain.indexedPrepareFreezes = 0
	domain.mu.Unlock()

	// 4. When domain.catalog != nil and c.catalog == nil, fast path must bail so slow path syncs c.catalog.
	domain.mu.Lock()
	origDomainCat := domain.catalog
	if domain.catalog == nil {
		domain.catalog = &collectionCatalog{}
	}
	domain.mu.Unlock()
	col.catalogMu.Lock()
	savedColCat := col.catalog
	col.catalog = nil
	col.catalogMu.Unlock()
	if col.tryFastEmptyFlushBufferedWrites(domain) {
		t.Fatalf("expected fast path to bail when c.catalog is nil and domain.catalog is non-nil")
	}
	if err := col.flushBufferedWrites(); err != nil {
		t.Fatalf("flushBufferedWrites catalog sync: %v", err)
	}
	col.catalogMu.RLock()
	gotColCat := col.catalog
	col.catalogMu.RUnlock()
	if gotColCat == nil {
		t.Fatalf("expected slow path to sync c.catalog from domain.catalog")
	}
	domain.mu.Lock()
	domain.catalog = origDomainCat
	domain.mu.Unlock()
	col.catalogMu.Lock()
	col.catalog = savedColCat
	col.catalogMu.Unlock()

	// 5. Verify buffered writes are actually queued before flush, then run
	// concurrent writers + empty/non-empty flushers under -race.
	seedID := []byte("k-seed")
	if _, err := col.InsertRowBatch([][]byte{seedID}, [][]RowValue{{RowInt64(-1), RowString("t1")}}); err != nil {
		t.Fatalf("InsertRowBatch(seed): %v", err)
	}
	domain.mu.RLock()
	pending := domain.count
	domain.mu.RUnlock()
	if pending == 0 {
		t.Fatalf("expected InsertRowBatch(seed) to buffer pending work before flush")
	}
	if err := col.flushBufferedWrites(); err != nil {
		t.Fatalf("flushBufferedWrites(seed): %v", err)
	}
	snap := col.db.AcquireSnapshot()
	if snap == nil {
		t.Fatalf("AcquireSnapshot(seed) returned nil")
	}
	catalog, err := col.catalogForSnapshot(snap)
	if err != nil {
		_ = snap.Close()
		t.Fatalf("catalogForSnapshot(seed): %v", err)
	}
	_, found, err := collectionGetAppendAtCatalogRoot(snap, catalog, collectionPrimaryRootName(catalog.meta.Name), seedID, nil)
	_ = snap.Close()
	if err != nil || !found {
		t.Fatalf("published snapshot lookup(seed) after flush: found=%v err=%v", found, err)
	}

	const numWrites = 40
	var wg sync.WaitGroup
	wg.Add(16)
	for g := 0; g < 16; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if err := col.flushBufferedWrites(); err != nil {
					t.Errorf("concurrent flushBufferedWrites: %v", err)
					return
				}
			}
		}()
	}
	for i := 0; i < numWrites; i++ {
		id := []byte(fmt.Sprintf("k-%04d", i))
		row := []RowValue{RowInt64(int64(i)), RowString("t1")}
		if _, err := col.InsertRowBatch([][]byte{id}, [][]RowValue{row}); err != nil {
			t.Fatalf("InsertRowBatch[%d]: %v", i, err)
		}
		if err := col.flushBufferedWrites(); err != nil {
			t.Fatalf("flushBufferedWrites[%d]: %v", i, err)
		}
		// Verify publication directly in a fresh backend snapshot rather than
		// GetRow/GetInto, which can hit the write buffer if a flush dropped work.
		snap := col.db.AcquireSnapshot()
		if snap == nil {
			t.Fatalf("AcquireSnapshot[%d] returned nil", i)
		}
		catalog, err := col.catalogForSnapshot(snap)
		if err != nil {
			_ = snap.Close()
			t.Fatalf("catalogForSnapshot[%d]: %v", i, err)
		}
		_, found, err := collectionGetAppendAtCatalogRoot(snap, catalog, collectionPrimaryRootName(catalog.meta.Name), id, nil)
		_ = snap.Close()
		if err != nil || !found {
			t.Fatalf("published snapshot lookup(%s) after flush: found=%v err=%v", id, found, err)
		}
	}
	wg.Wait()
}
