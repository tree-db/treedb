package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/typedcolumn"
)

func TestFlushBufferedWrites_EmptyFastPathUsesRLockAndPreservesOrdering(t *testing.T) {
	d, err := backenddb.Open(backenddb.Options{
		Dir:        t.TempDir(),
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	mgr := NewCollectionManager(d)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = d.Close()
	})
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "empty_flush_fast",
	}); err != nil {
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
	if _, err := col.InsertBatch([][]byte{seedID}, [][]byte{[]byte(`{"id":-1,"tenant_id":"t1"}`)}); err != nil {
		t.Fatalf("InsertBatch(seed): %v", err)
	}
	domain.mu.RLock()
	pending := domain.count
	domain.mu.RUnlock()
	if pending == 0 {
		t.Fatalf("expected InsertBatch(seed) to buffer pending work before flush")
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
		doc := []byte(fmt.Sprintf(`{"id":%d,"tenant_id":"t1"}`, i))
		if _, err := col.InsertBatch([][]byte{id}, [][]byte{doc}); err != nil {
			t.Fatalf("InsertBatch[%d]: %v", i, err)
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

func TestEnsureQueryReadyColumnGeneration_SkipFlushAvoidsDuplicateFlush(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:             t.TempDir(),
		ResolvedProfile: backenddb.ProfileCommandWALDurable,
		CommandWAL:      true,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	mgr := NewCollectionManager(d)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = d.Close()
	})
	var meta CollectionMeta
	if err := json.Unmarshal([]byte(`{
		"name": "qr_skip_flush",
		"text_indexes": [
			{"name": "idx_txt_cat", "fields": [{"field": "category"}]}
		],
		"options": {
			"document_format": "json",
			"buffered_indexed_writes": true,
			"column_store": {
				"enabled": true,
				"retained_payload": "full",
				"columns": [
					{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "category", "path": "category", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}
	}`), &meta); err != nil {
		t.Fatalf("unmarshal meta: %v", err)
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("qr_skip_flush")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("r1"), []byte("r2")},
		[][]byte{
			[]byte(`{"tenant_id":"t1","category":"books","amount":10}`),
			[]byte(`{"tenant_id":"t1","category":"books","amount":20}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch(initial): %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if _, _, err := col.EnsureQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{}); err != nil {
		t.Fatalf("EnsureQueryReadyColumnGeneration: %v", err)
	}
	domain := col.writeDomain
	if domain == nil {
		t.Fatalf("expected non-nil writeDomain")
	}

	// 1. skipFlush=true must not acquire domain.mu even when an exclusive write lock is held.
	domain.mu.Lock()
	doneSkip := make(chan error, 1)
	go func() {
		_, _, _, release, prepErr := col.ensurePinnedQueryReadyFiles(context.Background(), QueryReadyColumnPreparationOptions{}, true)
		if release != nil {
			_ = release()
		}
		doneSkip <- prepErr
	}()
	select {
	case prepErr := <-doneSkip:
		domain.mu.Unlock()
		if prepErr != nil {
			t.Fatalf("ensurePinnedQueryReadyFiles(skipFlush=true): %v", prepErr)
		}
	case <-time.After(2 * time.Second):
		domain.mu.Unlock()
		t.Fatalf("ensurePinnedQueryReadyFiles(skipFlush=true) blocked on domain.mu; duplicate flushBufferedWrites was not skipped")
	}

	// 2. skipFlush=false (and public EnsureQueryReadyColumnGeneration) must still invoke flushBufferedWrites.
	domain.mu.Lock()
	doneFlush := make(chan error, 1)
	go func() {
		_, _, _, release, prepErr := col.ensurePinnedQueryReadyFiles(context.Background(), QueryReadyColumnPreparationOptions{}, false)
		if release != nil {
			_ = release()
		}
		doneFlush <- prepErr
	}()
	select {
	case prepErr := <-doneFlush:
		domain.mu.Unlock()
		t.Fatalf("ensurePinnedQueryReadyFiles(skipFlush=false) returned immediately while domain.mu.Lock was held (err=%v)", prepErr)
	case <-time.After(50 * time.Millisecond):
		domain.mu.Unlock()
	}
	if prepErr := <-doneFlush; prepErr != nil {
		t.Fatalf("ensurePinnedQueryReadyFiles(skipFlush=false) after unlock: %v", prepErr)
	}

	// 3. Genuinely buffered (unflushed) writes must become visible to
	// RunColumnAnalyticalQuery via its single upfront flushBufferedWrites() call.
	if _, err := col.InsertBatch(
		[][]byte{[]byte("r3")},
		[][]byte{[]byte(`{"tenant_id":"t1","category":"books","amount":30}`)},
	); err != nil {
		t.Fatalf("InsertBatch(buffered): %v", err)
	}
	domain.mu.RLock()
	pending := domain.count
	domain.mu.RUnlock()
	if pending == 0 {
		t.Fatalf("expected InsertBatch(buffered) to stage pending writes in writeDomain before RunColumnAnalyticalQuery")
	}
	req := ColumnPhysicalQueryRequest{
		Kind:        ColumnPhysicalQueryGroupCount,
		GroupColumn: "category",
		Predicates: []ColumnPhysicalQueryPredicate{
			{Column: "tenant_id", Kind: ColumnPhysicalQueryPredicateEqual, Value: "t1"},
		},
	}
	res, err := col.RunColumnAnalyticalQuery(context.Background(), req)
	if err != nil {
		t.Fatalf("RunColumnAnalyticalQuery(after buffered insert): %v", err)
	}
	if len(res.Groups) != 1 || res.Groups[0].Key != "books" || res.Groups[0].Count != 3 {
		t.Fatalf("unexpected group counts after buffered insert: %+v", res.Groups)
	}

	// 4. Concurrent analytical query burst under -race.
	var wg sync.WaitGroup
	wg.Add(16)
	for g := 0; g < 16; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				r, err := col.RunColumnAnalyticalQuery(context.Background(), req)
				if err != nil {
					t.Errorf("concurrent RunColumnAnalyticalQuery: %v", err)
					return
				}
				if len(r.Groups) != 1 || r.Groups[0].Count != 3 {
					t.Errorf("concurrent unexpected count: %+v", r.Groups)
					return
				}
			}
		}()
	}
	wg.Wait()
}
