package collections

import (
	"bytes"
	"errors"
	"strings"
	"sync"
	"testing"

	backenddb "treedb.dev/engine/db"
)

func TestCollectionIndexedAsyncPrepareRejectsRootBaseMismatchAndPreservesPendingVisibility(t *testing.T) {
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()

	leftMgr := NewCollectionManager(d)
	if _, err := leftMgr.CreateCollection(&CollectionMeta{
		Name: "users",
		Options: CollectionOptions{
			BufferedIndexedWrites: true,
		},
		Indexes: []IndexDefinition{
			{Name: "email", Field: "email", ValueType: IndexValueString, Unique: true},
		},
	}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	left, err := leftMgr.OpenCollection("users")
	if err != nil {
		t.Fatalf("open left collection: %v", err)
	}
	if _, err := left.InsertBatch(
		[][]byte{[]byte("u1")},
		[][]byte{[]byte(`{"email":"ada@example.com"}`)},
	); err != nil {
		t.Fatalf("stage left pending insert: %v", err)
	}

	right, err := NewCollectionManager(d).OpenCollection("users")
	if err != nil {
		t.Fatalf("open right collection: %v", err)
	}
	if _, err := right.InsertBatch(
		[][]byte{[]byte("u2")},
		[][]byte{[]byte(`{"email":"grace@example.com"}`)},
	); err != nil {
		t.Fatalf("insert right durable row: %v", err)
	}
	if err := right.Flush(); err != nil {
		t.Fatalf("flush right row: %v", err)
	}

	work, err := left.prepareIndexedAsyncPublish()
	if work != nil {
		if work.pin != nil {
			_ = work.pin.Close()
		}
		t.Fatal("prepare returned work despite root-base mismatch")
	}
	if !errors.Is(err, ErrConcurrentMutation) {
		t.Fatalf("prepare err=%v want ErrConcurrentMutation", err)
	}

	got, err := left.Get([]byte("u1"))
	if err != nil {
		t.Fatalf("get pending left row after mismatch: %v", err)
	}
	if want := []byte(`{"email":"ada@example.com"}`); !bytes.Equal(got, want) {
		t.Fatalf("pending left row=%q want %q", got, want)
	}
	ids, err := left.FindByIndexValue("email", "ada@example.com")
	if err != nil {
		t.Fatalf("find pending email after mismatch: %v", err)
	}
	if len(ids) != 1 || !bytes.Equal(ids[0], []byte("u1")) {
		t.Fatalf("pending email ids=%q want [u1]", ids)
	}
}

func TestCollectionIndexedAsyncPublishRootBaseMismatchRequeuesFIFOAndCounts(t *testing.T) {
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = d.Close() }()

	leftMgr := NewCollectionManager(d)
	if _, err := leftMgr.CreateCollection(&CollectionMeta{
		Name: "users",
		Options: CollectionOptions{
			BufferedIndexedWrites: true,
		},
		Indexes: []IndexDefinition{
			{Name: "email", Field: "email", ValueType: IndexValueString, Unique: true},
		},
	}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	left, err := leftMgr.OpenCollection("users")
	if err != nil {
		t.Fatalf("open left collection: %v", err)
	}
	if _, err := left.InsertBatch(
		[][]byte{[]byte("u1")},
		[][]byte{[]byte(`{"email":"a@example.com"}`)},
	); err != nil {
		t.Fatalf("stage left active pending insert: %v", err)
	}
	work, err := left.prepareIndexedAsyncPublish()
	if err != nil {
		t.Fatalf("prepare left async publish: %v", err)
	}
	if work == nil {
		t.Fatal("prepare left async publish returned nil work")
	}
	defer collectionTestCloseIndexedFlushWork(work)

	if _, err := left.InsertBatch(
		[][]byte{[]byte("u2")},
		[][]byte{[]byte(`{"email":"b@example.com"}`)},
	); err != nil {
		t.Fatalf("stage later queued insert: %v", err)
	}
	left.writeDomain.mu.Lock()
	if !rotateIndexedMutableToFlushUnitLocked(left.writeDomain) {
		left.writeDomain.mu.Unlock()
		t.Fatal("rotate later queued insert returned false")
	}
	if got := len(left.writeDomain.indexedPublishingUnits); got != 1 {
		left.writeDomain.mu.Unlock()
		t.Fatalf("publishing units before mismatch=%d want 1", got)
	}
	if got := len(left.writeDomain.indexedFlushUnits); got != 1 {
		left.writeDomain.mu.Unlock()
		t.Fatalf("queued units before mismatch=%d want 1", got)
	}
	left.writeDomain.mu.Unlock()

	right, err := NewCollectionManager(d).OpenCollection("users")
	if err != nil {
		t.Fatalf("open right collection: %v", err)
	}
	if _, err := right.InsertBatch(
		[][]byte{[]byte("u3")},
		[][]byte{[]byte(`{"email":"c@example.com"}`)},
	); err != nil {
		t.Fatalf("insert right durable row: %v", err)
	}
	if err := right.Flush(); err != nil {
		t.Fatalf("flush right row: %v", err)
	}

	if err := left.publishPreparedIndexedFlush(work); !errors.Is(err, ErrConcurrentMutation) {
		t.Fatalf("publish prepared left err=%v want ErrConcurrentMutation", err)
	}

	prefixA := indexedFlushRequeueEmailPrefix(t, "a@example.com")
	prefixB := indexedFlushRequeueEmailPrefix(t, "b@example.com")
	left.writeDomain.mu.RLock()
	publishingUnits := len(left.writeDomain.indexedPublishingUnits)
	queuedUnits := append([]indexedFlushUnit(nil), left.writeDomain.indexedFlushUnits...)
	pending := left.writeDomain.uniqueValueIndex["email"]
	containsA := pending != nil && pending.contains(prefixA)
	containsB := pending != nil && pending.contains(prefixB)
	left.writeDomain.mu.RUnlock()
	if publishingUnits != 0 {
		t.Fatalf("publishing units after mismatch=%d want 0", publishingUnits)
	}
	if got, want := len(queuedUnits), 2; got != want {
		t.Fatalf("queued units after mismatch=%d want %d", got, want)
	}
	if !indexedFlushRequeueUnitHasUniquePrefix(queuedUnits[0], "email", prefixA) {
		t.Fatal("first requeued unit does not contain original active unique reservation")
	}
	if !indexedFlushRequeueUnitHasUniquePrefix(queuedUnits[1], "email", prefixB) {
		t.Fatal("second queued unit does not contain later queued unique reservation")
	}
	if !containsA || !containsB {
		t.Fatalf("pending unique reservations after mismatch contain a=%v b=%v want true/true", containsA, containsB)
	}
	stats := leftMgr.StatsSnapshot()
	if got := stats.IndexedFlushRootBaseMismatches; got != 1 {
		t.Fatalf("indexed flush root-base mismatches=%d want 1", got)
	}
	if got := stats.IndexedFlushRequeues; got != 1 {
		t.Fatalf("indexed flush requeues=%d want 1", got)
	}
	if got := stats.IndexedFlushRequeuedUnits; got != 1 {
		t.Fatalf("indexed flush requeued units=%d want 1", got)
	}
}

func TestCollectionBufferedOverlayFirstPublishConcurrentDirectUpdateAndFlush(t *testing.T) {
	assertOverlayCount := func(t *testing.T, d *backenddb.DB, rootName string, want int) {
		t.Helper()
		snap := d.AcquireSnapshot()
		if snap == nil {
			t.Fatal("acquire snapshot returned nil")
		}
		defer func() { _ = snap.Close() }()
		catalog, err := loadCollectionCatalog(snap, "users")
		if err != nil {
			t.Fatalf("load catalog: %v", err)
		}
		if catalog == nil {
			t.Fatal("load catalog returned nil")
		}
		if got := len(catalog.overlayRootIDs(rootName)); got != want {
			t.Fatalf("overlayRootIDs(%q) len=%d want %d", rootName, got, want)
		}
	}

	assertIndexIDs := func(t *testing.T, col *Collection, indexName, value string, want ...string) {
		t.Helper()
		ids, err := col.FindByIndexValue(indexName, value)
		if err != nil {
			t.Fatalf("FindByIndexValue(%q, %q): %v", indexName, value, err)
		}
		if len(ids) != len(want) {
			t.Fatalf("FindByIndexValue(%q, %q)=%q want %q", indexName, value, ids, want)
		}
		for i := range want {
			if !bytes.Equal(ids[i], []byte(want[i])) {
				t.Fatalf("FindByIndexValue(%q, %q)[%d]=%q want %q", indexName, value, i, ids[i], want[i])
			}
		}
	}

	t.Run("indexed_field_update", func(t *testing.T) {
		dir := t.TempDir()
		d, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		closed := false
		defer func() {
			if !closed {
				_ = d.Close()
			}
		}()

		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "users",
			Options: CollectionOptions{
				BufferedIndexedOverlayRoots:      true,
				BufferedIndexedWriteMaxDocuments: 1,
				BufferedIndexedWriteMaxRootRuns:  1,
			},
			Indexes: []IndexDefinition{
				{Name: "city", Field: "city", ValueType: IndexValueString},
			},
		}); err != nil {
			t.Fatalf("create collection: %v", err)
		}
		col, err := mgr.OpenCollection("users")
		if err != nil {
			t.Fatalf("open collection: %v", err)
		}

		// Defer the background publisher during Insert so u1 rotates into
		// indexedFlushUnits at S0 (0 overlay roots) and completes its 0 -> 1
		// async overlay publish deterministically while UpdateBatch is paused
		// inside its planning callback at S0.
		col.writeDomain.nativeVectorActiveMu.Lock()
		col.writeDomain.nativeVectorAsyncAdmissionHeld = true
		col.writeDomain.nativeVectorActiveMu.Unlock()

		docV0 := []byte(`{"city":"hnl","payload":"` + strings.Repeat("x", 512) + `"}`)
		_, insertErr := col.Insert([]byte("u1"), docV0)
		col.writeDomain.nativeVectorActiveMu.Lock()
		col.writeDomain.nativeVectorAsyncAdmissionHeld = false
		col.writeDomain.nativeVectorActiveMu.Unlock()
		if insertErr != nil {
			t.Fatalf("insert u1: %v", insertErr)
		}

		docV1 := []byte(`{"city":"sea","payload":"` + strings.Repeat("y", 512) + `"}`)
		var publishFirstOverlay sync.Once
		if _, _, err := col.UpdateBatchIfNoSecondaryUniqueIndexChanges([]UpdateBatchItem{{
			DocumentID: []byte("u1"),
			Update: func(current []byte) ([]byte, bool, error) {
				if !bytes.Equal(current, docV0) {
					t.Errorf("update callback current=%q want %q", current, docV0)
				}
				publishFirstOverlay.Do(func() {
					assertOverlayCount(t, d, collectionPrimaryRootName("users"), 0)
					assertOverlayCount(t, d, collectionSecondaryRootName("users", "city"), 0)
					col.startDeferredIndexedAsyncFlush()
					col.writeDomain.waitIndexedAsyncFlush()
					if asyncErr := col.writeDomain.consumeIndexedAsyncFlushError(); asyncErr != nil {
						t.Errorf("first async overlay publish: %v", asyncErr)
					}
					assertOverlayCount(t, d, collectionPrimaryRootName("users"), 1)
					assertOverlayCount(t, d, collectionSecondaryRootName("users", "city"), 1)
				})
				return docV1, true, nil
			},
		}}); err != nil {
			t.Fatalf("update u1: %v", err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("flush overlays: %v", err)
		}

		got, err := col.Get([]byte("u1"))
		if err != nil {
			t.Fatalf("get u1 before close: %v", err)
		}
		if !bytes.Equal(got, docV1) {
			t.Fatalf("u1 before close=%q want %q", got, docV1)
		}
		assertIndexIDs(t, col, "city", "sea", "u1")
		assertIndexIDs(t, col, "city", "hnl")

		if err := d.Close(); err != nil {
			t.Fatalf("close db: %v", err)
		}
		closed = true

		reopenedDB, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen db: %v", err)
		}
		defer func() { _ = reopenedDB.Close() }()
		reopenedCol, err := NewCollectionManager(reopenedDB).OpenCollection("users")
		if err != nil {
			t.Fatalf("reopen collection: %v", err)
		}
		gotReopened, err := reopenedCol.Get([]byte("u1"))
		if err != nil {
			t.Fatalf("get u1 after reopen: %v", err)
		}
		if !bytes.Equal(gotReopened, docV1) {
			t.Fatalf("u1 after reopen=%q want %q", gotReopened, docV1)
		}
		assertIndexIDs(t, reopenedCol, "city", "sea", "u1")
		assertIndexIDs(t, reopenedCol, "city", "hnl")
	})

	t.Run("primary_only_payload_update", func(t *testing.T) {
		dir := t.TempDir()
		d, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		closed := false
		defer func() {
			if !closed {
				_ = d.Close()
			}
		}()

		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "users",
			Options: CollectionOptions{
				BufferedIndexedOverlayRoots:      true,
				BufferedIndexedWriteMaxDocuments: 3,
			},
			Indexes: []IndexDefinition{
				{Name: "city", Field: "city", ValueType: IndexValueString},
			},
		}); err != nil {
			t.Fatalf("create collection: %v", err)
		}
		col, err := mgr.OpenCollection("users")
		if err != nil {
			t.Fatalf("open collection: %v", err)
		}

		col.writeDomain.nativeVectorActiveMu.Lock()
		col.writeDomain.nativeVectorAsyncAdmissionHeld = true
		col.writeDomain.nativeVectorActiveMu.Unlock()

		docU1V0 := []byte(`{"city":"hnl","payload":"u1-v0"}`)
		docU2V0 := []byte(`{"city":"sfo","payload":"u2-v0"}`)
		docU3V0 := []byte(`{"city":"lax","payload":"u3-v0"}`)
		_, insertErr := col.InsertBatch(
			[][]byte{[]byte("u1"), []byte("u2"), []byte("u3")},
			[][]byte{docU1V0, docU2V0, docU3V0},
		)
		col.writeDomain.nativeVectorActiveMu.Lock()
		col.writeDomain.nativeVectorAsyncAdmissionHeld = false
		col.writeDomain.nativeVectorActiveMu.Unlock()
		if insertErr != nil {
			t.Fatalf("insert batch: %v", insertErr)
		}

		docU1V1 := []byte(`{"city":"hnl","payload":"u1-v1"}`)
		var publishFirstOverlay sync.Once
		if _, _, err := col.UpdateBatchIfNoSecondaryUniqueIndexChanges([]UpdateBatchItem{{
			DocumentID: []byte("u1"),
			Update: func(current []byte) ([]byte, bool, error) {
				if !bytes.Equal(current, docU1V0) {
					t.Errorf("update u1 callback current=%q want %q", current, docU1V0)
				}
				publishFirstOverlay.Do(func() {
					assertOverlayCount(t, d, collectionPrimaryRootName("users"), 0)
					assertOverlayCount(t, d, collectionSecondaryRootName("users", "city"), 0)
					col.startDeferredIndexedAsyncFlush()
					col.writeDomain.waitIndexedAsyncFlush()
					if asyncErr := col.writeDomain.consumeIndexedAsyncFlushError(); asyncErr != nil {
						t.Errorf("first async overlay publish: %v", asyncErr)
					}
					assertOverlayCount(t, d, collectionPrimaryRootName("users"), 1)
					assertOverlayCount(t, d, collectionSecondaryRootName("users", "city"), 1)
				})
				return docU1V1, true, nil
			},
		}}); err != nil {
			t.Fatalf("update u1 primary-only payload: %v", err)
		}

		// Stage a second non-flushing primary-only update while domain.count > 0
		// (!wasEmpty) so stageDirectPrimaryOverlayLocked also exercises live
		// domain catalog preservation before Flush.
		docU2V1 := []byte(`{"city":"sfo","payload":"u2-v1"}`)
		if _, _, err := col.UpdateBatchIfNoSecondaryUniqueIndexChanges([]UpdateBatchItem{{
			DocumentID: []byte("u2"),
			Update: func(current []byte) ([]byte, bool, error) {
				if !bytes.Equal(current, docU2V0) {
					t.Errorf("update u2 callback current=%q want %q", current, docU2V0)
				}
				return docU2V1, true, nil
			},
		}}); err != nil {
			t.Fatalf("update u2 primary-only payload: %v", err)
		}

		if err := col.Flush(); err != nil {
			t.Fatalf("flush overlays: %v", err)
		}

		for _, wantDoc := range []struct {
			id   string
			city string
			body []byte
		}{
			{id: "u1", city: "hnl", body: docU1V1},
			{id: "u2", city: "sfo", body: docU2V1},
			{id: "u3", city: "lax", body: docU3V0},
		} {
			got, err := col.Get([]byte(wantDoc.id))
			if err != nil {
				t.Fatalf("get %s before close: %v", wantDoc.id, err)
			}
			if !bytes.Equal(got, wantDoc.body) {
				t.Fatalf("%s before close=%q want %q", wantDoc.id, got, wantDoc.body)
			}
			assertIndexIDs(t, col, "city", wantDoc.city, wantDoc.id)
		}

		if err := d.Close(); err != nil {
			t.Fatalf("close db: %v", err)
		}
		closed = true

		reopenedDB, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen db: %v", err)
		}
		defer func() { _ = reopenedDB.Close() }()
		reopenedCol, err := NewCollectionManager(reopenedDB).OpenCollection("users")
		if err != nil {
			t.Fatalf("reopen collection: %v", err)
		}
		for _, wantDoc := range []struct {
			id   string
			city string
			body []byte
		}{
			{id: "u1", city: "hnl", body: docU1V1},
			{id: "u2", city: "sfo", body: docU2V1},
			{id: "u3", city: "lax", body: docU3V0},
		} {
			got, err := reopenedCol.Get([]byte(wantDoc.id))
			if err != nil {
				t.Fatalf("get %s after reopen: %v", wantDoc.id, err)
			}
			if !bytes.Equal(got, wantDoc.body) {
				t.Fatalf("%s after reopen=%q want %q", wantDoc.id, got, wantDoc.body)
			}
			assertIndexIDs(t, reopenedCol, "city", wantDoc.city, wantDoc.id)
		}
	})
}
