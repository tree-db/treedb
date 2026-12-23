package collections

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "treedb.dev"
)

func openOverlayCompactionTestCollection(t *testing.T) *Collection {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileFast, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.MaxWALBytes = -1
	opts.ValueLog.PointerThreshold = 1
	opts.ValueLog.ForcePointers = true
	db, closeDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("OpenBackend: %v", err)
	}
	t.Cleanup(func() { _ = closeDB() })

	mgr := NewCollectionManager(db)
	t.Cleanup(func() { _ = mgr.Close() })
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "users",
		Options: CollectionOptions{
			BufferedIndexedOverlayRoots:      true,
			DisableBufferedIndexedAsyncFlush: true,
			BufferedIndexedWriteMaxDocuments: 1,
			BufferedIndexedWriteMaxRootRuns:  1,
		},
		Indexes: []IndexDefinition{
			{Name: "city", Field: "city", ValueType: IndexValueString},
			{Name: "email", Field: "email", ValueType: IndexValueString, Unique: true},
		},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("users")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("u1"), []byte(`{"email":"ada@example.com","city":"hnl"}`)); err != nil {
		t.Fatalf("Insert u1: %v", err)
	}
	if _, _, err := col.UpdateBatchIfNoSecondaryUniqueIndexChanges([]UpdateBatchItem{{
		DocumentID: []byte("u1"),
		Update: func([]byte) ([]byte, bool, error) {
			return []byte(`{"email":"ada@example.com","city":"sea"}`), true, nil
		},
	}}); err != nil {
		t.Fatalf("Update u1: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush overlays: %v", err)
	}
	return col
}

func TestCompactRootOverlaysReleasesLocksDuringMaterialize(t *testing.T) {
	col := openOverlayCompactionTestCollection(t)

	entered := make(chan struct{})
	release := make(chan struct{})
	var closeOnce sync.Once
	restore := setRootOverlayCompactionDuringMaterializeTestHook(func() error {
		closeOnce.Do(func() { close(entered) })
		<-release
		return nil
	})
	defer restore()

	done := make(chan error, 1)
	go func() {
		_, err := col.CompactRootOverlays(context.Background())
		done <- err
	}()

	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for CompactRootOverlays to enter unlocked materialize phase")
	}

	coord := col.collectionSchemaCoordinator()
	if !coord.schemaMu.TryRLock() {
		close(release)
		t.Fatal("coord.schemaMu write lock is still held during CompactRootOverlays materialization")
	}
	coord.schemaMu.RUnlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, _, err := col.UpdateContext(ctx, []byte("u1"), func([]byte) ([]byte, bool, error) {
		return []byte(`{"email":"ada@example.com","city":"pdx"}`), true, nil
	}); err != nil {
		close(release)
		t.Fatalf("UpdateContext blocked or failed during CompactRootOverlays materialization: %v", err)
	}

	close(release)
	select {
	case err := <-done:
		if err != nil && !strings.Contains(err.Error(), "concurrent") && !isRetriableCollectionMutationError(err) {
			t.Fatalf("CompactRootOverlays unexpected error after concurrent update: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for CompactRootOverlays to exit")
	}

	doc, err := col.Get([]byte("u1"))
	if err != nil {
		t.Fatalf("Get u1: %v", err)
	}
	if !bytes.Contains(doc, []byte(`"pdx"`)) {
		t.Fatalf("concurrent update lost after CompactRootOverlays: got %s", doc)
	}
}

func TestCompactRootOverlaysFailsClosedOnConcurrentOverlayFlush(t *testing.T) {
	col := openOverlayCompactionTestCollection(t)

	entered := make(chan struct{})
	release := make(chan struct{})
	var closeOnce sync.Once
	restore := setRootOverlayCompactionDuringMaterializeTestHook(func() error {
		closeOnce.Do(func() { close(entered) })
		<-release
		return nil
	})
	defer restore()

	done := make(chan error, 1)
	go func() {
		_, err := col.CompactRootOverlays(context.Background())
		done <- err
	}()

	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for CompactRootOverlays materialize phase")
	}

	if _, err := col.Insert([]byte("u2"), []byte(`{"email":"grace@example.com","city":"nyc"}`)); err != nil {
		close(release)
		t.Fatalf("concurrent Insert u2: %v", err)
	}
	if err := col.Flush(); err != nil {
		close(release)
		t.Fatalf("concurrent Flush u2: %v", err)
	}
	close(release)

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected CompactRootOverlays to fail closed after concurrent overlay flush")
		}
		if !strings.Contains(err.Error(), "concurrent") && !isRetriableCollectionMutationError(err) {
			t.Fatalf("CompactRootOverlays error=%v, want concurrent modification error", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for CompactRootOverlays to fail closed")
	}

	if _, err := col.Get([]byte("u2")); err != nil {
		t.Fatalf("concurrently flushed u2 missing after failed compaction: err=%v", err)
	}
	if res, err := col.CompactRootOverlays(context.Background()); err != nil || res.OverlayRoots == 0 {
		t.Fatalf("retry CompactRootOverlays: res=%+v err=%v", res, err)
	}
	if _, err := col.Get([]byte("u2")); err != nil {
		t.Fatalf("u2 missing after retry compaction: err=%v", err)
	}
}
