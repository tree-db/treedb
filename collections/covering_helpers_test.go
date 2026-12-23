package collections

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
)

func openColumnManifestCountTestDB(t testing.TB, dir string) (*backenddb.DB, *CollectionManager, *Collection) {
	t.Helper()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	mgr := NewCollectionManager(d)
	_, err = mgr.CreateCollection(&CollectionMeta{
		Name: "manifest_count_col",
		Options: CollectionOptions{
			PrimaryLayout: PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:             true,
				OmitPrimaryKeyIndex: true,
				RetainedPayload:     ColumnRetainedPayloadNone,
				Columns: []ColumnStoreColumn{
					{Name: "ServiceName", Path: "ServiceName", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "Timestamp", Path: "Timestamp", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("manifest_count_col")
	if err != nil {
		_ = d.Close()
		t.Fatalf("OpenCollection: %v", err)
	}
	return d, mgr, col
}

func insertManifestCountRows(t testing.TB, col *Collection, start, count int) {
	t.Helper()
	ids := make([][]byte, count)
	docs := make([][]byte, count)
	for i := 0; i < count; i++ {
		idx := start + i
		ids[i] = []byte(fmt.Sprintf("r%06d", idx))
		docs[i] = []byte(fmt.Sprintf(`{"ServiceName":"svc-%d","Timestamp":%d}`, idx%4, idx))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch(%d,%d): %v", start, count, err)
	}
}

func TestColumnManifestRowUpperBound_CachesAndInvalidates(t *testing.T) {
	dir := t.TempDir()
	d, mgr, col := openColumnManifestCountTestDB(t, dir)
	closed := false
	defer func() {
		if !closed {
			_ = d.Close()
		}
	}()

	ctx := context.Background()

	// Context cancellation is checked before reading.
	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := col.ColumnManifestRowUpperBound(cancelledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled ctx err=%v, want context.Canceled", err)
	}

	// Empty collection returns 0.
	got, err := col.ColumnManifestRowUpperBound(ctx)
	if err != nil {
		t.Fatalf("empty ColumnManifestRowUpperBound: %v", err)
	}
	if got != 0 {
		t.Fatalf("empty ColumnManifestRowUpperBound=%d, want 0", got)
	}

	// Insert batch 1 (5 rows).
	insertManifestCountRows(t, col, 0, 5)
	got, err = col.ColumnManifestRowUpperBound(ctx)
	if err != nil {
		t.Fatalf("after insert 5: %v", err)
	}
	if got != 5 {
		t.Fatalf("after insert 5 got=%d, want 5", got)
	}

	// Repeated reads at the same snapshot should avoid reloading the catalog via JSON decode.
	var catalogLoads atomic.Int64
	restore := setTestCollectionCatalogLoadHookForTest(func(fc collectionCatalogLoadFaultContext) error {
		if fc.Stage == collectionCatalogLoadFaultMeta {
			catalogLoads.Add(1)
		}
		return nil
	})
	for i := 0; i < 8; i++ {
		got, err = col.ColumnManifestRowUpperBound(ctx)
		if err != nil {
			restore()
			t.Fatalf("cached read %d: %v", i, err)
		}
		if got != 5 {
			restore()
			t.Fatalf("cached read %d got=%d, want 5", i, got)
		}
	}
	restore()
	if loads := catalogLoads.Load(); loads != 0 {
		t.Fatalf("expected 0 catalog meta loads on repeated reads, got %d", loads)
	}

	// Verify MVCC snapshot isolation across concurrent old snapshot + new commit.
	oldSnap := d.AcquireSnapshot()
	if oldSnap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = oldSnap.Close() }()
	oldCatalog, err := col.catalogForSnapshot(oldSnap)
	if err != nil {
		t.Fatalf("old catalogForSnapshot: %v", err)
	}
	oldRootName := collectionColumnManifestRootName(oldCatalog.meta.Name)
	oldRootID := oldCatalog.rootID(oldRootName)

	// Commit batch 2 (3 more rows -> 8 total).
	insertManifestCountRows(t, col, 5, 3)

	// New commit is immediately visible.
	got, err = col.ColumnManifestRowUpperBound(ctx)
	if err != nil {
		t.Fatalf("after insert +3: %v", err)
	}
	if got != 8 {
		t.Fatalf("after insert +3 got=%d, want 8", got)
	}

	// Old snapshot still sees 5 rows.
	oldRows, err := countColumnManifestRootRows(oldSnap, oldRootID)
	if err != nil {
		t.Fatalf("old snapshot countColumnManifestRootRows: %v", err)
	}
	if oldRows != 5 {
		t.Fatalf("old snapshot rows=%d, want 5", oldRows)
	}

	// Subsequent call on live DB still sees 8 rows.
	got, err = col.ColumnManifestRowUpperBound(ctx)
	if err != nil {
		t.Fatalf("after old snapshot read: %v", err)
	}
	if got != 8 {
		t.Fatalf("after old snapshot read got=%d, want 8", got)
	}

	// Close DB -> returns ErrClosed.
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true
	if _, err := col.ColumnManifestRowUpperBound(ctx); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("closed DB err=%v, want backenddb.ErrClosed", err)
	}

	// Reopen DB -> count is preserved.
	d2, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("reopen backenddb.Open: %v", err)
	}
	defer func() { _ = d2.Close() }()
	mgr2 := NewCollectionManager(d2)
	col2, err := mgr2.OpenCollection("manifest_count_col")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	got, err = col2.ColumnManifestRowUpperBound(ctx)
	if err != nil {
		t.Fatalf("after reopen: %v", err)
	}
	if got != 8 {
		t.Fatalf("after reopen got=%d, want 8", got)
	}
	_ = mgr
}

func TestColumnManifestRowUpperBound_InsertDeleteCompactTruncate(t *testing.T) {
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	_, err = mgr.CreateCollection(&CollectionMeta{
		Name: "manifest_mut_col",
		Options: CollectionOptions{
			PrimaryLayout: PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "ServiceName", Path: "ServiceName", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "Timestamp", Path: "Timestamp", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("manifest_mut_col")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	ctx := context.Background()
	insertManifestCountRows(t, col, 0, 10)
	got, err := col.ColumnManifestRowUpperBound(ctx)
	if err != nil {
		t.Fatalf("after insert 10: %v", err)
	}
	if got < 10 {
		t.Fatalf("after insert 10 got=%d, want >=10", got)
	}

	if err := col.Delete([]byte("r000000")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	gotAfterDel, err := col.ColumnManifestRowUpperBound(ctx)
	if err != nil {
		t.Fatalf("after delete: %v", err)
	}
	if gotAfterDel < 9 {
		t.Fatalf("after delete got=%d, want >=9", gotAfterDel)
	}

	if _, err := col.CompactStorage(ctx, CompactStorageOptions{}); err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}
	gotAfterCompact, err := col.ColumnManifestRowUpperBound(ctx)
	if err != nil {
		t.Fatalf("after compact: %v", err)
	}
	if gotAfterCompact < 9 {
		t.Fatalf("after compact got=%d, want >=9", gotAfterCompact)
	}

	// Simulate SQL TRUNCATE via drop + recreate.
	if _, err := mgr.DropCollection("manifest_mut_col"); err != nil {
		t.Fatalf("DropCollection: %v", err)
	}
	if _, err := col.ColumnManifestRowUpperBound(ctx); !errors.Is(err, backenddb.ErrClosed) && !errors.Is(err, errCollectionNotFound) {
		t.Fatalf("dropped collection err=%v, want ErrClosed or errCollectionNotFound", err)
	}
	_, err = mgr.CreateCollection(&CollectionMeta{
		Name: "manifest_mut_col",
		Options: CollectionOptions{
			PrimaryLayout: PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "ServiceName", Path: "ServiceName", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "Timestamp", Path: "Timestamp", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("recreate CreateCollection: %v", err)
	}
	col, err = mgr.OpenCollection("manifest_mut_col")
	if err != nil {
		t.Fatalf("recreate OpenCollection: %v", err)
	}
	gotAfterTrunc, err := col.ColumnManifestRowUpperBound(ctx)
	if err != nil {
		t.Fatalf("after recreate: %v", err)
	}
	if gotAfterTrunc != 0 {
		t.Fatalf("after recreate got=%d, want 0", gotAfterTrunc)
	}

	insertManifestCountRows(t, col, 100, 4)
	gotAfterReinsert, err := col.ColumnManifestRowUpperBound(ctx)
	if err != nil {
		t.Fatalf("after reinsert 4: %v", err)
	}
	if gotAfterReinsert != 4 {
		t.Fatalf("after reinsert 4 got=%d, want 4", gotAfterReinsert)
	}
}

func TestColumnManifestRowUpperBound_RejectsStaleCommitIdentity(t *testing.T) {
	dir := t.TempDir()
	d, _, col := openColumnManifestCountTestDB(t, dir)
	defer func() { _ = d.Close() }()

	insertManifestCountRows(t, col, 0, 7)

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	state, ok := snap.StateToken()
	if !ok || state.SystemRootPageID == 0 {
		t.Fatalf("StateToken ok=%v systemRoot=%d, want valid non-zero state token", ok, state.SystemRootPageID)
	}
	catalog, err := col.catalogForSnapshot(snap)
	if err != nil {
		t.Fatalf("catalogForSnapshot: %v", err)
	}
	rootName := collectionColumnManifestRootName(catalog.meta.Name)
	baseRoot := catalog.rootID(rootName)
	if baseRoot == 0 {
		t.Fatal("expected non-zero manifest baseRoot")
	}

	// Simulate a recycled baseRoot page ID on the same pager with a stale commitSeq.
	col.manifestRowBoundCache.Store(&cachedColumnManifestRowBound{
		pager:            snap.Pager(),
		systemRoot:       state.SystemRootPageID,
		commitSeq:        state.CommitSeq + 1,
		manifestRootName: rootName,
		baseRoot:         baseRoot,
		rows:             999999,
	})
	got, err := col.countColumnManifestRootRowsCached(snap, rootName, baseRoot)
	if err != nil {
		t.Fatalf("countColumnManifestRootRowsCached (stale commitSeq): %v", err)
	}
	if got != 7 {
		t.Fatalf("stale commitSeq hit cache: got=%d, want 7", got)
	}
	if cached := col.manifestRowBoundCache.Load(); cached == nil || cached.commitSeq != state.CommitSeq || cached.rows != 7 {
		t.Fatalf("cache not refreshed for current commitSeq: %+v", cached)
	}

	// Same check for a stale systemRoot with matching commitSeq and baseRoot.
	col.manifestRowBoundCache.Store(&cachedColumnManifestRowBound{
		pager:            snap.Pager(),
		systemRoot:       state.SystemRootPageID + 1,
		commitSeq:        state.CommitSeq,
		manifestRootName: rootName,
		baseRoot:         baseRoot,
		rows:             888888,
	})
	got, err = col.countColumnManifestRootRowsCached(snap, rootName, baseRoot)
	if err != nil {
		t.Fatalf("countColumnManifestRootRowsCached (stale systemRoot): %v", err)
	}
	if got != 7 {
		t.Fatalf("stale systemRoot hit cache: got=%d, want 7", got)
	}
}

func BenchmarkColumnManifestRowUpperBound(b *testing.B) {
	dir := b.TempDir()
	d, _, col := openColumnManifestCountTestDB(b, dir)
	defer func() { _ = d.Close() }()

	// Populate multiple parts so manifest row counting does non-trivial work if uncached.
	for batch := 0; batch < 10; batch++ {
		insertManifestCountRows(b, col, batch*100, 100)
	}

	ctx := context.Background()
	if got, err := col.ColumnManifestRowUpperBound(ctx); err != nil || got != 1000 {
		b.Fatalf("warmup ColumnManifestRowUpperBound=(%d, %v), want (1000, nil)", got, err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, err := col.ColumnManifestRowUpperBound(ctx)
		if err != nil {
			b.Fatalf("ColumnManifestRowUpperBound: %v", err)
		}
		if got != 1000 {
			b.Fatalf("ColumnManifestRowUpperBound=%d, want 1000", got)
		}
	}
}
