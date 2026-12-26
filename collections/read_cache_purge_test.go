package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
)

const (
	colStatOuterLeafBackingBytes      = "treedb.process.read_path.outer_leaf.cache.backing_bytes"
	colStatVlogGroupedRetainedBytes   = "treedb.vlog.grouped_frame_cache.retained_bytes"
	colStatCachedGroupedRetainedBytes = "treedb.cache.vlog_grouped_frame_cache.retained_bytes"
)

func colPurgeTestOptions(dir string) treedb.Options {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
	opts.IndexOuterLeavesInValueLog = true
	opts.LeafPageReadCacheEntries = 256
	opts.FlushThreshold = 64 << 20
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.ValueLog.PointerThreshold = 256
	opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
	opts.ValueLog.BlockCodec = treedb.ValueLogBlockSnappy
	opts.ValueLog.GroupedFrameCacheEntries = 64
	opts.ValueLog.GroupedFrameCacheMaxBytes = 16 << 20
	return opts
}

func colPurgeMustStatUint64(t *testing.T, stats map[string]string, key string) uint64 {
	t.Helper()
	raw, ok := stats[key]
	if !ok {
		t.Fatalf("missing stat key %q", key)
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		t.Fatalf("parse stat %q=%q: %v", key, raw, err)
	}
	return v
}

func colPurgeDocID(i int) []byte {
	return []byte(fmt.Sprintf("doc-%06d", i))
}

func colPurgeDocPayload(i int) []byte {
	body := strings.Repeat("compressible-collection-json-payload-", 64) // >2 KiB
	return []byte(fmt.Sprintf(`{"_id":"doc-%06d","group":"g-%02d","payload":%q}`, i, i%8, body))
}

func TestCollectionManagerPurgeReadCaches(t *testing.T) {
	var nilMgr *CollectionManager
	if nilMgr.HasRetainedReadCaches() {
		t.Fatal("nil *CollectionManager reported HasRetainedReadCaches() == true")
	}
	nilMgr.PurgeReadCaches()

	t.Run("OpenBackendWithCachedLeafLog_LegacyDB", func(t *testing.T) {
		dir := t.TempDir()
		opts := colPurgeTestOptions(dir)
		backend, cleanup, statsFn, err := treedb.OpenBackendWithCachedLeafLogStats(opts)
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLogStats: %v", err)
		}
		backendClosed := false
		defer func() {
			if !backendClosed {
				_ = cleanup()
			}
		}()

		mgr := NewCollectionManager(backend)
		mgrClosed := false
		defer func() {
			if !mgrClosed {
				_ = mgr.Close()
			}
		}()
		if mgr.db == nil || mgr.nativeJSON != nil {
			t.Fatalf("expected legacy CollectionManager (m.db != nil && m.nativeJSON == nil), got db=%v nativeJSON=%v", mgr.db != nil, mgr.nativeJSON != nil)
		}

		verifyCollectionManagerPurgeLifecycle(t, mgr, backend.Checkpoint, statsFn)

		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close: %v", err)
		}
		mgrClosed = true
		if mgr.HasRetainedReadCaches() {
			t.Fatal("closed CollectionManager reported HasRetainedReadCaches() == true")
		}
		mgr.PurgeReadCaches()

		if err := cleanup(); err != nil {
			t.Fatalf("cleanup: %v", err)
		}
		backendClosed = true
	})

	t.Run("Open_NativeSemanticBackend", func(t *testing.T) {
		dir := t.TempDir()
		opts := colPurgeTestOptions(dir)
		opts.MemtableMode = "cow_btree"
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		ownerClosed := false
		defer func() {
			if !ownerClosed {
				_ = owner.Close()
			}
		}()

		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(backend)
		mgrClosed := false
		defer func() {
			if !mgrClosed {
				_ = mgr.Close()
			}
		}()
		if mgr.db != nil || mgr.nativeJSON == nil || mgr.nativeJSON.db != backend {
			t.Fatalf("expected native semantic CollectionManager (m.db == nil && m.nativeJSON != nil), got db=%v nativeJSON=%v", mgr.db != nil, mgr.nativeJSON != nil)
		}

		verifyCollectionManagerPurgeLifecycle(t, mgr, owner.Checkpoint, owner.Stats)

		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close: %v", err)
		}
		mgrClosed = true
		if mgr.HasRetainedReadCaches() {
			t.Fatal("closed native CollectionManager reported HasRetainedReadCaches() == true")
		}
		mgr.PurgeReadCaches()

		if err := owner.Close(); err != nil {
			t.Fatalf("owner.Close: %v", err)
		}
		ownerClosed = true
	})
}

func verifyCollectionManagerPurgeLifecycle(
	t *testing.T,
	mgr *CollectionManager,
	checkpointFn func() error,
	statsFn func() map[string]string,
) {
	t.Helper()

	meta := &CollectionMeta{
		Name: "docs",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
		},
		Indexes: []IndexDefinition{
			{Name: "group_idx", Field: "group", ValueType: IndexValueString},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const numDocs = 200
	for i := 0; i < numDocs; i++ {
		if _, err := col.Insert(colPurgeDocID(i), colPurgeDocPayload(i)); err != nil {
			t.Fatalf("Insert(%d): %v", i, err)
		}
	}
	if err := mgr.FlushAll(); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}
	if err := checkpointFn(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	warmDocs := func() {
		t.Helper()
		for pass := 0; pass < 2; pass++ {
			for i := 0; i < numDocs; i++ {
				got, err := col.Get(colPurgeDocID(i))
				if err != nil {
					t.Fatalf("col.Get(%d) pass %d: %v", i, pass, err)
				}
				if want := colPurgeDocPayload(i); !bytes.Equal(got, want) {
					t.Fatalf("col.Get(%d) pass %d mismatch", i, pass)
				}
			}
		}
	}
	warmDocs()

	if !mgr.HasRetainedReadCaches() {
		t.Fatal("expected mgr.HasRetainedReadCaches() == true after warming reads")
	}
	before := statsFn()
	for _, key := range []string{
		colStatOuterLeafBackingBytes,
		colStatVlogGroupedRetainedBytes,
		colStatCachedGroupedRetainedBytes,
	} {
		if v := colPurgeMustStatUint64(t, before, key); v == 0 {
			t.Fatalf("expected %s > 0 after warming collection reads, got 0", key)
		}
	}

	mgr.PurgeReadCaches()
	if mgr.HasRetainedReadCaches() {
		t.Fatal("expected mgr.HasRetainedReadCaches() == false after PurgeReadCaches()")
	}
	after := statsFn()
	for _, key := range []string{
		colStatOuterLeafBackingBytes,
		colStatVlogGroupedRetainedBytes,
		colStatCachedGroupedRetainedBytes,
	} {
		if got := after[key]; got != "0" {
			t.Fatalf("expected %s == \"0\" after mgr.PurgeReadCaches(), got %q", key, got)
		}
	}

	if allocs := testing.AllocsPerRun(50, func() {
		if mgr.HasRetainedReadCaches() {
			t.Fatal("expected mgr.HasRetainedReadCaches() == false when empty")
		}
		mgr.PurgeReadCaches()
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/op on empty *CollectionManager HasRetainedReadCaches/PurgeReadCaches, got %v", allocs)
	}

	warmDocs()
	if !mgr.HasRetainedReadCaches() {
		t.Fatal("expected mgr.HasRetainedReadCaches() == true after re-warming collection reads")
	}
}

func colPurgeOpenShreddedTCACollection(t *testing.T, mgr *CollectionManager, name string) (*Collection, []ColumnMetadataAggSpec) {
	t.Helper()
	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_`+`store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"typed_column_section_compression": "zstd",
			"columns": [
				{"name": "Metric", "path": "Metric", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name, Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection(%s): %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", name, err)
	}
	const numParts = 3
	const rowsPerPart = 32
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("p%02d-r%04d", p, i))
			val := p*100 + i
			dt := fmt.Sprintf("2025-01-%02d", 1+((p*7+i)%28))
			docs[i] = []byte(fmt.Sprintf(`{"Metric":%d,"EventDate":%q}`, val, dt))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%s, part %d): %v", name, p, err)
		}
	}
	specs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "Metric"},
		{Op: ColumnMetadataAggMin, Column: "EventDate"},
		{Op: ColumnMetadataAggMax, Column: "EventDate"},
	}
	return col, specs
}

func colPurgeGlobalPoolCountForRootForTest(rootDir string) (mmapEntries int, hdrEntries int) {
	if rootDir == "" {
		return 0, 0
	}
	cleanRoot := filepath.Clean(rootDir)
	globalColumnAssetMmapPool.mu.Lock()
	for _, entry := range globalColumnAssetMmapPool.entries {
		if entry.rootDir == cleanRoot {
			mmapEntries++
		}
	}
	globalColumnAssetMmapPool.mu.Unlock()

	globalColumnPartHeaderCache.mu.Lock()
	for k := range globalColumnPartHeaderCache.entries {
		if k.rootDir == cleanRoot {
			hdrEntries++
		}
	}
	globalColumnPartHeaderCache.mu.Unlock()
	return mmapEntries, hdrEntries
}

func TestCollectionManagerPurgeReadCaches_ReclaimsTCAMmapAndPartHeaderCache(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("mmap pooling requires unix platform")
	}
	ctx := context.Background()

	// Empty in-memory / zero-Dir backend DB is a safe no-op.
	emptyMgr := &CollectionManager{db: &backenddb.DB{}}
	if emptyMgr.HasRetainedReadCaches() {
		t.Fatal("expected unbacked zero-Dir CollectionManager HasRetainedReadCaches() == false")
	}
	emptyMgr.PurgeReadCaches()

	backendA, cleanupA, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog(A): %v", err)
	}
	rootA := backendA.ColumnAssetRootDir()
	mgrA := NewCollectionManager(backendA)
	defer func() {
		_ = globalColumnAssetMmapPool.InvalidateRoot(rootA)
		_ = mgrA.Close()
		_ = backendA.Close()
		_ = cleanupA()
	}()

	backendB, cleanupB, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog(B): %v", err)
	}
	rootB := backendB.ColumnAssetRootDir()
	mgrB := NewCollectionManager(backendB)
	defer func() {
		_ = globalColumnAssetMmapPool.InvalidateRoot(rootB)
		_ = mgrB.Close()
		_ = backendB.Close()
		_ = cleanupB()
	}()

	colA, specsA := colPurgeOpenShreddedTCACollection(t, mgrA, "tca_purge_a")
	colB, specsB := colPurgeOpenShreddedTCACollection(t, mgrB, "tca_purge_b")

	resA1, err := colA.QueryColumnMetadataAggregates(ctx, specsA)
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(A): %v", err)
	}
	if _, err := colB.QueryColumnMetadataAggregates(ctx, specsB); err != nil {
		t.Fatalf("QueryColumnMetadataAggregates(B): %v", err)
	}

	mmapsA, hdrsA := colPurgeGlobalPoolCountForRootForTest(rootA)
	mmapsB, hdrsB := colPurgeGlobalPoolCountForRootForTest(rootB)
	if mmapsA == 0 || hdrsA == 0 || mmapsB == 0 || hdrsB == 0 {
		t.Fatalf("expected warm mmap + part-header entries for both roots: A=(%d,%d) B=(%d,%d)", mmapsA, hdrsA, mmapsB, hdrsB)
	}

	// Purge ONLY the backend leaf/vlog caches on A so ONLY .tca mmap + part-header
	// caches remain retained for mgrA. HasRetainedReadCaches() must still report true!
	backendA.PurgeReadCaches()
	if backendA.HasRetainedReadCaches() {
		t.Fatal("expected backendA.HasRetainedReadCaches() == false after backendA.PurgeReadCaches()")
	}
	if !mgrA.HasRetainedReadCaches() {
		t.Fatal("expected mgrA.HasRetainedReadCaches() == true while .tca mmap/part-header entries are retained")
	}

	poolBefore := globalColumnAssetMmapPool.stats()
	hdrBefore := globalColumnPartHeaderCache.stats()

	mgrA.PurgeReadCaches()

	poolAfter := globalColumnAssetMmapPool.stats()
	hdrAfter := globalColumnPartHeaderCache.stats()
	t.Logf("PurgeReadCaches globalColumnAssetMmapPool.stats(): before=%+v after=%+v (partHeaderCache before=%+v after=%+v)", poolBefore, poolAfter, hdrBefore, hdrAfter)

	if mgrA.HasRetainedReadCaches() {
		t.Fatal("expected mgrA.HasRetainedReadCaches() == false after mgrA.PurgeReadCaches()")
	}
	mmapsAAfter, hdrsAAfter := colPurgeGlobalPoolCountForRootForTest(rootA)
	if mmapsAAfter != 0 || hdrsAAfter != 0 {
		t.Fatalf("expected 0 retained mmap/part-header entries for rootA after PurgeReadCaches, got (%d,%d)", mmapsAAfter, hdrsAAfter)
	}
	if poolAfter.Munmaps < poolBefore.Munmaps+uint64(mmapsA) || poolAfter.Invalidations < poolBefore.Invalidations+uint64(mmapsA) {
		t.Fatalf("expected >= %d munmaps/invalidations on PurgeReadCaches: before=%+v after=%+v", mmapsA, poolBefore, poolAfter)
	}
	if poolAfter.LiveMappings > poolBefore.LiveMappings-int64(mmapsA) || poolAfter.MappedBytes >= poolBefore.MappedBytes {
		t.Fatalf("expected LiveMappings and MappedBytes to drop after PurgeReadCaches: before=%+v after=%+v", poolBefore, poolAfter)
	}
	if hdrAfter.Invalidations < hdrBefore.Invalidations+uint64(hdrsA) {
		t.Fatalf("expected >= %d part-header invalidations on PurgeReadCaches: before=%+v after=%+v", hdrsA, hdrBefore, hdrAfter)
	}

	// Sibling rootB must remain completely untouched!
	mmapsBAfter, hdrsBAfter := colPurgeGlobalPoolCountForRootForTest(rootB)
	if mmapsBAfter != mmapsB || hdrsBAfter != hdrsB || !mgrB.HasRetainedReadCaches() {
		t.Fatalf("PurgeReadCaches on mgrA disturbed sibling mgrB: before=(%d,%d) after=(%d,%d) hasRetained=%v",
			mmapsB, hdrsB, mmapsBAfter, hdrsBAfter, mgrB.HasRetainedReadCaches())
	}

	// Empty HasRetainedReadCaches + PurgeReadCaches must remain 0 allocs/op.
	if allocs := testing.AllocsPerRun(50, func() {
		if mgrA.HasRetainedReadCaches() {
			t.Fatal("expected mgrA.HasRetainedReadCaches() == false when empty")
		}
		mgrA.PurgeReadCaches()
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/op on empty CollectionManager HasRetainedReadCaches/PurgeReadCaches, got %v", allocs)
	}

	// Subsequent queries must transparently re-warm .tca mmap + part-header caches.
	resA2, err := colA.QueryColumnMetadataAggregates(ctx, specsA)
	if err != nil {
		t.Fatalf("re-warm QueryColumnMetadataAggregates(A): %v", err)
	}
	if len(resA2.Values) != len(resA1.Values) {
		t.Fatalf("re-warm values len=%d want %d", len(resA2.Values), len(resA1.Values))
	}
	for i := range resA1.Values {
		if resA2.Values[i] != resA1.Values[i] {
			t.Fatalf("re-warm value[%d]=%+v want %+v", i, resA2.Values[i], resA1.Values[i])
		}
	}
	if !mgrA.HasRetainedReadCaches() {
		t.Fatal("expected mgrA.HasRetainedReadCaches() == true after re-warming .tca reads")
	}
	mmapsARewarm, hdrsARewarm := colPurgeGlobalPoolCountForRootForTest(rootA)
	if mmapsARewarm == 0 || hdrsARewarm == 0 {
		t.Fatalf("expected warm mmap + part-header entries for rootA after re-warm query, got (%d,%d)", mmapsARewarm, hdrsARewarm)
	}
}

func TestCollectionManagerClose_InvalidatesTCAMmapRoot(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("mmap pooling requires unix platform")
	}
	ctx := context.Background()

	t.Run("LegacyDB", func(t *testing.T) {
		backend, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		rootDir := backend.ColumnAssetRootDir()
		defer func() {
			_ = globalColumnAssetMmapPool.InvalidateRoot(rootDir)
			_ = backend.Close()
			_ = cleanup()
		}()

		mgr := NewCollectionManager(backend)
		col, specs := colPurgeOpenShreddedTCACollection(t, mgr, "tca_close_legacy")
		if _, err := col.QueryColumnMetadataAggregates(ctx, specs); err != nil {
			t.Fatalf("QueryColumnMetadataAggregates: %v", err)
		}
		mmapsBefore, hdrsBefore := colPurgeGlobalPoolCountForRootForTest(rootDir)
		if mmapsBefore == 0 || hdrsBefore == 0 {
			t.Fatalf("expected warm mmap + part-header entries before Close, got (%d,%d)", mmapsBefore, hdrsBefore)
		}
		poolBefore := globalColumnAssetMmapPool.stats()
		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close: %v", err)
		}
		poolAfter := globalColumnAssetMmapPool.stats()
		mmapsAfter, hdrsAfter := colPurgeGlobalPoolCountForRootForTest(rootDir)
		if mmapsAfter != 0 || hdrsAfter != 0 {
			t.Fatalf("expected 0 retained mmap/part-header entries after mgr.Close(), got (%d,%d)", mmapsAfter, hdrsAfter)
		}
		if poolAfter.Munmaps < poolBefore.Munmaps+uint64(mmapsBefore) || poolAfter.Invalidations < poolBefore.Invalidations+uint64(mmapsBefore) {
			t.Fatalf("expected Close() to invalidate+munmap root mappings: before=%+v after=%+v", poolBefore, poolAfter)
		}
	})

	t.Run("NativeSemanticBackend", func(t *testing.T) {
		dir := t.TempDir()
		opts := colPurgeTestOptions(dir)
		opts.MemtableMode = "cow_btree"
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			_ = owner.Close()
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		rootDir := backend.ColumnAssetRootDir()
		defer func() {
			_ = globalColumnAssetMmapPool.InvalidateRoot(rootDir)
			_ = owner.Close()
		}()

		mgr := NewCollectionManager(backend)
		img := i2MmapPoolBuildPartImage(t, 1, 500, "native_close")
		ref, segPath := i2MmapPoolCreateSegment(t, rootDir, "native_close_ns", 1, img.Bytes)
		lease, err := globalColumnAssetMmapPool.acquire(rootDir, ref.Namespace, ref.FileID, segPath)
		if err != nil {
			t.Fatalf("acquire native root segment: %v", err)
		}
		if err := lease.Release(); err != nil {
			t.Fatalf("release native root segment: %v", err)
		}
		if _, _, err := lookupOrParseColumnPartMetadataSummaryInCache(globalColumnPartHeaderCache, rootDir, ref, img.Bytes, true); err != nil {
			t.Fatalf("populate part-header cache for native root: %v", err)
		}

		// Verify native semantic manager sees retained .tca caches even when backend leaf/vlog caches are empty.
		owner.PurgeReadCaches()
		if !mgr.HasRetainedReadCaches() {
			t.Fatal("expected native semantic CollectionManager HasRetainedReadCaches() == true while .tca caches are warm")
		}

		mmapsBefore, hdrsBefore := colPurgeGlobalPoolCountForRootForTest(rootDir)
		if mmapsBefore == 0 || hdrsBefore == 0 {
			t.Fatalf("expected warm mmap + part-header entries before Close, got (%d,%d)", mmapsBefore, hdrsBefore)
		}
		poolBefore := globalColumnAssetMmapPool.stats()
		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close: %v", err)
		}
		poolAfter := globalColumnAssetMmapPool.stats()
		mmapsAfter, hdrsAfter := colPurgeGlobalPoolCountForRootForTest(rootDir)
		if mmapsAfter != 0 || hdrsAfter != 0 {
			t.Fatalf("expected 0 retained mmap/part-header entries after native mgr.Close(), got (%d,%d)", mmapsAfter, hdrsAfter)
		}
		if poolAfter.Munmaps < poolBefore.Munmaps+uint64(mmapsBefore) || poolAfter.Invalidations < poolBefore.Invalidations+uint64(mmapsBefore) {
			t.Fatalf("expected native Close() to invalidate+munmap root mappings: before=%+v after=%+v", poolBefore, poolAfter)
		}
	})
}
