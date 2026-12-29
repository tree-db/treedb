package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/typedcolumn"
)

func i2MmapPoolCreateSegment(t *testing.T, rootDir, namespace string, fileID uint32, payload []byte) (ColumnAssetRef, string) {
	t.Helper()
	ns, err := columnAssetManagerNamespaceForRoot(rootDir, namespace)
	if err != nil {
		t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	if err := ensureColumnAssetManagerNamespace(ns); err != nil {
		t.Fatalf("ensureColumnAssetManagerNamespace: %v", err)
	}
	segPath := filepath.Join(ns.SegmentDir, columnAssetSegmentFileName(fileID))
	if err := os.WriteFile(segPath, payload, 0o600); err != nil {
		t.Fatalf("write segment %s: %v", segPath, err)
	}
	ref := ColumnAssetRef{
		Kind:       ColumnAssetKindTCS1TypedColumnPart,
		Namespace:  namespace,
		Generation: uint64(fileID),
		PartID:     uint64(fileID),
		FileID:     fileID,
		Offset:     0,
		Length:     int64(len(payload)),
		Checksum:   page.Checksum(payload),
	}
	return ref, segPath
}

func i2MmapPoolBuildPartImage(t *testing.T, partID uint64, baseVal int64, tag string) typedcolumn.ColumnPartImage {
	t.Helper()
	const rows = 16
	ids := make([]int64, rows)
	metrics := make([]int64, rows)
	codes := make([]int64, rows)
	for i := 0; i < rows; i++ {
		ids[i] = int64(i + 1)
		metrics[i] = baseVal + int64(i*10)
		codes[i] = int64(i % 2)
	}
	part, err := typedcolumn.BuildColumnPart(partID, typedcolumn.Options{
		Columns: []typedcolumn.ColumnDefinition{
			{Name: "id", Type: typedcolumn.ColumnTypeInt64},
			{Name: "metric", Type: typedcolumn.ColumnTypeInt64},
			{Name: "tag", Type: typedcolumn.ColumnTypeLowCardinalityCode, Encoding: typedcolumn.EncodingLowCardinalityUint32},
		},
		LogicalPrimaryKey: typedcolumn.LogicalPrimaryKey{Columns: []string{"id"}},
	}, typedcolumn.Batch{
		Columns: map[string][]int64{
			"id":     ids,
			"metric": metrics,
			"tag":    codes,
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPart: %v", err)
	}
	img, err := typedcolumn.BuildColumnPartImage(part, typedcolumn.ColumnPartImageOptions{
		Dictionaries: map[string]map[string]int64{
			"tag": {tag + "_a": 0, tag + "_z": 1},
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	return img
}

func i2MmapPoolPlatformSupportsMmap() bool {
	switch runtime.GOOS {
	case "darwin", "linux", "freebsd", "netbsd", "openbsd":
		return true
	default:
		return false
	}
}

func TestColumnAssetMmapPoolConcurrentReadersAndCloseCleanup(t *testing.T) {
	root := backenddb.ColumnAssetRootDirPath(t.TempDir())
	const namespace = "i2_concurrent_ns"
	const numSegments = 6

	refs := make([]ColumnAssetRef, numSegments)
	payloads := make([][]byte, numSegments)
	for i := 0; i < numSegments; i++ {
		p := bytes.Repeat([]byte{byte('A' + i)}, 8192+i*128)
		payloads[i] = p
		refs[i], _ = i2MmapPoolCreateSegment(t, root, namespace, uint32(i+1), p)
	}

	headerCache := newColumnPartHeaderCache(64)
	pool := newColumnAssetMmapSegmentPoolWithHeaderCache(32, 64<<20, headerCache)

	const workers = 12
	const itersPerWorker = 40
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for iter := 0; iter < itersPerWorker; iter++ {
				rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(root, namespace, ColumnAssetReadIntegrityCachedVerify)
				if err != nil {
					errCh <- err
					return
				}
				rc.returnViews = true
				rc.mmapPool = pool

				idx := (workerID + iter) % numSegments
				raw, err := rc.read(refs[idx], nil)
				if err != nil {
					_ = rc.close()
					errCh <- err
					return
				}
				if !bytes.Equal(raw, payloads[idx]) {
					_ = rc.close()
					errCh <- fmt.Errorf("payload mismatch for segment %d", idx)
					return
				}
				if err := rc.close(); err != nil {
					errCh <- err
					return
				}
				ls := rc.lifecycleStats()
				if ls.FileOpens != ls.FileCloses {
					errCh <- fmt.Errorf("asymmetric opens=%d closes=%d", ls.FileOpens, ls.FileCloses)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent reader failed: %v", err)
	}

	st := pool.stats()
	if st.ActiveRefs != 0 {
		t.Fatalf("ActiveRefs=%d want 0 after all readers closed", st.ActiveRefs)
	}
	if st.OSOpens != st.OSCloses {
		t.Fatalf("leaked FDs: OSOpens=%d OSCloses=%d", st.OSOpens, st.OSCloses)
	}
	if i2MmapPoolPlatformSupportsMmap() {
		if st.Hits == 0 {
			t.Fatalf("expected pool hits > 0, got %+v", st)
		}
		if st.ActiveEntries != numSegments {
			t.Fatalf("ActiveEntries=%d want %d", st.ActiveEntries, numSegments)
		}
		if st.Mmaps > uint64(numSegments+workers) {
			t.Fatalf("excessive mmaps=%d for %d segments (stats=%+v)", st.Mmaps, numSegments, st)
		}
	}

	if err := pool.Close(); err != nil {
		t.Fatalf("pool.Close: %v", err)
	}
	closed := pool.stats()
	if closed.ActiveEntries != 0 || closed.ActiveRefs != 0 || closed.LiveMappings != 0 || closed.MappedBytes != 0 {
		t.Fatalf("pool not cleanly empty after Close: %+v", closed)
	}
	if closed.Mmaps != closed.Munmaps {
		t.Fatalf("leaked mmaps after Close: Mmaps=%d Munmaps=%d", closed.Mmaps, closed.Munmaps)
	}
	if closed.OSOpens != closed.OSCloses {
		t.Fatalf("leaked FDs after Close: OSOpens=%d OSCloses=%d", closed.OSOpens, closed.OSCloses)
	}
	ns, err := columnAssetManagerNamespaceForRoot(root, namespace)
	if err != nil {
		t.Fatalf("namespace: %v", err)
	}
	seg0Path := filepath.Join(ns.SegmentDir, columnAssetSegmentFileName(refs[0].FileID))
	if _, err := pool.acquire(root, namespace, refs[0].FileID, seg0Path); !errors.Is(err, errColumnAssetMmapPoolClosed) {
		t.Fatalf("acquire after Close err=%v want %v", err, errColumnAssetMmapPoolClosed)
	}
}

func TestColumnAssetMmapPoolLRUEvictionAndActiveLeaseSafety(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("mmap pooling requires unix platform")
	}
	root := backenddb.ColumnAssetRootDirPath(t.TempDir())
	const namespace = "i2_lru_ns"

	refs := make([]ColumnAssetRef, 4)
	paths := make([]string, 4)
	payloads := make([][]byte, 4)
	for i := 0; i < 4; i++ {
		payloads[i] = bytes.Repeat([]byte{byte('1' + i)}, 4096)
		refs[i], paths[i] = i2MmapPoolCreateSegment(t, root, namespace, uint32(i+1), payloads[i])
	}

	// Pool capacity = 2 entries.
	pool := newColumnAssetMmapSegmentPool(2, 64<<20)
	defer func() {
		if err := pool.Close(); err != nil {
			t.Fatalf("pool.Close: %v", err)
		}
		st := pool.stats()
		if st.LiveMappings != 0 || st.ActiveRefs != 0 || st.Mmaps != st.Munmaps || st.OSOpens != st.OSCloses {
			t.Fatalf("resource leak after Close: %+v", st)
		}
	}()

	// Acquire seg 0 and keep its lease held while seg 1 and seg 2 are loaded.
	lease0, err := pool.acquire(root, namespace, refs[0].FileID, paths[0])
	if err != nil {
		t.Fatalf("acquire seg 0: %v", err)
	}
	lease1, err := pool.acquire(root, namespace, refs[1].FileID, paths[1])
	if err != nil {
		t.Fatalf("acquire seg 1: %v", err)
	}
	// Release seg 1 so it becomes the preferred unreferenced LRU victim.
	if err := lease1.Release(); err != nil {
		t.Fatalf("release seg 1: %v", err)
	}

	// Loading seg 2 should evict unreferenced seg 1, NOT actively referenced seg 0.
	lease2, err := pool.acquire(root, namespace, refs[2].FileID, paths[2])
	if err != nil {
		t.Fatalf("acquire seg 2: %v", err)
	}
	st := pool.stats()
	if st.ActiveEntries != 2 || st.Evictions != 1 || st.Munmaps != 1 {
		t.Fatalf("expected seg 1 evicted+unmapped, got %+v", st)
	}

	// Now both seg 0 and seg 2 are actively referenced. Loading seg 3 must
	// retire seg 0 (LRU) without unmapping it while lease0 is still active!
	lease3, err := pool.acquire(root, namespace, refs[3].FileID, paths[3])
	if err != nil {
		t.Fatalf("acquire seg 3: %v", err)
	}
	st = pool.stats()
	if st.ActiveEntries != 2 || st.Evictions != 2 || st.LiveMappings != 3 || st.Munmaps != 1 {
		t.Fatalf("expected deferred unmap for active retired seg 0, got %+v", st)
	}

	// Bytes from retired-but-active lease0 must still be readable and intact!
	if !bytes.Equal(lease0.bytes(), payloads[0]) {
		t.Fatalf("retired active lease0 bytes corrupted")
	}

	// Releasing lease0 must immediately unmap it.
	if err := lease0.Release(); err != nil {
		t.Fatalf("release lease0: %v", err)
	}
	st = pool.stats()
	if st.LiveMappings != 2 || st.Munmaps != 2 || st.ActiveRefs != 2 {
		t.Fatalf("expected seg 0 unmapped on final release, got %+v", st)
	}

	if err := lease2.Release(); err != nil {
		t.Fatalf("release lease2: %v", err)
	}
	if err := lease3.Release(); err != nil {
		t.Fatalf("release lease3: %v", err)
	}
}

func TestColumnAssetMmapPoolUnlinkGCInvalidationAndReplacementSafety(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("mmap pooling requires unix platform")
	}
	resetColumnAssetVerifiedChecksumCacheForTest(t)
	root := backenddb.ColumnAssetRootDirPath(t.TempDir())
	const namespace = "i2_gc_ns"

	payload1 := bytes.Repeat([]byte("segment-v1-"), 512)
	ref1, path1 := i2MmapPoolCreateSegment(t, root, namespace, 1, payload1)

	headerCache := newColumnPartHeaderCache(32)
	pool := newColumnAssetMmapSegmentPoolWithHeaderCache(16, 64<<20, headerCache)
	defer func() {
		if err := pool.Close(); err != nil {
			t.Fatalf("pool.Close: %v", err)
		}
		st := pool.stats()
		if st.LiveMappings != 0 || st.ActiveRefs != 0 || st.Mmaps != st.Munmaps || st.OSOpens != st.OSCloses {
			t.Fatalf("resource leak after Close: %+v", st)
		}
	}()

	// Warm the pool and verified checksum cache.
	rc1, err := newColumnPhysicalAssetReadCacheWithIntegrity(root, namespace, ColumnAssetReadIntegrityCachedVerify)
	if err != nil {
		t.Fatalf("new read cache 1: %v", err)
	}
	rc1.returnViews = true
	rc1.mmapPool = pool
	got1, err := rc1.read(ref1, nil)
	if err != nil {
		_ = rc1.close()
		t.Fatalf("read 1: %v", err)
	}
	if !bytes.Equal(got1, payload1) {
		_ = rc1.close()
		t.Fatalf("payload mismatch on warm read")
	}
	if err := rc1.close(); err != nil {
		t.Fatalf("close rc1: %v", err)
	}

	// Simulate GC unlinking the segment while cached in the pool.
	if err := os.Remove(path1); err != nil {
		t.Fatalf("remove segment: %v", err)
	}
	rc2, err := newColumnPhysicalAssetReadCacheWithIntegrity(root, namespace, ColumnAssetReadIntegrityCachedVerify)
	if err != nil {
		t.Fatalf("new read cache 2: %v", err)
	}
	rc2.returnViews = true
	rc2.mmapPool = pool
	if _, err := rc2.read(ref1, nil); !os.IsNotExist(err) {
		_ = rc2.close()
		t.Fatalf("expected os.ErrNotExist after unlink, got %v", err)
	}
	_ = rc2.close()

	st := pool.stats()
	if st.ActiveEntries != 0 || st.LiveMappings != 0 || st.Invalidations == 0 {
		t.Fatalf("expected unlinked segment evicted+unmapped, got %+v", st)
	}

	// Recreate segment with same FileID and length but corrupted bytes + future mtime.
	corrupt := bytes.Clone(payload1)
	corrupt[0] ^= 0xff
	if err := os.WriteFile(path1, corrupt, 0o600); err != nil {
		t.Fatalf("recreate segment: %v", err)
	}
	future := time.Now().Add(2 * time.Hour).Round(0)
	if err := os.Chtimes(path1, future, future); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}

	rc3, err := newColumnPhysicalAssetReadCacheWithIntegrity(root, namespace, ColumnAssetReadIntegrityCachedVerify)
	if err != nil {
		t.Fatalf("new read cache 3: %v", err)
	}
	rc3.returnViews = true
	rc3.mmapPool = pool
	if _, err := rc3.read(ref1, nil); err == nil || !strings.Contains(err.Error(), "checksum") {
		_ = rc3.close()
		t.Fatalf("expected checksum failure on recreated corrupt segment, got %v", err)
	}
	_ = rc3.close()

	// Explicit InvalidateSegment while a lease is active defers unmap until Release.
	payload2 := bytes.Repeat([]byte("segment-v2-"), 512)
	ref2, path2 := i2MmapPoolCreateSegment(t, root, namespace, 2, payload2)
	lease2, err := pool.acquire(root, namespace, ref2.FileID, path2)
	if err != nil {
		t.Fatalf("acquire seg 2: %v", err)
	}
	if err := pool.InvalidateSegment(path2); err != nil {
		t.Fatalf("InvalidateSegment: %v", err)
	}
	if !bytes.Equal(lease2.bytes(), payload2) {
		t.Fatalf("active lease2 corrupted after InvalidateSegment")
	}
	if err := lease2.Release(); err != nil {
		t.Fatalf("release lease2: %v", err)
	}
	if err := pool.InvalidateNamespace(root, namespace); err != nil {
		t.Fatalf("InvalidateNamespace: %v", err)
	}
	if st := pool.stats(); st.ActiveEntries != 0 || st.LiveMappings != 0 {
		t.Fatalf("expected 0 entries/mappings after namespace invalidation, got %+v", st)
	}
}

func TestColumnPartHeaderCacheReuseBoundsAndInvalidation(t *testing.T) {
	root := backenddb.ColumnAssetRootDirPath(t.TempDir())
	const namespace = "i2_header_cache_ns"
	cache := newColumnPartHeaderCache(2)

	imgs := []typedcolumn.ColumnPartImage{
		i2MmapPoolBuildPartImage(t, 1, 100, "alpha"),
		i2MmapPoolBuildPartImage(t, 2, 200, "beta"),
		i2MmapPoolBuildPartImage(t, 3, 300, "gamma"),
	}
	refs := make([]ColumnAssetRef, len(imgs))
	for i, img := range imgs {
		refs[i] = ColumnAssetRef{
			Kind:       ColumnAssetKindTCS1TypedColumnPart,
			Namespace:  namespace,
			Generation: uint64(i + 1),
			PartID:     uint64(i + 1),
			FileID:     uint32(i + 1),
			Offset:     0,
			Length:     int64(len(img.Bytes)),
			Checksum:   page.Checksum(img.Bytes),
		}
	}

	// First parse misses, populates header + stats.
	sum1, hit, err := lookupOrParseColumnPartMetadataSummaryInCache(cache, root, refs[0], imgs[0].Bytes, true)
	if err != nil || hit {
		t.Fatalf("first summary lookup hit=%v err=%v", hit, err)
	}
	if sum1.Rows != 16 || !sum1.HasIntStats || sum1.IntStats["metric"].Min != 100 {
		t.Fatalf("unexpected summary 1: %+v", sum1)
	}

	// Cached header entry must NEVER retain the raw/mmap byte slice.
	key0, ok := columnPartHeaderCacheKeyForRef(root, refs[0])
	if !ok {
		t.Fatalf("expected valid cache key")
	}
	snap0, ok := cache.get(key0)
	if !ok || snap0.imageHeader.Bytes != nil {
		t.Fatalf("cached header retained Bytes slice (ok=%v len=%d)", ok, len(snap0.imageHeader.Bytes))
	}

	// Second parse hits cache and returns identical summary.
	sum1Again, hit, err := lookupOrParseColumnPartMetadataSummaryInCache(cache, root, refs[0], imgs[0].Bytes, true)
	if err != nil || !hit {
		t.Fatalf("second summary lookup hit=%v err=%v", hit, err)
	}
	if sum1Again.Rows != sum1.Rows || sum1Again.IntStats["metric"].Max != sum1.IntStats["metric"].Max {
		t.Fatalf("cached summary mismatch: got %+v want %+v", sum1Again, sum1)
	}

	// Header lookup also hits and re-attaches caller's raw slice.
	hdr0, hit, err := lookupOrParseColumnPartImageInCache(cache, root, refs[0], imgs[0].Bytes)
	if err != nil || !hit || len(hdr0.Bytes) != len(imgs[0].Bytes) {
		t.Fatalf("header cache hit=%v len=%d err=%v", hit, len(hdr0.Bytes), err)
	}

	// Fill past maxEntries=2 to verify LRU eviction.
	if _, _, err := lookupOrParseColumnPartMetadataSummaryInCache(cache, root, refs[1], imgs[1].Bytes, true); err != nil {
		t.Fatalf("summary 2: %v", err)
	}
	if _, _, err := lookupOrParseColumnPartMetadataSummaryInCache(cache, root, refs[2], imgs[2].Bytes, true); err != nil {
		t.Fatalf("summary 3: %v", err)
	}
	if st := cache.stats(); st.ActiveEntries != 2 || st.Evictions != 1 {
		t.Fatalf("unexpected cache LRU stats: %+v", st)
	}

	// Invalidate segment 2 and verify removal.
	cache.invalidateSegment(root, namespace, refs[1].FileID)
	if st := cache.stats(); st.ActiveEntries != 1 || st.Invalidations != 1 {
		t.Fatalf("unexpected cache invalidation stats: %+v", st)
	}

	// Concurrent readers + invalidations under -race.
	var wg sync.WaitGroup
	var raceErr atomic.Value
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				idx := (id + i) % len(imgs)
				if _, _, err := lookupOrParseColumnPartMetadataSummaryInCache(cache, root, refs[idx], imgs[idx].Bytes, true); err != nil {
					raceErr.Store(err)
					return
				}
				if i%10 == 0 {
					cache.invalidateSegment(root, namespace, refs[idx].FileID)
				}
			}
		}(g)
	}
	wg.Wait()
	if v := raceErr.Load(); v != nil {
		t.Fatalf("concurrent header cache error: %v", v)
	}
}

func TestQueryColumnMetadataAggregatesWarmPersistentPoolAndPartCache(t *testing.T) {
	ctx := context.Background()
	mgr, closeDB := openColumnZoneMetaTestManager(t)
	defer closeDB()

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
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "i2_meta_agg", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("i2_meta_agg")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const numParts = 4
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
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	specs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "Metric"},
		{Op: ColumnMetadataAggMin, Column: "Metric"},
		{Op: ColumnMetadataAggMax, Column: "Metric"},
		{Op: ColumnMetadataAggMin, Column: "EventDate"},
		{Op: ColumnMetadataAggMax, Column: "EventDate"},
	}

	// Cold run populates the persistent mmap pool, verified checksum cache,
	// part-header/stats cache, and string min/max cache.
	coldRes, err := col.QueryColumnMetadataAggregates(ctx, specs)
	if err != nil {
		t.Fatalf("cold QueryColumnMetadataAggregates: %v", err)
	}
	if coldRes.RowsExamined != numParts*rowsPerPart {
		t.Fatalf("cold RowsExamined=%d want %d", coldRes.RowsExamined, numParts*rowsPerPart)
	}

	poolBefore := globalColumnAssetMmapPool.stats()
	hdrBefore := globalColumnPartHeaderCache.stats()

	// Warm run must hit the persistent pool + part-header cache + string min/max cache
	// with zero additional os.Open / mmap calls!
	warmRes, err := col.QueryColumnMetadataAggregates(ctx, specs)
	if err != nil {
		t.Fatalf("warm QueryColumnMetadataAggregates: %v", err)
	}
	poolAfter := globalColumnAssetMmapPool.stats()
	hdrAfter := globalColumnPartHeaderCache.stats()

	if len(warmRes.Values) != len(coldRes.Values) {
		t.Fatalf("warm values len=%d want %d", len(warmRes.Values), len(coldRes.Values))
	}
	for i := range coldRes.Values {
		if warmRes.Values[i] != coldRes.Values[i] {
			t.Fatalf("spec[%d] warm=%+v want %+v", i, warmRes.Values[i], coldRes.Values[i])
		}
	}
	if i2MmapPoolPlatformSupportsMmap() {
		if poolAfter.OSOpens != poolBefore.OSOpens || poolAfter.Mmaps != poolBefore.Mmaps {
			t.Fatalf("warm query thrashing mmap pool: before=%+v after=%+v", poolBefore, poolAfter)
		}
		if poolAfter.Hits <= poolBefore.Hits {
			t.Fatalf("expected persistent pool hits to increase: before=%+v after=%+v", poolBefore, poolAfter)
		}
		if hdrAfter.Hits <= hdrBefore.Hits {
			t.Fatalf("expected part-header cache hits to increase: before=%+v after=%+v", hdrBefore, hdrAfter)
		}
	}

	// Clean up this test's root from the global pool so temp dir teardown is tidy.
	if mgr.db != nil {
		if err := globalColumnAssetMmapPool.InvalidateRoot(mgr.db.ColumnAssetRootDir()); err != nil {
			t.Fatalf("InvalidateRoot: %v", err)
		}
	}
}

func TestColumnAssetMmapPoolCachedVerifyRefreshesIdentityOnSameReader(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("mmap pooling requires unix platform")
	}
	resetColumnAssetVerifiedChecksumCacheForTest(t)
	root := backenddb.ColumnAssetRootDirPath(t.TempDir())
	const namespace = "i2_same_reader_refresh_ns"

	payload := bytes.Repeat([]byte("cached-verify-pooled-same-reader-"), 256)
	ref, segPath := i2MmapPoolCreateSegment(t, root, namespace, 1, payload)

	pool := newColumnAssetMmapSegmentPool(8, 64<<20)
	defer func() {
		if err := pool.Close(); err != nil {
			t.Fatalf("pool.Close: %v", err)
		}
		st := pool.stats()
		if st.LiveMappings != 0 || st.ActiveRefs != 0 || st.Mmaps != st.Munmaps || st.OSOpens != st.OSCloses {
			t.Fatalf("resource leak after Close: %+v", st)
		}
	}()

	rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(root, namespace, ColumnAssetReadIntegrityCachedVerify)
	if err != nil {
		t.Fatalf("new read cache: %v", err)
	}
	defer func() {
		if err := rc.close(); err != nil {
			t.Fatalf("read cache close: %v", err)
		}
	}()
	rc.returnViews = true
	rc.mmapPool = pool

	raw, err := rc.read(ref, nil)
	if err != nil {
		t.Fatalf("first read: %v", err)
	}
	if !bytes.Equal(raw, payload) {
		t.Fatalf("first read payload mismatch")
	}

	// Corrupt a byte in-place and bump mtime while rc still holds the pooled reader.
	f, err := os.OpenFile(segPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open for corrupt: %v", err)
	}
	var b [1]byte
	if _, err := f.ReadAt(b[:], 0); err != nil {
		_ = f.Close()
		t.Fatalf("read byte: %v", err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b[:], 0); err != nil {
		_ = f.Close()
		t.Fatalf("write corrupt byte: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close corrupt file: %v", err)
	}
	changedModTime := time.Now().Add(2 * time.Hour).Round(0)
	if err := os.Chtimes(segPath, changedModTime, changedModTime); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}

	// Second read on the SAME non-prepared readCache must refresh identity and fail closed!
	if _, err := rc.read(ref, nil); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("same-reader pooled cached-verify read after corruption err=%v want checksum failure", err)
	}
}

func TestColumnAssetGCUnmapsCachedTCASegmentAndDefersActiveLease(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("mmap pooling requires unix platform")
	}
	requireColumnAssetExactDestructiveGCTest(t)

	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	rootDir := d.ColumnAssetRootDir()
	defer func() {
		_ = globalColumnAssetMmapPool.InvalidateRoot(rootDir)
		_ = d.Close()
	}()
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.InsertBatch([][]byte{[]byte("e1"), []byte("e2")}, [][]byte{
		[]byte(`{"time_us":1,"kind":"like","did":"d1"}`),
		[]byte(`{"time_us":2,"kind":"post","did":"d2"}`),
	}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	liveRefs := columnManifestAssetRefsForCollectionM12A(t, d, col)
	if len(liveRefs) == 0 {
		t.Fatal("manifest refs empty, test requires live physical assets")
	}
	livePath, err := columnAssetSegmentPath(rootDir, liveRefs[0])
	if err != nil {
		t.Fatalf("live columnAssetSegmentPath: %v", err)
	}

	idleImg := i2MmapPoolBuildPartImage(t, 188, 1000, "gc_idle")
	activePayload := bytes.Repeat([]byte("active-gc-lease-payload-"), 256)
	candIdle := writeColumnAssetGCCandidateSegmentM15B(t, rootDir, col, 188, idleImg.Bytes)
	candActive := writeColumnAssetGCCandidateSegmentM15B(t, rootDir, col, 189, activePayload)
	candIdlePath, err := columnAssetSegmentPath(rootDir, candIdle)
	if err != nil {
		t.Fatalf("candIdle path: %v", err)
	}
	candActivePath, err := columnAssetSegmentPath(rootDir, candActive)
	if err != nil {
		t.Fatalf("candActive path: %v", err)
	}

	// Warm live segment (refs == 0), idle candidate segment (refs == 0 + part header cache),
	// and hold an active lease on candActive (refs == 1) across ColumnAssetGC.
	liveLease, err := globalColumnAssetMmapPool.acquire(rootDir, liveRefs[0].Namespace, liveRefs[0].FileID, livePath)
	if err != nil {
		t.Fatalf("acquire live segment: %v", err)
	}
	if err := liveLease.Release(); err != nil {
		t.Fatalf("release live segment: %v", err)
	}

	idleLease, err := globalColumnAssetMmapPool.acquire(rootDir, candIdle.Namespace, candIdle.FileID, candIdlePath)
	if err != nil {
		t.Fatalf("acquire candIdle: %v", err)
	}
	if err := idleLease.Release(); err != nil {
		t.Fatalf("release candIdle: %v", err)
	}
	candIdleTyped := candIdle
	candIdleTyped.Kind = ColumnAssetKindTCS1TypedColumnPart
	if _, _, err := lookupOrParseColumnPartMetadataSummaryInCache(globalColumnPartHeaderCache, rootDir, candIdleTyped, idleImg.Bytes, true); err != nil {
		t.Fatalf("populate part header cache for candIdle: %v", err)
	}
	idleHdrKey, ok := columnPartHeaderCacheKeyForRef(rootDir, candIdleTyped)
	if !ok {
		t.Fatal("expected valid part header cache key for candIdle")
	}
	if _, ok := globalColumnPartHeaderCache.get(idleHdrKey); !ok {
		t.Fatal("expected candIdle in globalColumnPartHeaderCache before GC")
	}

	activeLease, err := globalColumnAssetMmapPool.acquire(rootDir, candActive.Namespace, candActive.FileID, candActivePath)
	if err != nil {
		t.Fatalf("acquire candActive: %v", err)
	}
	defer func() { _ = activeLease.Release() }()

	beforeGC := globalColumnAssetMmapPool.stats()
	gcStats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		CandidateRefs: []ColumnAssetRef{candIdle, candActive},
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC: %v", err)
	}
	if gcStats.SegmentsDeleted != 2 {
		t.Fatalf("gcStats.SegmentsDeleted=%d want 2 (%+v)", gcStats.SegmentsDeleted, gcStats)
	}

	afterGC := globalColumnAssetMmapPool.stats()
	if afterGC.Invalidations < beforeGC.Invalidations+2 {
		t.Fatalf("expected >= 2 mmap pool invalidations on ColumnAssetGC: before=%+v after=%+v", beforeGC, afterGC)
	}
	if afterGC.Munmaps != beforeGC.Munmaps+1 {
		t.Fatalf("expected candIdle unmapped immediately and candActive deferred: before=%+v after=%+v", beforeGC, afterGC)
	}
	if afterGC.LiveMappings != beforeGC.LiveMappings-1 {
		t.Fatalf("LiveMappings after GC=%d want %d (before=%+v after=%+v)", afterGC.LiveMappings, beforeGC.LiveMappings-1, beforeGC, afterGC)
	}
	if afterGC.MappedBytes >= beforeGC.MappedBytes {
		t.Fatalf("expected MappedBytes to drop on ColumnAssetGC: before=%+v after=%+v", beforeGC, afterGC)
	}
	if _, ok := globalColumnPartHeaderCache.get(idleHdrKey); ok {
		t.Fatal("expected candIdle evicted from globalColumnPartHeaderCache on ColumnAssetGC")
	}

	// Active lease bytes must remain readable until Release()!
	if !bytes.Equal(activeLease.bytes(), activePayload) {
		t.Fatal("active reader lease corrupted after ColumnAssetGC unlink+invalidation")
	}
	if err := activeLease.Release(); err != nil {
		t.Fatalf("release activeLease: %v", err)
	}
	afterRelease := globalColumnAssetMmapPool.stats()
	t.Logf("ColumnAssetGC globalColumnAssetMmapPool.stats(): before=%+v afterGC=%+v afterActiveRelease=%+v", beforeGC, afterGC, afterRelease)
	if afterRelease.Munmaps != afterGC.Munmaps+1 || afterRelease.LiveMappings != afterGC.LiveMappings-1 {
		t.Fatalf("expected candActive unmapped upon final Release(): afterGC=%+v afterRelease=%+v", afterGC, afterRelease)
	}

	// Live segment must remain warm in globalColumnAssetMmapPool.
	beforeLiveHit := globalColumnAssetMmapPool.stats()
	liveAgain, err := globalColumnAssetMmapPool.acquire(rootDir, liveRefs[0].Namespace, liveRefs[0].FileID, livePath)
	if err != nil {
		t.Fatalf("re-acquire live segment: %v", err)
	}
	_ = liveAgain.Release()
	afterLiveHit := globalColumnAssetMmapPool.stats()
	if afterLiveHit.Hits != beforeLiveHit.Hits+1 || afterLiveHit.Mmaps != beforeLiveHit.Mmaps {
		t.Fatalf("expected warm hit on untouched live segment: before=%+v after=%+v", beforeLiveHit, afterLiveHit)
	}
}

func TestColumnAssetMmapPool_RollbackAndCleanupInvalidateCachedSegments(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("mmap pooling requires unix platform")
	}

	t.Run("rollbackStableAppend_truncate_and_remove", func(t *testing.T) {
		requireStandaloneColumnProductionAuthorityTest(t)
		root := backenddb.ColumnAssetRootDirPath(t.TempDir())
		defer func() { _ = globalColumnAssetMmapPool.InvalidateRoot(root) }()
		const namespace = "w16_rollback_ns"

		registry := rootpublication.NewIdentityPinRegistry()
		defer registry.Close()

		// 1. Truncate rollback (!a.created): existing 4096B segment extended to 6144B,
		// cached at 6144B in globalColumnAssetMmapPool, then rolled back to 4096B.
		fullPayload := bytes.Repeat([]byte("T"), 6144)
		refTrunc, pathTrunc := i2MmapPoolCreateSegment(t, root, namespace, 1, fullPayload)
		leaseTrunc, err := globalColumnAssetMmapPool.acquire(root, namespace, refTrunc.FileID, pathTrunc)
		if err != nil {
			t.Fatalf("acquire pathTrunc: %v", err)
		}
		if err := leaseTrunc.Release(); err != nil {
			t.Fatalf("release pathTrunc: %v", err)
		}

		parent1, err := rootpublication.OpenStableParent(filepath.Dir(pathTrunc))
		if err != nil {
			t.Fatalf("OpenStableParent: %v", err)
		}
		defer func() { _ = parent1.Close() }()
		child1, err := rootpublication.OpenStableChildFile(parent1, filepath.Base(pathTrunc), os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("OpenStableChildFile: %v", err)
		}
		defer func() { _ = child1.Close() }()

		beforeTrunc := globalColumnAssetMmapPool.stats()
		appTrunc := &columnPhysicalAssetSegmentAppender{
			assetPath:       pathTrunc,
			file:            child1,
			stableParent:    parent1,
			stableRegistry:  registry,
			stableChildName: filepath.Base(pathTrunc),
			appendStart:     4096,
			offset:          6144,
			created:         false,
		}
		complete, err := appTrunc.rollbackStableAppend()
		if err != nil || !complete {
			t.Fatalf("rollbackStableAppend(truncate): complete=%v err=%v", complete, err)
		}
		info, err := os.Stat(pathTrunc)
		if err != nil || info.Size() != 4096 {
			t.Fatalf("stat after rollback truncate: info=%v err=%v", info, err)
		}
		afterTrunc := globalColumnAssetMmapPool.stats()
		if afterTrunc.Invalidations != beforeTrunc.Invalidations+1 || afterTrunc.Munmaps != beforeTrunc.Munmaps+1 {
			t.Fatalf("expected rollbackStableAppend(truncate) to invalidate+munmap stale 6144B mapping: before=%+v after=%+v", beforeTrunc, afterTrunc)
		}

		// 2. Remove rollback (a.created): newly created 4096B segment cached, then rolled back & unlinked.
		refRem, pathRem := i2MmapPoolCreateSegment(t, root, namespace, 2, bytes.Repeat([]byte("R"), 4096))
		leaseRem, err := globalColumnAssetMmapPool.acquire(root, namespace, refRem.FileID, pathRem)
		if err != nil {
			t.Fatalf("acquire pathRem: %v", err)
		}
		if err := leaseRem.Release(); err != nil {
			t.Fatalf("release pathRem: %v", err)
		}

		parent2, err := rootpublication.OpenStableParent(filepath.Dir(pathRem))
		if err != nil {
			t.Fatalf("OpenStableParent 2: %v", err)
		}
		defer func() { _ = parent2.Close() }()
		child2, err := rootpublication.OpenStableChildFile(parent2, filepath.Base(pathRem), os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("OpenStableChildFile 2: %v", err)
		}
		defer func() { _ = child2.Close() }()

		beforeRem := globalColumnAssetMmapPool.stats()
		appRem := &columnPhysicalAssetSegmentAppender{
			assetPath:       pathRem,
			file:            child2,
			stableParent:    parent2,
			stableRegistry:  registry,
			stableChildName: filepath.Base(pathRem),
			appendStart:     0,
			offset:          4096,
			created:         true,
		}
		complete, err = appRem.rollbackStableAppend()
		if err != nil || !complete {
			t.Fatalf("rollbackStableAppend(remove): complete=%v err=%v", complete, err)
		}
		if _, err := os.Stat(pathRem); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected pathRem unlinked, stat err=%v", err)
		}
		afterRem := globalColumnAssetMmapPool.stats()
		if afterRem.Invalidations != beforeRem.Invalidations+1 || afterRem.Munmaps != beforeRem.Munmaps+1 {
			t.Fatalf("expected rollbackStableAppend(remove) to invalidate+munmap segment: before=%+v after=%+v", beforeRem, afterRem)
		}
	})

	t.Run("cleanupColumnPreparedAssets_truncate_and_remove", func(t *testing.T) {
		root := backenddb.ColumnAssetRootDirPath(t.TempDir())
		defer func() { _ = globalColumnAssetMmapPool.InvalidateRoot(root) }()
		const namespace = "w16_compaction_cleanup_ns"

		// 1. Truncate branch (Offset > 0).
		refTrunc, pathTrunc := i2MmapPoolCreateSegment(t, root, namespace, 1, bytes.Repeat([]byte("C"), 6144))
		leaseTrunc, err := globalColumnAssetMmapPool.acquire(root, namespace, refTrunc.FileID, pathTrunc)
		if err != nil {
			t.Fatalf("acquire pathTrunc: %v", err)
		}
		_ = leaseTrunc.Release()

		beforeTrunc := globalColumnAssetMmapPool.stats()
		if err := cleanupColumnPreparedAssets(root, []ColumnPreparedAsset{{
			Ref: ColumnAssetRef{Namespace: namespace, FileID: 1, Offset: 4096, Length: 2048},
		}}); err != nil {
			t.Fatalf("cleanupColumnPreparedAssets(truncate): %v", err)
		}
		if info, err := os.Stat(pathTrunc); err != nil || info.Size() != 4096 {
			t.Fatalf("expected truncated 4096B file, got info=%v err=%v", info, err)
		}
		afterTrunc := globalColumnAssetMmapPool.stats()
		if afterTrunc.Invalidations != beforeTrunc.Invalidations+1 || afterTrunc.Munmaps != beforeTrunc.Munmaps+1 {
			t.Fatalf("expected cleanupColumnPreparedAssets(truncate) to invalidate+munmap: before=%+v after=%+v", beforeTrunc, afterTrunc)
		}

		// 2. Remove branch (Offset == 0).
		refRem, pathRem := i2MmapPoolCreateSegment(t, root, namespace, 2, bytes.Repeat([]byte("D"), 4096))
		leaseRem, err := globalColumnAssetMmapPool.acquire(root, namespace, refRem.FileID, pathRem)
		if err != nil {
			t.Fatalf("acquire pathRem: %v", err)
		}
		_ = leaseRem.Release()

		beforeRem := globalColumnAssetMmapPool.stats()
		if err := cleanupColumnPreparedAssets(root, []ColumnPreparedAsset{{
			Ref: ColumnAssetRef{Namespace: namespace, FileID: 2, Offset: 0, Length: 4096},
		}}); err != nil {
			t.Fatalf("cleanupColumnPreparedAssets(remove): %v", err)
		}
		if _, err := os.Stat(pathRem); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected removed file, stat err=%v", err)
		}
		afterRem := globalColumnAssetMmapPool.stats()
		if afterRem.Invalidations != beforeRem.Invalidations+1 || afterRem.Munmaps != beforeRem.Munmaps+1 {
			t.Fatalf("expected cleanupColumnPreparedAssets(remove) to invalidate+munmap: before=%+v after=%+v", beforeRem, afterRem)
		}
	})

	t.Run("deleteUnpublishedRebuildOwnedSegment_unlink", func(t *testing.T) {
		requireStandaloneColumnProductionAuthorityTest(t)
		root := backenddb.ColumnAssetRootDirPath(t.TempDir())
		defer func() { _ = globalColumnAssetMmapPool.InvalidateRoot(root) }()
		const namespace = "w16_rebuild_cleanup_ns"

		registry := rootpublication.NewIdentityPinRegistry()
		defer registry.Close()

		ref, segPath := i2MmapPoolCreateSegment(t, root, namespace, 1, bytes.Repeat([]byte("V"), 4096))
		lease, err := globalColumnAssetMmapPool.acquire(root, namespace, ref.FileID, segPath)
		if err != nil {
			t.Fatalf("acquire segPath: %v", err)
		}
		_ = lease.Release()

		parent, err := os.Open(filepath.Dir(segPath))
		if err != nil {
			t.Fatalf("open parent: %v", err)
		}
		parentID, err := rootpublication.StableIdentityFromFile(parent)
		_ = parent.Close()
		if err != nil {
			t.Fatalf("parent StableIdentityFromFile: %v", err)
		}
		child, err := os.Open(segPath)
		if err != nil {
			t.Fatalf("open child: %v", err)
		}
		childID, err := rootpublication.StableIdentityFromFile(child)
		_ = child.Close()
		if err != nil {
			t.Fatalf("child StableIdentityFromFile: %v", err)
		}

		before := globalColumnAssetMmapPool.stats()
		err = deleteUnpublishedRebuildOwnedSegment(registry, unpublishedRebuildOwnedSegmentTarget{
			assetPath:      segPath,
			segmentDir:     filepath.Dir(segPath),
			fileName:       filepath.Base(segPath),
			parentIdentity: parentID,
			childIdentity:  childID,
			expectedSize:   4096,
		})
		if err != nil {
			t.Fatalf("deleteUnpublishedRebuildOwnedSegment: %v", err)
		}
		if _, err := os.Stat(segPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected segPath unlinked, stat err=%v", err)
		}
		after := globalColumnAssetMmapPool.stats()
		if after.Invalidations != before.Invalidations+1 || after.Munmaps != before.Munmaps+1 {
			t.Fatalf("expected deleteUnpublishedRebuildOwnedSegment to invalidate+munmap: before=%+v after=%+v", before, after)
		}
	})
}

func TestColumnAssetMmapPool_PurgeRootNonBlockingSkipsActiveRefsAndContendedLock(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("mmap pooling requires unix platform")
	}

	headerCache := newColumnPartHeaderCache(64)
	pool := newColumnAssetMmapSegmentPoolWithHeaderCache(32, 64<<20, headerCache)
	defer func() {
		if err := pool.Close(); err != nil {
			t.Fatalf("pool.Close: %v", err)
		}
		st := pool.stats()
		if st.LiveMappings != 0 || st.ActiveRefs != 0 || st.Mmaps != st.Munmaps || st.OSOpens != st.OSCloses {
			t.Fatalf("resource leak after Close: %+v", st)
		}
	}()

	rootA := backenddb.ColumnAssetRootDirPath(t.TempDir())
	rootB := backenddb.ColumnAssetRootDirPath(t.TempDir())
	rootC := backenddb.ColumnAssetRootDirPath(t.TempDir())
	const namespace = "w16_nonblocking_purge_ns"

	imgAIdle := i2MmapPoolBuildPartImage(t, 1, 100, "a_idle")
	payloadAActive := bytes.Repeat([]byte("active-rootA-lease-"), 256)
	imgBIdle := i2MmapPoolBuildPartImage(t, 2, 200, "b_idle")
	imgCOnlyHdr := i2MmapPoolBuildPartImage(t, 3, 300, "c_hdr")

	refAIdle, pathAIdle := i2MmapPoolCreateSegment(t, rootA, namespace, 1, imgAIdle.Bytes)
	refAActive, pathAActive := i2MmapPoolCreateSegment(t, rootA, namespace, 2, payloadAActive)
	refBIdle, pathBIdle := i2MmapPoolCreateSegment(t, rootB, namespace, 1, imgBIdle.Bytes)
	refCOnlyHdr := ColumnAssetRef{
		Kind:       ColumnAssetKindTCS1TypedColumnPart,
		Namespace:  namespace,
		Generation: 1,
		PartID:     1,
		FileID:     1,
		Offset:     0,
		Length:     int64(len(imgCOnlyHdr.Bytes)),
		Checksum:   page.Checksum(imgCOnlyHdr.Bytes),
	}

	// Warm segAIdle (refs == 0), hold segAActive (refs == 1), warm segBIdle (refs == 0).
	leaseAIdle, err := pool.acquire(rootA, namespace, refAIdle.FileID, pathAIdle)
	if err != nil {
		t.Fatalf("acquire segAIdle: %v", err)
	}
	if err := leaseAIdle.Release(); err != nil {
		t.Fatalf("release segAIdle: %v", err)
	}
	leaseAActive, err := pool.acquire(rootA, namespace, refAActive.FileID, pathAActive)
	if err != nil {
		t.Fatalf("acquire segAActive: %v", err)
	}
	defer func() { _ = leaseAActive.Release() }()

	leaseBIdle, err := pool.acquire(rootB, namespace, refBIdle.FileID, pathBIdle)
	if err != nil {
		t.Fatalf("acquire segBIdle: %v", err)
	}
	if err := leaseBIdle.Release(); err != nil {
		t.Fatalf("release segBIdle: %v", err)
	}

	if _, _, err := lookupOrParseColumnPartMetadataSummaryInCache(headerCache, rootA, refAIdle, imgAIdle.Bytes, true); err != nil {
		t.Fatalf("warm headerCache rootA: %v", err)
	}
	if _, _, err := lookupOrParseColumnPartMetadataSummaryInCache(headerCache, rootB, refBIdle, imgBIdle.Bytes, true); err != nil {
		t.Fatalf("warm headerCache rootB: %v", err)
	}

	// 1. Empty-rootDir guards must be strict no-ops and never clean "" -> ".".
	pool.mu.Lock()
	pool.entries["dot-sentinel"] = &columnAssetMmapPoolEntry{key: "dot-sentinel", rootDir: ".", namespace: namespace}
	pool.mu.Unlock()
	if pool.HasRetainedRootNonBlocking("") {
		t.Fatal("HasRetainedRootNonBlocking(\"\") returned true")
	}
	if headerCache.hasRootNonBlocking("") {
		t.Fatal("hasRootNonBlocking(\"\") returned true")
	}
	pool.PurgeRootNonBlocking("")
	headerCache.invalidateRoot("")
	headerCache.invalidateRootNonBlocking("")
	if err := pool.InvalidateRoot(""); err != nil {
		t.Fatalf("InvalidateRoot(\"\"): %v", err)
	}
	if err := pool.InvalidateNamespace("", namespace); err != nil {
		t.Fatalf("InvalidateNamespace(\"\", ns): %v", err)
	}
	pool.mu.Lock()
	_, dotSurvived := pool.entries["dot-sentinel"]
	delete(pool.entries, "dot-sentinel")
	pool.mu.Unlock()
	if !dotSurvived {
		t.Fatal("empty rootDir cleaned to \".\" and evicted sentinel entry")
	}

	// 2. PurgeRootNonBlocking(rootA) detaches & munmaps ONLY refs == 0 entries for rootA
	// and invalidates rootA part headers while leaving refs > 0 unretired and rootB untouched.
	if !pool.HasRetainedRootNonBlocking(rootA) || !pool.HasRetainedRootNonBlocking(rootB) {
		t.Fatal("expected HasRetainedRootNonBlocking == true for both rootA and rootB")
	}
	pool.PurgeRootNonBlocking(rootA)

	stAfterA := pool.stats()
	if stAfterA.Munmaps != 1 || stAfterA.Invalidations != 1 || stAfterA.ActiveEntries != 2 || stAfterA.LiveMappings != 2 {
		t.Fatalf("unexpected stats after PurgeRootNonBlocking(rootA): %+v", stAfterA)
	}
	if headerCache.hasRootNonBlocking(filepath.Clean(rootA)) {
		t.Fatal("expected rootA part-header cache entries purged")
	}
	if !headerCache.hasRootNonBlocking(filepath.Clean(rootB)) || !pool.HasRetainedRootNonBlocking(rootB) {
		t.Fatal("expected rootB untouched by PurgeRootNonBlocking(rootA)")
	}
	// Because the only remaining rootA entry has refs == 1 (active reader),
	// HasRetainedRootNonBlocking(rootA) reports false and leaseAActive is NOT retired.
	if pool.HasRetainedRootNonBlocking(rootA) {
		t.Fatal("expected HasRetainedRootNonBlocking(rootA) == false while only active refs > 0 remain")
	}
	if !bytes.Equal(leaseAActive.bytes(), payloadAActive) {
		t.Fatal("active leaseAActive bytes corrupted after PurgeRootNonBlocking(rootA)")
	}
	if err := leaseAActive.Release(); err != nil {
		t.Fatalf("release leaseAActive: %v", err)
	}
	// Since background PurgeRootNonBlocking did NOT retire leaseAActive, releasing
	// it keeps it warm at refs == 0 until a subsequent idle purge reclaims it.
	if st := pool.stats(); st.Munmaps != 1 || st.LiveMappings != 2 {
		t.Fatalf("expected active lease kept warm upon Release(), got %+v", st)
	}
	if !pool.HasRetainedRootNonBlocking(rootA) {
		t.Fatal("expected HasRetainedRootNonBlocking(rootA) == true once released lease became idle (refs == 0)")
	}
	pool.PurgeRootNonBlocking(rootA)
	if pool.HasRetainedRootNonBlocking(rootA) {
		t.Fatal("expected HasRetainedRootNonBlocking(rootA) == false after second idle PurgeRootNonBlocking(rootA)")
	}
	if st := pool.stats(); st.Munmaps != 2 || st.LiveMappings != 1 {
		t.Fatalf("expected released rootA entry unmapped on second purge, got %+v", st)
	}

	// 3. Contended pool.mu: HasRetainedRootNonBlocking returns true conservatively and
	// PurgeRootNonBlocking returns immediately without blocking on pool.mu.
	pool.mu.Lock()
	donePoolLock := make(chan bool, 1)
	go func() {
		has := pool.HasRetainedRootNonBlocking(rootB)
		pool.PurgeRootNonBlocking(rootB)
		donePoolLock <- has
	}()
	select {
	case has := <-donePoolLock:
		if !has {
			pool.mu.Unlock()
			t.Fatal("expected conservative true from HasRetainedRootNonBlocking under contended pool.mu")
		}
	case <-time.After(2 * time.Second):
		pool.mu.Unlock()
		t.Fatal("HasRetainedRootNonBlocking / PurgeRootNonBlocking blocked on contended pool.mu")
	}
	_, segBStillCached := pool.entries[filepath.Clean(pathBIdle)]
	pool.mu.Unlock()
	if !segBStillCached {
		t.Fatal("expected segBIdle untouched while pool.mu was contended")
	}
	pool.PurgeRootNonBlocking(rootB)
	if pool.HasRetainedRootNonBlocking(rootB) {
		t.Fatal("expected rootB empty after uncontended PurgeRootNonBlocking(rootB)")
	}

	// 4. Contended headerCache.mu: when pool has 0 entries for rootC, HasRetainedRootNonBlocking
	// returns true conservatively and PurgeRootNonBlocking returns immediately without blocking.
	if _, _, err := lookupOrParseColumnPartMetadataSummaryInCache(headerCache, rootC, refCOnlyHdr, imgCOnlyHdr.Bytes, true); err != nil {
		t.Fatalf("warm headerCache rootC: %v", err)
	}
	headerCache.mu.Lock()
	doneHdrLock := make(chan bool, 1)
	go func() {
		has := pool.HasRetainedRootNonBlocking(rootC)
		pool.PurgeRootNonBlocking(rootC)
		doneHdrLock <- has
	}()
	select {
	case has := <-doneHdrLock:
		if !has {
			headerCache.mu.Unlock()
			t.Fatal("expected conservative true from HasRetainedRootNonBlocking under contended headerCache.mu")
		}
	case <-time.After(2 * time.Second):
		headerCache.mu.Unlock()
		t.Fatal("HasRetainedRootNonBlocking / PurgeRootNonBlocking blocked on contended headerCache.mu")
	}
	headerCache.mu.Unlock()
	if !pool.HasRetainedRootNonBlocking(rootC) {
		t.Fatal("expected rootC part-header entry still retained after contended purge skip")
	}
	pool.PurgeRootNonBlocking(rootC)
	if pool.HasRetainedRootNonBlocking(rootC) {
		t.Fatal("expected rootC empty after uncontended PurgeRootNonBlocking(rootC)")
	}
}

func TestColumnAssetMmapPool_MissWindowUnlinkAndTruncateDoNotCacheStaleMapping(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("mmap pooling requires unix platform")
	}

	root := backenddb.ColumnAssetRootDirPath(t.TempDir())
	const namespace = "w16_miss_window_race_ns"

	headerCache := newColumnPartHeaderCache(32)
	pool := newColumnAssetMmapSegmentPoolWithHeaderCache(16, 64<<20, headerCache)
	defer func() {
		if err := pool.Close(); err != nil {
			t.Fatalf("pool.Close: %v", err)
		}
		st := pool.stats()
		if st.LiveMappings != 0 || st.ActiveRefs != 0 || st.Mmaps != st.Munmaps || st.OSOpens != st.OSCloses {
			t.Fatalf("resource leak after Close: %+v", st)
		}
	}()

	// 1. Unlink + InvalidateSegment overlapping the acquire miss window:
	// reader already opened & mapped the valid inode before unlink, so its
	// one-shot lease succeeds without spurious ENOENT, is NOT inserted into
	// p.entries, and munmaps immediately upon lease.Release().
	payload1 := bytes.Repeat([]byte("miss-window-unlinked-"), 256)
	ref1, path1 := i2MmapPoolCreateSegment(t, root, namespace, 1, payload1)
	var unlinkHookRan atomic.Bool
	pool.testAfterOpenHook = func(cleanPath string) {
		if cleanPath == filepath.Clean(path1) && unlinkHookRan.CompareAndSwap(false, true) {
			if err := os.Remove(cleanPath); err != nil {
				t.Errorf("os.Remove in miss window: %v", err)
			}
			if err := pool.InvalidateSegment(cleanPath); err != nil {
				t.Errorf("InvalidateSegment in miss window: %v", err)
			}
		}
	}

	lease1, err := pool.acquire(root, namespace, ref1.FileID, path1)
	if err != nil {
		t.Fatalf("acquire during overlapping unlink+InvalidateSegment failed: %v", err)
	}
	if !unlinkHookRan.Load() {
		t.Fatal("expected testAfterOpenHook to execute during cache miss")
	}
	if !bytes.Equal(lease1.bytes(), payload1) {
		t.Fatal("in-flight lease1 payload mismatch")
	}
	stDuring1 := pool.stats()
	if stDuring1.ActiveEntries != 0 || stDuring1.MappedBytes != 0 || stDuring1.LiveMappings != 1 || stDuring1.ActiveRefs != 1 {
		t.Fatalf("expected one-shot retired lease omitted from p.entries while held, got %+v", stDuring1)
	}
	if err := lease1.Release(); err != nil {
		t.Fatalf("lease1.Release: %v", err)
	}
	stAfter1 := pool.stats()
	if stAfter1.ActiveEntries != 0 || stAfter1.LiveMappings != 0 || stAfter1.MappedBytes != 0 || stAfter1.ActiveRefs != 0 || stAfter1.Munmaps != 1 {
		t.Fatalf("expected unlinked segment unmapped with 0 cached entries after Release(), got %+v", stAfter1)
	}

	// 2. Truncate + InvalidateSegment overlapping the acquire miss window:
	// pre-truncate 6144B mapping must NOT be cached in p.entries; after Release()
	// it unmaps immediately, and a subsequent acquire caches the 4096B file.
	payload2 := bytes.Repeat([]byte("Z"), 6144)
	ref2, path2 := i2MmapPoolCreateSegment(t, root, namespace, 2, payload2)
	var truncHookRan atomic.Bool
	pool.testAfterOpenHook = func(cleanPath string) {
		if cleanPath == filepath.Clean(path2) && truncHookRan.CompareAndSwap(false, true) {
			if err := os.Truncate(cleanPath, 4096); err != nil {
				t.Errorf("os.Truncate in miss window: %v", err)
			}
			if err := pool.InvalidateSegment(cleanPath); err != nil {
				t.Errorf("InvalidateSegment in miss window: %v", err)
			}
		}
	}

	lease2, err := pool.acquire(root, namespace, ref2.FileID, path2)
	if err != nil {
		t.Fatalf("acquire during overlapping truncate+InvalidateSegment failed: %v", err)
	}
	if !truncHookRan.Load() {
		t.Fatal("expected truncate testAfterOpenHook to execute")
	}
	if len(lease2.bytes()) != 6144 {
		t.Fatalf("in-flight pre-truncate lease2 len=%d want 6144", len(lease2.bytes()))
	}
	if st := pool.stats(); st.ActiveEntries != 0 || st.LiveMappings != 1 {
		t.Fatalf("expected pre-truncate mapping omitted from p.entries, got %+v", st)
	}
	if err := lease2.Release(); err != nil {
		t.Fatalf("lease2.Release: %v", err)
	}
	if st := pool.stats(); st.ActiveEntries != 0 || st.LiveMappings != 0 || st.Munmaps != 2 {
		t.Fatalf("expected pre-truncate mapping unmapped on Release(), got %+v", st)
	}

	pool.testAfterOpenHook = nil
	lease2Fresh, err := pool.acquire(root, namespace, ref2.FileID, path2)
	if err != nil {
		t.Fatalf("re-acquire truncated segment: %v", err)
	}
	if len(lease2Fresh.bytes()) != 4096 {
		t.Fatalf("fresh post-truncate lease len=%d want 4096", len(lease2Fresh.bytes()))
	}
	if err := lease2Fresh.Release(); err != nil {
		t.Fatalf("lease2Fresh.Release: %v", err)
	}
	if st := pool.stats(); st.ActiveEntries != 1 || st.LiveMappings != 1 || st.MappedBytes != 4096 {
		t.Fatalf("expected fresh 4096B mapping cached cleanly, got %+v", st)
	}
}

func TestColumnAssetMmapPool_ResolveDefaultMaxBytesAndEntries(t *testing.T) {
	if strconv.IntSize < 64 {
		if defaultColumnAssetMmapPoolMaxEntries != 512 {
			t.Fatalf("32-bit defaultColumnAssetMmapPoolMaxEntries=%d want 512", defaultColumnAssetMmapPoolMaxEntries)
		}
		if got := resolveDefaultColumnAssetMmapPoolMaxBytesWithInputs(384<<30, math.MaxInt64); got != 128<<20 {
			t.Fatalf("32-bit default maxBytes=%d want %d", got, int64(128<<20))
		}
		return
	}

	if defaultColumnAssetMmapPoolMaxEntries != 2048 {
		t.Fatalf("64-bit defaultColumnAssetMmapPoolMaxEntries=%d want 2048", defaultColumnAssetMmapPoolMaxEntries)
	}

	const unset = math.MaxInt64
	cases := []struct {
		name       string
		hostMem    int64
		goMemLimit int64
		want       int64
	}{
		{name: "unknown_host", hostMem: 0, goMemLimit: unset, want: 2 << 30},
		{name: "16GiB_host", hostMem: 16 << 30, goMemLimit: unset, want: 2 << 30},
		{name: "32GiB_host", hostMem: 32 << 30, goMemLimit: unset, want: 2 << 30},
		{name: "64GiB_host", hostMem: 64 << 30, goMemLimit: unset, want: 16 << 30},
		{name: "128GiB_host", hostMem: 128 << 30, goMemLimit: unset, want: 32 << 30},
		{name: "384GiB_host_capped_32GiB", hostMem: 384 << 30, goMemLimit: unset, want: 32 << 30},
		{name: "384GiB_with_32GiB_memlimit", hostMem: 384 << 30, goMemLimit: 32 << 30, want: 16 << 30},
		{name: "384GiB_with_8GiB_memlimit", hostMem: 384 << 30, goMemLimit: 8 << 30, want: 4 << 30},
		{name: "16GiB_with_1GiB_memlimit", hostMem: 16 << 30, goMemLimit: 1 << 30, want: 512 << 20},
		{name: "16GiB_with_tiny_memlimit_floor", hostMem: 16 << 30, goMemLimit: 128 << 20, want: 128 << 20},
		{name: "16GiB_with_generous_memlimit", hostMem: 16 << 30, goMemLimit: 64 << 30, want: 2 << 30},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := resolveDefaultColumnAssetMmapPoolMaxBytesWithInputs(tc.hostMem, tc.goMemLimit); got != tc.want {
				t.Fatalf("resolveDefaultColumnAssetMmapPoolMaxBytesWithInputs(%d, %d) = %d (%d MiB), want %d (%d MiB)",
					tc.hostMem, tc.goMemLimit, got, got>>20, tc.want, tc.want>>20)
			}
		})
	}
}

func TestColumnAssetMmapPool_HighConcurrencyRaceStress(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("mmap pooling requires unix platform")
	}

	root := backenddb.ColumnAssetRootDirPath(t.TempDir())
	const namespace = "p04_race_stress_ns"
	const numSegments = 12

	refs := make([]ColumnAssetRef, numSegments)
	paths := make([]string, numSegments)
	payloads := make([][]byte, numSegments)
	for i := 0; i < numSegments; i++ {
		p := bytes.Repeat([]byte{byte('a' + i)}, 4096+i*64)
		payloads[i] = p
		refs[i], paths[i] = i2MmapPoolCreateSegment(t, root, namespace, uint32(i+1), p)
	}

	// Tight maxEntries=4 forces continuous concurrent LRU eviction, retirement,
	// RLock fast-path hits, near-capacity LRU upgrades, invalidations, and
	// linearizable unmap handoffs across 64 goroutines.
	pool := newColumnAssetMmapSegmentPool(4, 64<<20)

	const workers = 64
	const iters = 80
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				segIdx := (id*3 + i) % numSegments
				switch {
				case id%16 == 0 && i%10 == 0:
					if err := pool.InvalidateSegment(paths[segIdx]); err != nil {
						errCh <- err
						return
					}
				case id%16 == 1 && i%20 == 0:
					_ = pool.HasRetainedRootNonBlocking(root)
					pool.PurgeRootNonBlocking(root)
				case id%16 == 2 && i%15 == 0:
					_ = pool.stats()
				default:
					lease, err := pool.acquire(root, namespace, refs[segIdx].FileID, paths[segIdx])
					if err != nil {
						errCh <- fmt.Errorf("worker %d iter %d acquire seg %d: %w", id, i, segIdx, err)
						return
					}
					if !bytes.Equal(lease.bytes(), payloads[segIdx]) {
						_ = lease.Release()
						errCh <- fmt.Errorf("worker %d iter %d payload mismatch seg %d", id, i, segIdx)
						return
					}
					if err := lease.Release(); err != nil {
						errCh <- fmt.Errorf("worker %d iter %d release seg %d: %w", id, i, segIdx, err)
						return
					}
					// Double-release must be a safe no-op.
					if err := lease.Release(); err != nil {
						errCh <- fmt.Errorf("worker %d iter %d double-release: %w", id, i, err)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("high-concurrency stress failed: %v", err)
	}

	// Verify concurrent Close() while active leases are held and released concurrently.
	held := make([]*columnAssetMmapPoolLease, 0, numSegments)
	for i := 0; i < numSegments; i++ {
		l, err := pool.acquire(root, namespace, refs[i].FileID, paths[i])
		if err != nil {
			t.Fatalf("acquire before close seg %d: %v", i, err)
		}
		held = append(held, l)
	}

	var closeWG sync.WaitGroup
	closeWG.Add(2)
	go func() {
		defer closeWG.Done()
		if err := pool.Close(); err != nil {
			t.Errorf("concurrent Close: %v", err)
		}
	}()
	go func() {
		defer closeWG.Done()
		for i, l := range held {
			if !bytes.Equal(l.bytes(), payloads[i]) {
				t.Errorf("payload mismatch during concurrent Close seg %d", i)
			}
			if err := l.Release(); err != nil {
				t.Errorf("release during concurrent Close seg %d: %v", i, err)
			}
		}
	}()
	closeWG.Wait()

	st := pool.stats()
	if st.ActiveEntries != 0 || st.ActiveRefs != 0 || st.LiveMappings != 0 || st.MappedBytes != 0 {
		t.Fatalf("pool not cleanly empty after stress + Close: %+v", st)
	}
	if st.Mmaps != st.Munmaps || st.OSOpens != st.OSCloses {
		t.Fatalf("resource leak after stress + Close: %+v", st)
	}
}

func TestColumnAssetMmapPool_Below75PctHitPreservesRecencyOnLargeInsertEviction(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("mmap pooling requires unix platform")
	}

	root := backenddb.ColumnAssetRootDirPath(t.TempDir())
	const namespace = "p04_clock_recency_ns"

	// Mirror the 100 MiB cap / 20 + 20 + 70 MiB scenario at 100 KiB scale:
	// two 20 KiB mappings (40% < 75% threshold, so hits skip Lock/MoveToFront
	// and only set the CLOCK second-chance referenced bit), followed by a 70 KiB
	// mapping that jumps mappedBytes to 110 KiB > 100 KiB.
	const (
		capBytes   int64 = 100 << 10
		smallBytes int   = 20 << 10
		largeBytes int   = 70 << 10
	)
	pOlder := bytes.Repeat([]byte("A"), smallBytes)
	pNewer := bytes.Repeat([]byte("B"), smallBytes)
	pLarge := bytes.Repeat([]byte("C"), largeBytes)

	refOlder, pathOlder := i2MmapPoolCreateSegment(t, root, namespace, 1, pOlder)
	refNewer, pathNewer := i2MmapPoolCreateSegment(t, root, namespace, 2, pNewer)
	refLarge, pathLarge := i2MmapPoolCreateSegment(t, root, namespace, 3, pLarge)

	pool := newColumnAssetMmapSegmentPool(64, capBytes)
	defer func() {
		if err := pool.Close(); err != nil {
			t.Fatalf("pool.Close: %v", err)
		}
		st := pool.stats()
		if st.LiveMappings != 0 || st.ActiveRefs != 0 || st.Mmaps != st.Munmaps || st.OSOpens != st.OSCloses {
			t.Fatalf("resource leak after Close: %+v", st)
		}
	}()

	// Load older (20 KiB) then newer (20 KiB): 40 KiB total (40% < 75%).
	lOlder, err := pool.acquire(root, namespace, refOlder.FileID, pathOlder)
	if err != nil {
		t.Fatalf("acquire older: %v", err)
	}
	if err := lOlder.Release(); err != nil {
		t.Fatalf("release older: %v", err)
	}
	lNewer, err := pool.acquire(root, namespace, refNewer.FileID, pathNewer)
	if err != nil {
		t.Fatalf("acquire newer: %v", err)
	}
	if err := lNewer.Release(); err != nil {
		t.Fatalf("release newer: %v", err)
	}

	// Hit + release the older mapping while well below 75% capacity.
	lOlderHit, err := pool.acquire(root, namespace, refOlder.FileID, pathOlder)
	if err != nil {
		t.Fatalf("hit acquire older: %v", err)
	}
	if err := lOlderHit.Release(); err != nil {
		t.Fatalf("hit release older: %v", err)
	}

	// Insert 70 KiB mapping (40 + 70 = 110 KiB > 100 KiB): must evict the
	// untouched newer mapping and keep the just-hit older mapping resident!
	lLarge, err := pool.acquire(root, namespace, refLarge.FileID, pathLarge)
	if err != nil {
		t.Fatalf("acquire large: %v", err)
	}
	if err := lLarge.Release(); err != nil {
		t.Fatalf("release large: %v", err)
	}

	st := pool.stats()
	if st.Evictions != 1 || st.ActiveEntries != 2 || st.MappedBytes != int64(smallBytes+largeBytes) {
		t.Fatalf("unexpected stats after large insert eviction: %+v", st)
	}

	// Re-acquiring the just-hit older mapping must be a cache HIT (no new mmap).
	beforeOlder := pool.stats()
	lOlderCheck, err := pool.acquire(root, namespace, refOlder.FileID, pathOlder)
	if err != nil {
		t.Fatalf("re-acquire older: %v", err)
	}
	if err := lOlderCheck.Release(); err != nil {
		t.Fatalf("release older check: %v", err)
	}
	afterOlder := pool.stats()
	if afterOlder.Hits != beforeOlder.Hits+1 || afterOlder.Mmaps != beforeOlder.Mmaps {
		t.Fatalf("expected just-hit older mapping to survive eviction: before=%+v after=%+v", beforeOlder, afterOlder)
	}

	// Confirm the untouched newer mapping was the evicted victim (not in entries).
	pool.mu.RLock()
	_, newerResident := pool.entries[filepath.Clean(pathNewer)]
	pool.mu.RUnlock()
	if newerResident {
		t.Fatal("expected untouched newer mapping to be evicted instead of just-hit older mapping")
	}
}

func BenchmarkColumnAssetMmapPool_ParallelHits(b *testing.B) {
	if !i2MmapPoolPlatformSupportsMmap() {
		b.Skip("mmap pooling requires unix platform")
	}

	root := backenddb.ColumnAssetRootDirPath(b.TempDir())
	const namespace = "bench_p04_mmap"
	const numSegments = 16

	ns, err := columnAssetManagerNamespaceForRoot(root, namespace)
	if err != nil {
		b.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	if err := ensureColumnAssetManagerNamespace(ns); err != nil {
		b.Fatalf("ensureColumnAssetManagerNamespace: %v", err)
	}
	paths := make([]string, numSegments)
	for i := 0; i < numSegments; i++ {
		p := filepath.Join(ns.SegmentDir, columnAssetSegmentFileName(uint32(i+1)))
		if err := os.WriteFile(p, bytes.Repeat([]byte{byte('A' + i)}, 8192), 0o600); err != nil {
			b.Fatalf("write segment %d: %v", i, err)
		}
		paths[i] = p
	}

	// Steady-state pool well below 75% capacity (zero write locks on hits).
	pool := newColumnAssetMmapSegmentPool(2048, 2<<30)
	defer func() {
		if err := pool.Close(); err != nil {
			b.Fatalf("pool.Close: %v", err)
		}
	}()

	// Warm all segments.
	for i := 0; i < numSegments; i++ {
		l, err := pool.acquire(root, namespace, uint32(i+1), paths[i])
		if err != nil {
			b.Fatalf("warm acquire %d: %v", i, err)
		}
		if err := l.Release(); err != nil {
			b.Fatalf("warm release %d: %v", i, err)
		}
	}

	var seed atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		idx := int(seed.Add(1))
		for pb.Next() {
			slot := idx & (numSegments - 1)
			idx++
			l, err := pool.acquire(root, namespace, uint32(slot+1), paths[slot])
			if err != nil {
				b.Errorf("acquire %d: %v", slot, err)
				return
			}
			if err := l.Release(); err != nil {
				b.Errorf("release %d: %v", slot, err)
				return
			}
		}
	})
}
