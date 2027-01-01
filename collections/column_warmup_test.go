package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
)

func buildCompactedWarmupCollection(
	t testing.TB,
	dir string,
	name string,
	numParts int,
	rowsPerPart int,
	autoCompact bool,
	requiresRLS bool,
) (rootDir, assetNamespace string, wantCount, wantNZ, wantSum int64) {
	t.Helper()
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog(%s): %v", dir, err)
	}
	defer func() {
		if err := cleanup(); err != nil {
			t.Fatalf("cleanup(%s): %v", dir, err)
		}
	}()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	cols := []ColumnStoreColumn{
		{Name: "user_id", Path: "user_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "adv_engine_id", Path: "adv_engine_id", ValueType: ColumnStoreValueInt16, Owner: TypedStorageOwnerColumnPart},
		{Name: "metric", Path: "metric", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "tenant", Path: "tenant", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
		DocumentFormat:      DocumentFormatJSON,
		Columns:             cols,
		SortKey:             []ColumnSortKey{{Column: "user_id"}},
		RetainedPayload:     ColumnRetainedPayloadNone,
		ProfileSupport:      ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: true,
	})
	if err != nil {
		t.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if autoCompact {
		colOpts.ColumnStore.AutoCompaction = &TypedStorageAutoCompactionConfig{
			Enabled:                 true,
			L0CompactThresholdParts: 1,
		}
	}
	if requiresRLS {
		mgr.SetCollectionRLSPolicy(name, RLSPolicy{
			Enabled:     true,
			TenantField: "tenant",
		})
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:        name,
		Options:     colOpts,
		RequiresRLS: requiresRLS,
	}); err != nil {
		t.Fatalf("CreateCollection(%s): %v", name, err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", name, err)
	}

	insertCtx := ctx
	if requiresRLS {
		insertCtx = WithPrincipal(ctx, Principal{SubjectID: "admin", AllowBypass: true})
	}
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			uid := int64(p*10_000 + i)
			adv := int16(0)
			if i%3 == 0 {
				adv = int16((p + i%7) + 1)
			}
			if adv != 0 {
				wantNZ++
			}
			metric := int64(p*100 + i)
			wantCount++
			wantSum += metric
			raw, err := json.Marshal(map[string]any{
				"user_id":       uid,
				"adv_engine_id": adv,
				"metric":        metric,
				"tenant":        fmt.Sprintf("tenant-%d", p%2),
			})
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			ids[i] = []byte(fmt.Sprintf("p%d_r%04d", p, i))
			docs[i] = raw
		}
		if requiresRLS {
			if _, err := col.InsertBatchContext(insertCtx, ids, docs); err != nil {
				t.Fatalf("InsertBatchContext(%s, %d): %v", name, p, err)
			}
		} else {
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch(%s, %d): %v", name, p, err)
			}
		}
	}
	if _, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		TargetMergedPartRows: rowsPerPart * 2,
	}); err != nil {
		t.Fatalf("ColumnStoreCompact(%s): %v", name, err)
	}
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view(%s): %v", name, err)
	}
	rootDir = view.ColumnAssetRootDir
	assetNamespace = view.AssetNamespace
	closeView()

	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	return rootDir, assetNamespace, wantCount, wantNZ, wantSum
}

func hideSegmentTCAFiles(t testing.TB, segDir string) func() {
	t.Helper()
	hiddenDir := filepath.Join(t.TempDir(), "hidden_segments")
	if err := os.MkdirAll(hiddenDir, 0o700); err != nil {
		t.Fatalf("MkdirAll hiddenDir: %v", err)
	}
	entries, err := os.ReadDir(segDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", segDir, err)
	}
	var moved []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tca") {
			if err := os.Rename(filepath.Join(segDir, e.Name()), filepath.Join(hiddenDir, e.Name())); err != nil {
				t.Fatalf("hide segment %s: %v", e.Name(), err)
			}
			moved = append(moved, e.Name())
		}
	}
	if len(moved) == 0 {
		t.Fatalf("expected at least one .tca file in %s", segDir)
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			for _, name := range moved {
				_ = os.Rename(filepath.Join(hiddenDir, name), filepath.Join(segDir, name))
			}
		})
	}
}

func TestWarmColumnMetadata_ZeroPartOpensAndCachePopulation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	rootDir, assetNamespace, wantCount, wantNZ, wantSum := buildCompactedWarmupCollection(t, dir, "hits", 4, 250, true, false)

	summaryPath, ns, err := columnGenerationSummaryFilePath(rootDir, assetNamespace)
	if err != nil {
		t.Fatalf("columnGenerationSummaryFilePath: %v", err)
	}
	if info, err := os.Stat(summaryPath); err != nil || info.Size() <= 0 || info.Size() >= 100<<10 {
		t.Fatalf("expected compact gen_summary_v1.tcs, err=%v info=%v", err, info)
	}

	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() {
		resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
		_ = cleanup()
	}()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	// Physically move ALL .tca segment files out of segments/ before warmup so
	// any attempt by WarmColumnMetadata (or background compaction) to open or
	// stat a .tca part would immediately fail.
	restoreSegments := hideSegmentTCAFiles(t, ns.SegmentDir)
	defer restoreSegments()

	resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
	cacheKey := columnGenerationSummaryCacheKey{
		cleanRootDir: filepath.Clean(d.ColumnAssetRootDir()),
		namespace:    assetNamespace,
		cipher:       columnAssetCipherForRoot(d.ColumnAssetRootDir()),
	}
	if _, _, hit := globalColumnGenerationSummaryCache.get(cacheKey); hit {
		t.Fatalf("expected cold globalColumnGenerationSummaryCache before WarmColumnMetadata")
	}

	fullBefore := columnAssetFullChecksumBytes.Load()
	secBefore := columnAssetSectionChecksumBytes.Load()

	if err := mgr.WarmColumnMetadata(ctx, DefaultWarmColumnMetadataMaxCollections); err != nil {
		t.Fatalf("WarmColumnMetadata with hidden .tca files: %v", err)
	}

	// Verify 0 .tca bytes checksummed and no background compaction worker started.
	if columnAssetFullChecksumBytes.Load() != fullBefore || columnAssetSectionChecksumBytes.Load() != secBefore {
		t.Fatalf("expected 0 .tca CRC bytes during WarmColumnMetadata")
	}
	if _, loaded := typedColumnBgWorkers.Load(typedColumnL0BufferKey{db: d, name: "hits"}); loaded {
		t.Fatalf("WarmColumnMetadata must not start background compaction workers")
	}

	// Verify globalColumnGenerationSummaryCache matches platform stamp support.
	cachedSummary, cachedStamp, hit := globalColumnGenerationSummaryCache.get(cacheKey)
	if ColumnGenerationSummaryCacheSupported() {
		if !hit || !cachedStamp.valid || cachedSummary == nil {
			t.Fatalf("expected globalColumnGenerationSummaryCache hit after WarmColumnMetadata")
		}
	} else if hit {
		t.Fatalf("expected no process-local summary cache hit on platform without stable file stamps")
	}

	// Verify write-domain catalog cache is warm AND ColumnGenerationSummaryCached matches platform support.
	col, ok := mgr.openCollectionFromWriteDomainCache("hits")
	if !ok || col == nil {
		t.Fatalf("expected write-domain catalog cache hit for hits after WarmColumnMetadata")
	}
	if got := col.ColumnGenerationSummaryCached(); got != ColumnGenerationSummaryCacheSupported() {
		t.Fatalf("col.ColumnGenerationSummaryCached() = %v, want %v", got, ColumnGenerationSummaryCacheSupported())
	}

	// Verify metadata aggregates answer directly from warmed cache with .tca files still hidden.
	res, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggCountNonZero, Column: "adv_engine_id"},
		{Op: ColumnMetadataAggSum, Column: "metric"},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates after warmup: %v", err)
	}
	if res.Values[0].Int64 != wantCount || res.Values[1].Int64 != wantNZ || res.Values[2].Int64 != wantSum {
		t.Fatalf("unexpected aggregate values=%+v want count=%d nz=%d sum=%d", res.Values, wantCount, wantNZ, wantSum)
	}
}

func TestWarmColumnMetadata_ReadOnlyDB(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	rootDir, assetNamespace, wantCount, _, _ := buildCompactedWarmupCollection(t, dir, "ro_hits", 2, 200, false, false)

	summaryPath, ns, err := columnGenerationSummaryFilePath(rootDir, assetNamespace)
	if err != nil {
		t.Fatalf("columnGenerationSummaryFilePath: %v", err)
	}
	beforeInfo, err := os.Stat(summaryPath)
	if err != nil {
		t.Fatalf("stat summary: %v", err)
	}

	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir, ReadOnly: true})
	if err != nil {
		t.Fatalf("open read-only: %v", err)
	}
	defer func() {
		resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
		_ = cleanup()
	}()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	restoreSegments := hideSegmentTCAFiles(t, ns.SegmentDir)
	defer restoreSegments()

	resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
	if err := mgr.WarmColumnMetadata(ctx, 64); err != nil {
		t.Fatalf("WarmColumnMetadata on read-only DB: %v", err)
	}

	col, err := mgr.OpenCollectionShared("ro_hits")
	if err != nil {
		t.Fatalf("OpenCollectionShared(ro_hits): %v", err)
	}
	if got := col.ColumnGenerationSummaryCached(); got != ColumnGenerationSummaryCacheSupported() {
		t.Fatalf("read-only col.ColumnGenerationSummaryCached() = %v, want %v", got, ColumnGenerationSummaryCacheSupported())
	}

	afterInfo, err := os.Stat(summaryPath)
	if err != nil {
		t.Fatalf("stat summary after warmup: %v", err)
	}
	if !afterInfo.ModTime().Equal(beforeInfo.ModTime()) || afterInfo.Size() != beforeInfo.Size() {
		t.Fatalf("read-only warmup modified summary file: before=(%v,%d) after=(%v,%d)", beforeInfo.ModTime(), beforeInfo.Size(), afterInfo.ModTime(), afterInfo.Size())
	}

	res, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{{Op: ColumnMetadataAggCountStar}})
	if err != nil || !res.Values[0].HasValue || res.Values[0].Int64 != wantCount {
		t.Fatalf("read-only COUNT(*) after warmup: res=%+v err=%v want=%d", res, err, wantCount)
	}
}

func TestWarmColumnMetadata_EmptyNonColumnarMissingSidecarAndNative(t *testing.T) {
	ctx := context.Background()

	t.Run("empty_backend_db", func(t *testing.T) {
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("open empty backend: %v", err)
		}
		defer func() { _ = cleanup() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()
		if err := mgr.WarmColumnMetadata(ctx, 64); err != nil {
			t.Fatalf("WarmColumnMetadata on empty DB: %v", err)
		}
	})

	t.Run("mixed_doc_empty_col_and_missing_sidecar", func(t *testing.T) {
		dir := t.TempDir()
		rootDir, assetNamespace, _, _, _ := buildCompactedWarmupCollection(t, dir, "with_missing_sidecar", 2, 100, false, false)
		summaryPath, _, err := columnGenerationSummaryFilePath(rootDir, assetNamespace)
		if err != nil {
			t.Fatalf("columnGenerationSummaryFilePath: %v", err)
		}
		if err := os.Remove(summaryPath); err != nil {
			t.Fatalf("remove summary: %v", err)
		}

		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() {
			resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
			_ = cleanup()
		}()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		// Add a plain document collection and an empty columnar collection (no active manifest).
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "plain_docs"}); err != nil {
			t.Fatalf("CreateCollection(plain_docs): %v", err)
		}
		emptyColOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
			DocumentFormat: DocumentFormatJSON,
			Columns: []ColumnStoreColumn{
				{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
			},
			SortKey:             []ColumnSortKey{{Column: "id"}},
			RetainedPayload:     ColumnRetainedPayloadNone,
			ProfileSupport:      ColumnStoreProfileBenchmarkRelaxed,
			OmitPrimaryKeyIndex: true,
		})
		if err != nil {
			t.Fatalf("NewColumnCollectionOptions: %v", err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "empty_col", Options: emptyColOpts}); err != nil {
			t.Fatalf("CreateCollection(empty_col): %v", err)
		}

		resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
		if err := mgr.WarmColumnMetadata(ctx, 64); err != nil {
			t.Fatalf("WarmColumnMetadata with mixed collections + missing sidecar: %v", err)
		}
		col, err := mgr.OpenCollectionShared("with_missing_sidecar")
		if err != nil {
			t.Fatalf("OpenCollectionShared: %v", err)
		}
		if col.ColumnGenerationSummaryCached() {
			t.Fatalf("expected ColumnGenerationSummaryCached == false when sidecar is missing")
		}
	})

	t.Run("native_semantic_backend", func(t *testing.T) {
		owner, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, t.TempDir()))
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		defer func() { _ = owner.Close() }()
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := NewCollectionManager(backend)
		defer func() { _ = mgr.Close() }()

		// Empty native DB.
		if err := mgr.WarmColumnMetadata(ctx, 64); err != nil {
			t.Fatalf("WarmColumnMetadata on empty native DB: %v", err)
		}
		// Populated native document collection.
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "native_docs"}); err != nil {
			t.Fatalf("CreateCollection(native_docs): %v", err)
		}
		if err := mgr.WarmColumnMetadata(ctx, 64); err != nil {
			t.Fatalf("WarmColumnMetadata on native DB: %v", err)
		}
		col, err := mgr.OpenCollectionShared("native_docs")
		if err != nil {
			t.Fatalf("OpenCollectionShared(native_docs): %v", err)
		}
		if col.ColumnGenerationSummaryCached() {
			t.Fatalf("expected ColumnGenerationSummaryCached == false on native document collection")
		}
	})
}

func TestWarmColumnMetadata_CorruptSidecarFailClosed(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	rootDir, assetNamespace, _, _, _ := buildCompactedWarmupCollection(t, dir, "corrupt_hits", 2, 150, false, false)

	summaryPath, _, err := columnGenerationSummaryFilePath(rootDir, assetNamespace)
	if err != nil {
		t.Fatalf("columnGenerationSummaryFilePath: %v", err)
	}
	raw, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatalf("ReadFile summary: %v", err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(summaryPath, raw, 0o600); err != nil {
		t.Fatalf("WriteFile tampered summary: %v", err)
	}

	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() {
		resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
		_ = cleanup()
	}()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
	if err := mgr.WarmColumnMetadata(ctx, 64); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("expected fail-closed checksum error from mgr.WarmColumnMetadata, got %v", err)
	}

	col, err := mgr.OpenCollectionShared("corrupt_hits")
	if err != nil {
		t.Fatalf("OpenCollectionShared: %v", err)
	}
	if err := col.WarmColumnMetadata(ctx); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("expected fail-closed checksum error from col.WarmColumnMetadata, got %v", err)
	}
	if col.ColumnGenerationSummaryCached() {
		t.Fatalf("corrupt summary must never enter cache")
	}
}

func TestWarmColumnMetadata_RLSSafety(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	_, assetNamespace, wantCount, _, _ := buildCompactedWarmupCollection(t, dir, "rls_hits", 2, 150, false, true)

	t.Run("unavailable_rls_skipped_cleanly", func(t *testing.T) {
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() {
			resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
			_ = cleanup()
		}()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
		// No RLS policy registered -> collectionRequiresUnavailableRLS is true.
		if err := mgr.WarmColumnMetadata(ctx, 64); err != nil {
			t.Fatalf("WarmColumnMetadata must skip unavailable-RLS collection cleanly, got: %v", err)
		}
		cacheKey := columnGenerationSummaryCacheKey{
			cleanRootDir: filepath.Clean(d.ColumnAssetRootDir()),
			namespace:    assetNamespace,
			cipher:       columnAssetCipherForRoot(d.ColumnAssetRootDir()),
		}
		if _, _, hit := globalColumnGenerationSummaryCache.get(cacheKey); hit {
			t.Fatalf("unavailable-RLS collection must not be opened or warmed")
		}
		if _, err := mgr.OpenCollectionShared("rls_hits"); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("expected ErrCollectionNotFound for unavailable-RLS collection, got %v", err)
		}
	})

	t.Run("registered_rls_warms_safely_and_preserves_query_enforcement", func(t *testing.T) {
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() {
			resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
			_ = cleanup()
		}()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()
		mgr.SetCollectionRLSPolicy("rls_hits", RLSPolicy{
			Enabled:     true,
			TenantField: "tenant",
		})

		resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
		if err := mgr.WarmColumnMetadata(ctx, 64); err != nil {
			t.Fatalf("WarmColumnMetadata with registered RLS policy: %v", err)
		}
		col, err := mgr.OpenCollectionShared("rls_hits")
		if err != nil {
			t.Fatalf("OpenCollectionShared(rls_hits): %v", err)
		}
		if got := col.ColumnGenerationSummaryCached(); got != ColumnGenerationSummaryCacheSupported() {
			t.Fatalf("RLS col.ColumnGenerationSummaryCached() = %v, want %v", got, ColumnGenerationSummaryCacheSupported())
		}

		// Query without principal MUST still fail closed with ErrRLSMissingPrincipal!
		if _, err := col.QueryColumnMetadataAggregates(context.Background(), []ColumnMetadataAggSpec{{Op: ColumnMetadataAggCountStar}}); !errors.Is(err, ErrRLSMissingPrincipal) {
			t.Fatalf("unauthenticated QueryColumnMetadataAggregates err=%v want ErrRLSMissingPrincipal", err)
		}
		// Bypass principal still sees full count.
		bypassCtx := WithPrincipal(context.Background(), Principal{SubjectID: "admin", AllowBypass: true})
		res, err := col.QueryColumnMetadataAggregates(bypassCtx, []ColumnMetadataAggSpec{{Op: ColumnMetadataAggCountStar}})
		if err != nil || !res.Values[0].HasValue || res.Values[0].Int64 != wantCount {
			t.Fatalf("bypass COUNT(*) after warmup: res=%+v err=%v want=%d", res, err, wantCount)
		}
	})
}

func TestWarmColumnMetadata_ContextCancellationBoundsAndEdgeCases(t *testing.T) {
	// Nil receivers fail cleanly.
	if err := (*Collection)(nil).WarmColumnMetadata(context.Background()); !errors.Is(err, errCollectionNil) {
		t.Fatalf("nil Collection err=%v want %v", err, errCollectionNil)
	}
	if err := (*CollectionManager)(nil).WarmColumnMetadata(context.Background(), 64); !errors.Is(err, errCollectionManagerNil) {
		t.Fatalf("nil CollectionManager err=%v want %v", err, errCollectionManagerNil)
	}
	if (*Collection)(nil).ColumnGenerationSummaryCached() {
		t.Fatalf("nil Collection ColumnGenerationSummaryCached must be false")
	}

	dir := t.TempDir()
	names := []string{"col_a", "col_b", "col_c", "col_d"}
	for _, name := range names {
		buildCompactedWarmupCollection(t, dir, name, 1, 50, false, false)
	}

	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() {
		resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
		_ = cleanup()
	}()
	mgr := NewCollectionManager(d)

	// 1. Pre-canceled context returns context.Canceled immediately.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
	if err := mgr.WarmColumnMetadata(canceledCtx, 64); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx err=%v want context.Canceled", err)
	}

	// 2. maxCollections cap strictly bounds the number of warmed collections.
	resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
	if err := mgr.WarmColumnMetadata(context.Background(), 2); err != nil {
		t.Fatalf("WarmColumnMetadata(max=2): %v", err)
	}
	warmedCatalogCount := 0
	for _, name := range names {
		if _, ok := mgr.openCollectionFromWriteDomainCache(name); ok {
			warmedCatalogCount++
		}
	}
	if warmedCatalogCount != 2 {
		t.Fatalf("warmedCatalogCount after maxCollections=2 = %d, want 2", warmedCatalogCount)
	}
	cachedCount := 0
	for _, name := range names {
		col, err := mgr.OpenCollectionShared(name)
		if err != nil {
			t.Fatalf("OpenCollectionShared(%s): %v", name, err)
		}
		if col.ColumnGenerationSummaryCached() {
			cachedCount++
		}
	}
	wantCachedMax2 := 0
	if ColumnGenerationSummaryCacheSupported() {
		wantCachedMax2 = 2
	}
	if cachedCount != wantCachedMax2 {
		t.Fatalf("cachedCount after maxCollections=2 = %d, want %d", cachedCount, wantCachedMax2)
	}

	// 3. maxCollections <= 0 defaults to DefaultWarmColumnMetadataMaxCollections (64) and warms all 4.
	mgrAll := NewCollectionManager(d)
	defer func() { _ = mgrAll.Close() }()
	resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
	if err := mgrAll.WarmColumnMetadata(context.Background(), 0); err != nil {
		t.Fatalf("WarmColumnMetadata(max=0): %v", err)
	}
	warmedCatalogCount = 0
	for _, name := range names {
		if _, ok := mgrAll.openCollectionFromWriteDomainCache(name); ok {
			warmedCatalogCount++
		}
	}
	if warmedCatalogCount != len(names) {
		t.Fatalf("warmedCatalogCount after maxCollections=0 = %d, want %d", warmedCatalogCount, len(names))
	}
	cachedCount = 0
	for _, name := range names {
		col, err := mgrAll.OpenCollectionShared(name)
		if err != nil {
			t.Fatalf("OpenCollectionShared(%s): %v", name, err)
		}
		if col.ColumnGenerationSummaryCached() {
			cachedCount++
		}
	}
	wantCachedAll := 0
	if ColumnGenerationSummaryCacheSupported() {
		wantCachedAll = len(names)
	}
	if cachedCount != wantCachedAll {
		t.Fatalf("cachedCount after maxCollections=0 = %d, want %d", cachedCount, wantCachedAll)
	}

	// 4. Concurrent warmup + metadata aggregate queries under -race.
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := mgr.WarmColumnMetadata(context.Background(), 64); err != nil {
				errs <- err
			}
		}()
	}
	for _, name := range names {
		name := name
		wg.Add(1)
		go func() {
			defer wg.Done()
			col, err := mgr.OpenCollectionShared(name)
			if err != nil {
				errs <- err
				return
			}
			if _, err := col.QueryColumnMetadataAggregates(context.Background(), []ColumnMetadataAggSpec{{Op: ColumnMetadataAggCountStar}}); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent warmup/query error: %v", err)
	}

	// 5. Closed manager fails cleanly with ErrClosed.
	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}
	if err := mgr.WarmColumnMetadata(context.Background(), 64); !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("closed manager err=%v want ErrClosed", err)
	}
}

func TestWarmColumnMetadata_DroppedCollectionStaleHandleAndDigestCheck(t *testing.T) {
	ctx := context.Background()

	t.Run("dropped_after_open_returns_not_found", func(t *testing.T) {
		dir := t.TempDir()
		buildCompactedWarmupCollection(t, dir, "drop_me", 1, 100, false, false)

		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() {
			resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
			_ = cleanup()
		}()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		col, err := mgr.OpenCollectionShared("drop_me")
		if err != nil {
			t.Fatalf("OpenCollectionShared(drop_me): %v", err)
		}
		if _, err := mgr.DropCollection("drop_me"); err != nil {
			t.Fatalf("DropCollection(drop_me): %v", err)
		}
		if err := col.WarmColumnMetadata(ctx); !errors.Is(err, ErrCollectionNotFound) {
			t.Fatalf("WarmColumnMetadata on dropped collection err=%v want ErrCollectionNotFound", err)
		}
		if col.ColumnGenerationSummaryCached() {
			t.Fatalf("ColumnGenerationSummaryCached on dropped collection must be false")
		}
	})

	t.Run("stale_handle_opened_before_first_generation", func(t *testing.T) {
		dir := t.TempDir()
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() {
			resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
			_ = cleanup()
		}()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
			DocumentFormat: DocumentFormatJSON,
			Columns: []ColumnStoreColumn{
				{Name: "user_id", Path: "user_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				{Name: "metric", Path: "metric", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
			},
			SortKey:             []ColumnSortKey{{Column: "user_id"}},
			RetainedPayload:     ColumnRetainedPayloadNone,
			ProfileSupport:      ColumnStoreProfileBenchmarkRelaxed,
			OmitPrimaryKeyIndex: true,
		})
		if err != nil {
			t.Fatalf("NewColumnCollectionOptions: %v", err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "late_gen", Options: colOpts}); err != nil {
			t.Fatalf("CreateCollection(late_gen): %v", err)
		}

		// Open staleHandle BEFORE any data or active manifest exists.
		staleHandle, err := mgr.OpenCollection("late_gen")
		if err != nil {
			t.Fatalf("OpenCollection(staleHandle): %v", err)
		}
		if staleHandle.currentMeta().Options.ColumnStore.ActiveManifest != nil {
			t.Fatalf("expected nil ActiveManifest on newly created collection")
		}

		// Second handle publishes first generation + summary sidecar.
		writerHandle, err := mgr.OpenCollection("late_gen")
		if err != nil {
			t.Fatalf("OpenCollection(writerHandle): %v", err)
		}
		ids := make([][]byte, 100)
		docs := make([][]byte, 100)
		for i := range ids {
			ids[i] = []byte(fmt.Sprintf("k%04d", i))
			docs[i] = []byte(fmt.Sprintf(`{"user_id":%d,"metric":%d}`, i+1, i*10))
		}
		if _, err := writerHandle.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if _, err := writerHandle.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			TargetMergedPartRows: 200,
		}); err != nil {
			t.Fatalf("ColumnStoreCompact: %v", err)
		}

		resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
		if staleHandle.ColumnGenerationSummaryCached() {
			t.Fatalf("expected cache miss before staleHandle.WarmColumnMetadata")
		}
		if err := staleHandle.WarmColumnMetadata(ctx); err != nil {
			t.Fatalf("staleHandle.WarmColumnMetadata: %v", err)
		}
		if got := staleHandle.ColumnGenerationSummaryCached(); got != ColumnGenerationSummaryCacheSupported() {
			t.Fatalf("staleHandle.ColumnGenerationSummaryCached() = %v, want %v", got, ColumnGenerationSummaryCacheSupported())
		}

		// Also prove on ALL platforms (including Windows where process-local
		// summary caching is disabled) that staleHandle inspected live snapshot
		// metadata rather than skipping on its stale nil ActiveManifest: a
		// tampered sidecar must fail closed through staleHandle.WarmColumnMetadata.
		view, closeView, err := writerHandle.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
		if err != nil {
			t.Fatalf("prepare view: %v", err)
		}
		summaryPath, _, err := columnGenerationSummaryFilePath(view.ColumnAssetRootDir, view.AssetNamespace)
		closeView()
		if err != nil {
			t.Fatalf("columnGenerationSummaryFilePath: %v", err)
		}
		raw, err := os.ReadFile(summaryPath)
		if err != nil {
			t.Fatalf("ReadFile summary: %v", err)
		}
		raw[len(raw)-1] ^= 0xff
		if err := os.WriteFile(summaryPath, raw, 0o600); err != nil {
			t.Fatalf("WriteFile tampered summary: %v", err)
		}
		resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
		if err := staleHandle.WarmColumnMetadata(ctx); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("expected staleHandle.WarmColumnMetadata to fail closed on tampered sidecar, got %v", err)
		}
	})

	t.Run("cached_check_rejects_mismatched_parts_digest", func(t *testing.T) {
		dir := t.TempDir()
		rootDir, assetNamespace, _, _, _ := buildCompactedWarmupCollection(t, dir, "digest_check", 2, 100, false, false)

		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() {
			resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
			_ = cleanup()
		}()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		col, err := mgr.OpenCollectionShared("digest_check")
		if err != nil {
			t.Fatalf("OpenCollectionShared: %v", err)
		}
		meta := col.currentMeta()
		cs := meta.Options.ColumnStore

		// Inject a decoded entry with matching header fields but wrong PartsDigest.
		resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
		cacheKey := columnGenerationSummaryCacheKey{
			cleanRootDir: filepath.Clean(rootDir),
			namespace:    assetNamespace,
			cipher:       columnAssetCipherForRoot(rootDir),
		}
		mismatched := &ColumnGenerationSummary{
			ManifestGeneration:     cs.ActiveManifest.Generation,
			ActiveManifestChecksum: cs.ActiveManifest.Checksum,
			SchemaHash:             cs.SchemaHash,
			PartsDigest:            0xdeadbeef,
		}
		mismatched.buildIndexes()
		globalColumnGenerationSummaryCache.put(cacheKey, columnGenerationSummaryFileStamp{
			size:  128,
			valid: true,
		}, mismatched)

		if col.ColumnGenerationSummaryCached() {
			t.Fatalf("ColumnGenerationSummaryCached must return false when cached entry does not match live manifest parts")
		}

		// Real warmup loads and verifies the real summary; cache state matches platform stamp support.
		if err := col.WarmColumnMetadata(ctx); err != nil {
			t.Fatalf("WarmColumnMetadata: %v", err)
		}
		if got := col.ColumnGenerationSummaryCached(); got != ColumnGenerationSummaryCacheSupported() {
			t.Fatalf("ColumnGenerationSummaryCached() after real WarmColumnMetadata = %v, want %v", got, ColumnGenerationSummaryCacheSupported())
		}
	})
}

func TestColumnGenerationSummaryCacheSupported_MatchesStampValidity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stamp_probe.tcs")
	if err := os.WriteFile(path, []byte("probe"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	want := ColumnGenerationSummaryCacheSupported()

	statStamp, exists, err := statColumnGenerationSummaryFile(path)
	if err != nil || !exists {
		t.Fatalf("statColumnGenerationSummaryFile: exists=%v err=%v", exists, err)
	}
	if statStamp.valid != want {
		t.Fatalf("statColumnGenerationSummaryFile().valid = %v, want %v", statStamp.valid, want)
	}

	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = f.Close() }()
	fileStamp, err := columnGenerationSummaryFileStampFromFile(path, f)
	if err != nil {
		t.Fatalf("columnGenerationSummaryFileStampFromFile: %v", err)
	}
	if fileStamp.valid != want {
		t.Fatalf("columnGenerationSummaryFileStampFromFile().valid = %v, want %v", fileStamp.valid, want)
	}
}

func BenchmarkWarmColumnMetadata_ColdVsWarmedFirstQuery(b *testing.B) {
	ctx := context.Background()
	dir := b.TempDir()
	buildCompactedWarmupCollection(b, dir, "hits", 8, 500, false, false)

	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		b.Fatalf("reopen: %v", err)
	}
	defer func() {
		resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
		_ = cleanup()
	}()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	specs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggCountNonZero, Column: "adv_engine_id"},
		{Op: ColumnMetadataAggSum, Column: "metric"},
	}

	b.Run("cold_without_warmup", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
			b.StartTimer()

			col, err := mgr.OpenCollectionShared("hits")
			if err != nil {
				b.Fatalf("OpenCollectionShared: %v", err)
			}
			if _, err := col.QueryColumnMetadataAggregates(ctx, specs); err != nil {
				b.Fatalf("QueryColumnMetadataAggregates: %v", err)
			}
		}
	})

	b.Run("warmed_by_WarmColumnMetadata", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
			if err := mgr.WarmColumnMetadata(ctx, DefaultWarmColumnMetadataMaxCollections); err != nil {
				b.Fatalf("WarmColumnMetadata: %v", err)
			}
			b.StartTimer()

			col, err := mgr.OpenCollectionShared("hits")
			if err != nil {
				b.Fatalf("OpenCollectionShared: %v", err)
			}
			if _, err := col.QueryColumnMetadataAggregates(ctx, specs); err != nil {
				b.Fatalf("QueryColumnMetadataAggregates: %v", err)
			}
		}
	})
}
