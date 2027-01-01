package collections

import (
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"strings"

	backenddb "treedb.dev/engine/db"
)

const (
	// DefaultWarmColumnMetadataMaxCollections is the default upper bound on
	// the number of catalog entries inspected via ListCollectionsBounded during
	// startup metadata warmup when maxCollections <= 0.
	DefaultWarmColumnMetadataMaxCollections = 64

	// Upper bounds on a single collection's manifest scan during startup warmup
	// so unusually huge manifests cannot stall startup past the warmup budget.
	warmColumnMetadataMaxManifestRecords       = 256_000
	warmColumnMetadataMaxManifestBytes   int64 = 64 << 20
)

func (c *Collection) prepareColumnWarmupSnapshotView(
	ctx context.Context,
	enforceBudget bool,
) (columnPhysicalScanSnapshotView, bool, error) {
	if c == nil {
		return columnPhysicalScanSnapshotView{}, false, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return columnPhysicalScanSnapshotView{}, false, err
	}
	if c.manager != nil && c.manager.isClosing() {
		return columnPhysicalScanSnapshotView{}, false, backenddb.ErrClosed
	}
	// Native semantic collections do not own TCS1 physical column manifests or
	// ColumnGenerationSummary sidecars.
	if c.nativeJSON != nil || c.db == nil {
		return columnPhysicalScanSnapshotView{}, false, nil
	}
	if c.db.IsClosing() {
		return columnPhysicalScanSnapshotView{}, false, backenddb.ErrClosed
	}

	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return columnPhysicalScanSnapshotView{}, false, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	if err := ctx.Err(); err != nil {
		return columnPhysicalScanSnapshotView{}, false, err
	}
	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return columnPhysicalScanSnapshotView{}, false, err
	}
	// A collection dropped concurrently after open resolves to (nil, nil) on
	// the snapshot; surface ErrCollectionNotFound so manager warmup skips it.
	if catalog == nil {
		return columnPhysicalScanSnapshotView{}, false, ErrCollectionNotFound
	}
	if err := ctx.Err(); err != nil {
		return columnPhysicalScanSnapshotView{}, false, err
	}

	cfgPtr := catalog.meta.Options.ColumnStore
	if cfgPtr == nil || !cfgPtr.Enabled || cfgPtr.ActiveManifest == nil {
		return columnPhysicalScanSnapshotView{}, false, nil
	}
	if cfgPtr.ActiveManifest.Format == columnSourceDirectoryFormatV2 {
		return columnPhysicalScanSnapshotView{}, false, nil
	}

	collectionName := catalog.meta.Name
	cfg := *cfgPtr
	rootName := catalog.columnManifestRootName
	if rootName == "" && cfg.ManifestRoot != nil {
		rootName = cfg.ManifestRoot.Name
	}
	if rootName == "" {
		rootName = collectionColumnManifestRootName(collectionName)
	}
	rootID := catalog.rootID(rootName)
	if enforceBudget && rootID != 0 {
		if err := validateColumnManifestScanBudget(
			ctx,
			snap,
			rootID,
			warmColumnMetadataMaxManifestRecords,
			warmColumnMetadataMaxManifestBytes,
		); err != nil {
			if errors.Is(err, ErrColumnAssetReachabilityManifestLimit) {
				// Oversized manifest exceeds startup warmup budget; skip cleanly
				// and leave lazy query-time loading to handle it.
				return columnPhysicalScanSnapshotView{}, false, nil
			}
			return columnPhysicalScanSnapshotView{}, false, err
		}
	}

	view, err := c.prepareColumnPhysicalScanSnapshotViewAtSnapshotWithSidecars(
		snap,
		catalog,
		collectionName,
		rootID,
		cfg,
		true,
		columnManifestScanNoSidecars(),
	)
	if err != nil {
		if errors.Is(err, errColumnPhysicalNoActiveManifest) ||
			strings.Contains(err.Error(), "incremental source directory requires explicit V2 reader") {
			return columnPhysicalScanSnapshotView{}, false, nil
		}
		return columnPhysicalScanSnapshotView{}, false, err
	}
	if err := ctx.Err(); err != nil {
		return columnPhysicalScanSnapshotView{}, false, err
	}
	return view, true, nil
}

// WarmColumnMetadata preloads the collection's active column manifest and,
// when eligible (insert-only typed column generation with a local asset root),
// loads and verifies its compact ColumnGenerationSummary sidecar into the
// process-local summary cache.
//
// WarmColumnMetadata is strictly metadata-only and read-only: it never writes
// to disk, never triggers compaction, and never opens or reads .tca column
// part files. Non-columnar collections, empty collections without an active
// manifest, V2 source-directory collections, remote-segment collections,
// manifests exceeding the startup warmup budget, and missing/stale summary
// sidecars return nil cleanly. A corrupt manifest or a corrupt on-disk summary
// sidecar fails closed with a non-nil error.
func (c *Collection) WarmColumnMetadata(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	view, ready, err := c.prepareColumnWarmupSnapshotView(ctx, true)
	if err != nil || !ready {
		return err
	}
	if view.ColumnStoreEnabled &&
		view.MutationParts == 0 &&
		len(view.TypedColumnPartRefs) > 0 &&
		view.ColumnAssetRootDir != "" &&
		view.AssetNamespace != "" {
		if _, _, err := loadColumnGenerationSummaryForView(view); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// ColumnGenerationSummaryCacheSupported reports whether this platform exposes
// stable file-identity stamps (dev/inode + ctime) required by the process-local
// ColumnGenerationSummary cache to preserve fail-closed tamper detection.
// Platforms without stable stamps (such as Windows, where NTFS ChangeTime has
// coarse ~15.6ms granularity) still verify on-disk summary sidecars during
// WarmColumnMetadata and answer queries with zero .tca opens, while
// intentionally skipping process-local summary caching so ColumnGenerationSummaryCached
// returns false.
func ColumnGenerationSummaryCacheSupported() bool {
	// Keep in sync with the Unix stamp build tag:
	// darwin || linux || freebsd || netbsd || openbsd
	// (Go maps GOOS=ios -> darwin and GOOS=android -> linux).
	switch runtime.GOOS {
	case "darwin", "ios", "linux", "android", "freebsd", "netbsd", "openbsd":
		return true
	default:
		return false
	}
}

// ColumnGenerationSummaryCached reports whether a verified
// ColumnGenerationSummary exactly matching the collection's live active
// manifest (generation, manifest checksum, schema hash, parts digest, and
// exact part references) is already present in the process-local summary cache.
// Performs zero .tca opens and zero summary-sidecar disk reads. Always returns
// false on platforms where ColumnGenerationSummaryCacheSupported() is false.
func (c *Collection) ColumnGenerationSummaryCached() bool {
	view, ready, err := c.prepareColumnWarmupSnapshotView(context.Background(), false)
	if err != nil || !ready {
		return false
	}
	if !view.ColumnStoreEnabled ||
		view.MutationParts != 0 ||
		len(view.TypedColumnPartRefs) == 0 ||
		view.Diagnostics.ManifestGeneration == 0 ||
		view.Diagnostics.ActiveManifestChecksum == 0 ||
		view.ColumnAssetRootDir == "" ||
		view.AssetNamespace == "" {
		return false
	}
	cacheKey := columnGenerationSummaryCacheKey{
		cleanRootDir: filepath.Clean(view.ColumnAssetRootDir),
		namespace:    view.AssetNamespace,
		cipher:       columnAssetCipherForRoot(view.ColumnAssetRootDir),
	}
	summary, stamp, ok := globalColumnGenerationSummaryCache.get(cacheKey)
	if !ok || !stamp.valid || summary == nil {
		return false
	}
	expectedDigest := columnGenerationSummaryPartsDigest(view.TypedColumnPartRefs)
	return columnGenerationSummaryMatchesView(summary, view, expectedDigest)
}

// InvalidateColumnGenerationSummaryCache removes cached ColumnGenerationSummary
// entries for rootDir (or all cached roots when rootDir is empty).
func InvalidateColumnGenerationSummaryCache(rootDir string) {
	globalColumnGenerationSummaryCache.invalidateRoot(rootDir)
}

// WarmColumnMetadata preloads catalog metadata, active column manifests, and
// verified ColumnGenerationSummary sidecars for existing non-staging
// collections discovered within the first maxCollections catalog entries
// inspected by ListCollectionsBounded (defaulting to
// DefaultWarmColumnMetadataMaxCollections when maxCollections <= 0).
//
// Warmup is strictly metadata-only and read-only: it never writes to disk,
// never starts background compaction, and never opens or reads .tca column
// part files. Native semantic stores (which do not own TCS1 column manifests)
// return nil immediately without re-importing the physical catalog. Collections
// that are concurrently dropped, private staging, require unavailable RLS
// policies, or use a column durability profile incompatible with the current
// backend mode are skipped cleanly. Corrupt manifests or corrupt on-disk
// summary sidecars fail closed with an error.
func (m *CollectionManager) WarmColumnMetadata(ctx context.Context, maxCollections int) error {
	if m != nil && m.initializationError != nil {
		return m.initializationError
	}
	if m == nil {
		return errCollectionManagerNil
	}
	if m.isClosing() {
		return backenddb.ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Native semantic collections do not own TCS1 physical column manifests or
	// ColumnGenerationSummary sidecars; skip enumerating the native catalog to
	// avoid a redundant full physical catalog import during startup.
	if m.nativeJSON != nil {
		return nil
	}
	if maxCollections <= 0 {
		maxCollections = DefaultWarmColumnMetadataMaxCollections
	}

	metas, _, err := m.ListCollectionsBounded(maxCollections)
	if err != nil {
		return err
	}
	for _, meta := range metas {
		if err := ctx.Err(); err != nil {
			return err
		}
		if meta.PrivateStaging || m.isPrivateStagingCollection(meta.Name) || m.collectionRequiresUnavailableRLS(meta) {
			continue
		}
		// Populate the shared write-domain catalog cache without starting
		// background compaction so warmup stays strictly metadata-only and
		// opens zero .tca files.
		col, err := m.openCollectionWithCommandWALIntentAndPrivacy(meta.Name, nil, false)
		if err != nil {
			if errors.Is(err, ErrCollectionNotFound) || errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
				continue
			}
			return err
		}
		if err := col.WarmColumnMetadata(ctx); err != nil {
			if errors.Is(err, ErrCollectionNotFound) {
				continue
			}
			return err
		}
	}
	return ctx.Err()
}
