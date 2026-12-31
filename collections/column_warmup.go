package collections

import (
	"context"
	"errors"
	"path/filepath"
	"strings"

	backenddb "treedb.dev/engine/db"
)

const (
	// DefaultWarmColumnMetadataMaxCollections is the default upper bound on
	// the number of non-staging collections inspected during startup metadata
	// warmup when maxCollections <= 0.
	DefaultWarmColumnMetadataMaxCollections = 64
)

// WarmColumnMetadata preloads the collection's active column manifest and,
// when eligible (insert-only typed column generation with a local asset root),
// loads and verifies its compact ColumnGenerationSummary sidecar into the
// process-local summary cache.
//
// WarmColumnMetadata is strictly metadata-only and read-only: it never writes
// to disk, never triggers compaction, and never opens or reads .tca column
// part files. Non-columnar collections, empty collections without an active
// manifest, V2 source-directory collections, remote-segment collections, and
// missing/stale summary sidecars return nil cleanly. A corrupt manifest or a
// corrupt on-disk summary sidecar fails closed with a non-nil error.
func (c *Collection) WarmColumnMetadata(ctx context.Context) error {
	if c == nil {
		return errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.manager != nil && c.manager.isClosing() {
		return backenddb.ErrClosed
	}
	// Native collections warm their catalog handles on OpenCollectionShared
	// and do not own TCS1 physical column manifests or generation summaries.
	if c.nativeJSON != nil || c.db == nil {
		return nil
	}
	if c.db.IsClosing() {
		return backenddb.ErrClosed
	}
	meta := c.currentMeta()
	cs := meta.Options.ColumnStore
	if cs == nil || !cs.Enabled || cs.ActiveManifest == nil {
		return nil
	}
	if cs.ActiveManifest.Format == columnSourceDirectoryFormatV2 {
		return nil
	}

	view, closeView, err := c.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		if errors.Is(err, errColumnPhysicalNoActiveManifest) ||
			strings.Contains(err.Error(), "incremental source directory requires explicit V2 reader") {
			return nil
		}
		return err
	}
	if err := ctx.Err(); err != nil {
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
	return nil
}

// ColumnGenerationSummaryCached reports whether a verified
// ColumnGenerationSummary matching the collection's current active manifest
// identity is already present in the process-local summary cache. Strictly
// in-memory: performs no disk I/O and opens no .tca files.
func (c *Collection) ColumnGenerationSummaryCached() bool {
	if c == nil || c.db == nil || c.nativeJSON != nil {
		return false
	}
	meta := c.currentMeta()
	cs := meta.Options.ColumnStore
	if cs == nil || !cs.Enabled || cs.ActiveManifest == nil || cs.AssetManager == nil {
		return false
	}
	rootDir := c.db.ColumnAssetRootDir()
	if rootDir == "" || cs.AssetManager.Namespace == "" {
		return false
	}
	if cs.ActiveManifest.Generation == 0 || cs.ActiveManifest.Checksum == 0 {
		return false
	}
	cacheKey := columnGenerationSummaryCacheKey{
		cleanRootDir: filepath.Clean(rootDir),
		namespace:    cs.AssetManager.Namespace,
		cipher:       columnAssetCipherForRoot(rootDir),
	}
	summary, stamp, ok := globalColumnGenerationSummaryCache.get(cacheKey)
	if !ok || !stamp.valid || summary == nil {
		return false
	}
	return summary.ManifestGeneration == cs.ActiveManifest.Generation &&
		summary.ActiveManifestChecksum == cs.ActiveManifest.Checksum &&
		summary.SchemaHash == cs.SchemaHash
}

// InvalidateColumnGenerationSummaryCache removes cached ColumnGenerationSummary
// entries for rootDir (or all cached roots when rootDir is empty).
func InvalidateColumnGenerationSummaryCache(rootDir string) {
	globalColumnGenerationSummaryCache.invalidateRoot(rootDir)
}

// WarmColumnMetadata preloads catalog metadata, active column manifests, and
// verified ColumnGenerationSummary sidecars for up to maxCollections existing
// non-staging collections (defaulting to DefaultWarmColumnMetadataMaxCollections
// when maxCollections <= 0).
//
// Warmup is strictly metadata-only and read-only: it never writes to disk,
// never starts background compaction, and never opens or reads .tca column
// part files. Collections that are concurrently dropped, private staging,
// require unavailable RLS policies, or use a column durability profile
// incompatible with the current backend mode are skipped cleanly. Corrupt
// manifests or corrupt on-disk summary sidecars fail closed with an error.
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
		var col *Collection
		if m.nativeJSON != nil {
			col, err = m.OpenCollectionShared(meta.Name)
		} else {
			// Populate the shared write-domain catalog cache without starting
			// background compaction so warmup stays strictly metadata-only and
			// opens zero .tca files.
			col, err = m.openCollectionWithCommandWALIntentAndPrivacy(meta.Name, nil, false)
		}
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
	return nil
}
