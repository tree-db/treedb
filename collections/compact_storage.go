package collections

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/rootpublication"
)

// DefaultTypedStorageCompactPartThreshold is the default live typed-storage
// base part count above which CompactStorage compacts fragmented parts.
const DefaultTypedStorageCompactPartThreshold = 16

const (
	// defaultAutoMaintainTextIndexPassBudget caps how long a single background
	// storage maintenance pass continues rewriting additional debt-gated text_v2
	// indexes before yielding to subsequent ticks.
	defaultAutoMaintainTextIndexPassBudget = 5 * time.Second
	// defaultAutoMaintainTextIndexMaxDuration caps wall-clock rewrite time for
	// any single text_v2 index inside an autonomous background maintenance pass.
	defaultAutoMaintainTextIndexMaxDuration = 10 * time.Second
	// defaultAutoMaintainColumnAssetGCPassBudget caps how long a single
	// background storage maintenance pass continues running debt-gated
	// ColumnAssetGC across additional collections before yielding.
	defaultAutoMaintainColumnAssetGCPassBudget = 5 * time.Second
	// defaultAutoMaintainColumnAssetGCMaxDuration caps wall-clock GC time for
	// any single collection inside an autonomous background maintenance pass.
	defaultAutoMaintainColumnAssetGCMaxDuration = 15 * time.Second
	// defaultAutoMaintainColumnAssetGCMaxAdaptiveDuration caps the adaptive
	// per-collection deadline after consecutive local timeouts on large
	// collections so reachability discovery and reclamation still converge.
	defaultAutoMaintainColumnAssetGCMaxAdaptiveDuration = 2 * time.Minute
	// defaultAutoMaintainVectorIndexMaxDuration caps wall-clock entry and
	// inter-index work for autonomous vector-index maintenance per collection.
	defaultAutoMaintainVectorIndexMaxDuration = 15 * time.Second
	// defaultAutoMaintainDurableFallbackMaxDuration caps wall-clock entry and
	// inter-step work for autonomous durable-fallback advancement.
	defaultAutoMaintainDurableFallbackMaxDuration = 15 * time.Second
	// defaultAutoMaintainStandaloneRewriteMaxDuration caps pre-publish work
	// for autonomous standalone mixed/unknown-segment rewrites while leaving
	// post-publish serving restoration bound to the outer maintenance context.
	defaultAutoMaintainStandaloneRewriteMaxDuration = 2 * time.Minute
)

// CompactStorageOptions controls collection-aware storage compaction.
type CompactStorageOptions = backenddb.CompactStorageOptions

// TypedStorageCompactionStats summarizes typed-storage asset debt and
// maintenance actions performed for one collection during CompactStorage.
type TypedStorageCompactionStats struct {
	Enabled bool `json:"enabled,omitempty"`

	MutationPartsBefore         int   `json:"mutation_parts_before,omitempty"`
	LivePartsBefore             int   `json:"live_parts_before,omitempty"`
	PartCompactionNeeded        bool  `json:"part_compaction_needed,omitempty"`
	RewriteEligibleSegments     int   `json:"rewrite_eligible_segments,omitempty"`
	RewriteReclaimableBytes     int64 `json:"rewrite_reclaimable_bytes,omitempty"`
	GCReclaimableSegmentsBefore int   `json:"gc_reclaimable_segments_before,omitempty"`
	GCReclaimableBytesBefore    int64 `json:"gc_reclaimable_bytes_before,omitempty"`
	ColumnAssetsTotalBytes      int64 `json:"column_assets_total_bytes,omitempty"`
	HasHiddenPinnedDebt         bool  `json:"has_hidden_pinned_debt,omitempty"`

	PartsCompacted           bool  `json:"parts_compacted,omitempty"`
	VectorIndexesRebuilt     int   `json:"vector_indexes_rebuilt,omitempty"`
	RewriteSegmentsRewritten int   `json:"rewrite_segments_rewritten,omitempty"`
	RewriteBytesCopied       int64 `json:"rewrite_bytes_copied,omitempty"`
	DurableFallbackAdvanced  bool  `json:"durable_fallback_advanced,omitempty"`
	GCSegmentsDeleted        int   `json:"gc_segments_deleted,omitempty"`
	GCBytesDeleted           int64 `json:"gc_bytes_deleted,omitempty"`

	MutationPartsAfter             int   `json:"mutation_parts_after,omitempty"`
	LivePartsAfter                 int   `json:"live_parts_after,omitempty"`
	RemainingPartCompactionDebt    bool  `json:"remaining_part_compaction_debt,omitempty"`
	RemainingRewriteSegments       int   `json:"remaining_rewrite_segments,omitempty"`
	RemainingRewriteBytes          int64 `json:"remaining_rewrite_bytes,omitempty"`
	RemainingGCSegments            int   `json:"remaining_gc_segments,omitempty"`
	RemainingGCBytes               int64 `json:"remaining_gc_bytes,omitempty"`
	RemoteImmutableSkippedSegments int   `json:"remote_immutable_skipped_segments,omitempty"`
	RemoteImmutableSkippedBytes    int64 `json:"remote_immutable_skipped_bytes,omitempty"`
}

// HasDebt reports whether this typed-storage collection still has remaining
// part-compaction, mixed-segment rewrite, or segment-reclamation debt.
func (s TypedStorageCompactionStats) HasDebt() bool {
	if !s.Enabled {
		return false
	}
	return s.RemainingPartCompactionDebt ||
		s.RemainingRewriteSegments > 0 ||
		s.RemainingRewriteBytes > 0 ||
		s.RemainingGCSegments > 0 ||
		s.RemainingGCBytes > 0
}

// CompactStorageStats summarizes collection root-overlay compaction,
// typed-storage asset maintenance, and the underlying TreeDB storage
// compaction report.
type CompactStorageStats struct {
	RootOverlays map[string]CollectionRootOverlayCompactionStats `json:"root_overlays,omitempty"`
	TypedStorage map[string]TypedStorageCompactionStats          `json:"typed_storage,omitempty"`
	Storage      backenddb.CompactStorageStats                   `json:"storage"`
}

// HasDebt reports whether collection-aware storage compaction still has
// remaining debt.
func (s CompactStorageStats) HasDebt() bool {
	if !s.Storage.RemainingDebt.Empty() {
		return true
	}
	for _, ts := range s.TypedStorage {
		if ts.HasDebt() {
			return true
		}
	}
	return false
}

// CompactStoragePlan reports collection-aware storage compaction debt without
// folding root overlays or mutating storage.
func (c *Collection) CompactStoragePlan(ctx context.Context, opts CompactStorageOptions) (CompactStorageStats, error) {
	opts.DryRun = true
	return c.CompactStorage(ctx, opts)
}

// CompactStorage folds this collection's root overlays, compacts fragmented
// typed-storage parts and reclaims superseded segments, and then runs the
// recommended full TreeDB storage compaction sequence.
func (c *Collection) CompactStorage(ctx context.Context, opts CompactStorageOptions) (CompactStorageStats, error) {
	var stats CompactStorageStats
	if c == nil {
		return stats, errCollectionNil
	}
	if c.db == nil {
		return stats, errCollectionDBNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if opts.DryRun {
		tsStats, err := c.planTypedStorageCompaction(ctx)
		if err != nil {
			return stats, err
		}
		if tsStats.Enabled {
			stats.TypedStorage = map[string]TypedStorageCompactionStats{
				c.currentMeta().Name: tsStats,
			}
		}
		storage, err := c.db.CompactStoragePlan(ctx, backenddb.CompactStorageOptions(opts))
		stats.Storage = storage
		return stats, err
	}
	// A nested column compaction or asset rewrite can wake deferred
	// maintenance on release. Keep the outer scope through vector rebuild,
	// segment reclamation and backend leaf sealing.
	defer c.db.BeginBulkIngest()()
	if err := c.db.WaitBackgroundStorageMaintenanceIdle(ctx); err != nil {
		return stats, err
	}
	rootResult, err := c.compactRootOverlays(ctx)
	if err != nil {
		return stats, err
	}
	colName := c.currentMeta().Name
	stats.RootOverlays = map[string]CollectionRootOverlayCompactionStats{
		colName: rootResult.stats,
	}
	tsStats, err := c.compactTypedStorage(ctx, opts)
	if tsStats.Enabled {
		stats.TypedStorage = map[string]TypedStorageCompactionStats{
			colName: tsStats,
		}
	}
	var blockedErr error
	if err != nil {
		if !errors.Is(err, errInsertOnlyRecompressBlocked) {
			return stats, err
		}
		blockedErr = err
	}
	needCheckpoint := rootResult.systemRootID != 0 ||
		(!tsStats.DurableFallbackAdvanced && (tsStats.PartsCompacted || tsStats.VectorIndexesRebuilt > 0 || tsStats.RewriteSegmentsRewritten > 0))
	if needCheckpoint {
		if err := checkpointBackendAllowingStaleCleanupProof(c.db); err != nil {
			return stats, err
		}
	}
	if blockedErr != nil {
		return stats, blockedErr
	}
	storage, err := c.db.CompactStorage(ctx, backenddb.CompactStorageOptions(opts))
	if err != nil {
		return stats, err
	}
	stats.Storage = storage
	return stats, nil
}

// CompactStoragePlan reports collection-manager storage compaction debt without
// folding root overlays or mutating storage.
func (m *CollectionManager) CompactStoragePlan(ctx context.Context, opts CompactStorageOptions) (CompactStorageStats, error) {
	opts.DryRun = true
	return m.CompactStorage(ctx, opts)
}

// CompactStorage folds root overlays and compacts typed-storage assets for all
// known collections, and then runs the recommended full TreeDB storage
// compaction sequence.
func (m *CollectionManager) CompactStorage(ctx context.Context, opts CompactStorageOptions) (CompactStorageStats, error) {
	var stats CompactStorageStats
	if m == nil {
		return stats, errCollectionManagerNil
	}
	if m.db == nil {
		return stats, errCollectionDBNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if opts.DryRun {
		metas, err := m.ListCollections()
		if err != nil {
			return stats, err
		}
		for _, meta := range metas {
			if err := ctx.Err(); err != nil {
				return stats, err
			}
			if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled {
				continue
			}
			collection, err := m.OpenCollection(meta.Name)
			if err != nil {
				return stats, err
			}
			tsStats, err := collection.planTypedStorageCompaction(ctx)
			if err != nil {
				return stats, err
			}
			if tsStats.Enabled {
				if stats.TypedStorage == nil {
					stats.TypedStorage = make(map[string]TypedStorageCompactionStats)
				}
				stats.TypedStorage[meta.Name] = tsStats
			}
		}
		storage, err := m.db.CompactStoragePlan(ctx, backenddb.CompactStorageOptions(opts))
		stats.Storage = storage
		return stats, err
	}
	// As in Collection.CompactStorage, defer autonomous maintenance for
	// the entire foreground pass, including the gaps between collections.
	defer m.db.BeginBulkIngest()()
	if err := m.db.WaitBackgroundStorageMaintenanceIdle(ctx); err != nil {
		return stats, err
	}
	metas, err := m.ListCollections()
	if err != nil {
		return stats, err
	}
	stats.RootOverlays = make(map[string]CollectionRootOverlayCompactionStats, len(metas))
	rootResults := make([]collectionRootOverlayCompactionResult, 0, len(metas))
	typedStorageMutatedWithoutCheckpoint := false
	var blockedErr error
	for _, meta := range metas {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		collection, err := m.OpenCollection(meta.Name)
		if err != nil {
			return stats, err
		}
		rootResult, err := collection.compactRootOverlays(ctx)
		if err != nil {
			return stats, err
		}
		stats.RootOverlays[meta.Name] = rootResult.stats
		rootResults = append(rootResults, rootResult)
		if meta.Options.ColumnStore != nil && meta.Options.ColumnStore.Enabled {
			tsStats, err := collection.compactTypedStorage(ctx, opts)
			if tsStats.Enabled {
				if stats.TypedStorage == nil {
					stats.TypedStorage = make(map[string]TypedStorageCompactionStats)
				}
				stats.TypedStorage[meta.Name] = tsStats
				if !tsStats.DurableFallbackAdvanced && (tsStats.PartsCompacted || tsStats.VectorIndexesRebuilt > 0 || tsStats.RewriteSegmentsRewritten > 0) {
					typedStorageMutatedWithoutCheckpoint = true
				}
			}
			if err != nil {
				if !errors.Is(err, errInsertOnlyRecompressBlocked) {
					return stats, err
				}
				if blockedErr == nil {
					blockedErr = err
				}
			}
		}
	}
	if err := checkpointCollectionCompactStorageFoldedRoots(m.db, rootResults...); err != nil {
		return stats, err
	}
	if typedStorageMutatedWithoutCheckpoint {
		if err := checkpointBackendAllowingStaleCleanupProof(m.db); err != nil {
			return stats, err
		}
	}
	if blockedErr != nil {
		return stats, blockedErr
	}
	storage, err := m.db.CompactStorage(ctx, backenddb.CompactStorageOptions(opts))
	if err != nil {
		return stats, err
	}
	stats.Storage = storage
	return stats, nil
}

type typedStorageManifestSummary struct {
	enabled                bool
	hasActiveManifest      bool
	hasCapturedGraphBase   bool
	staleEmptyCapturedBase bool
	mutationParts          int
	liveParts              int
	liveRows               int
	partCompactionNeeded   bool
	assetNamespace         string
}

func (c *Collection) inspectTypedStorageManifestSummary(ctx context.Context) (typedStorageManifestSummary, error) {
	if err := ctx.Err(); err != nil {
		return typedStorageManifestSummary{}, err
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return typedStorageManifestSummary{}, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	if err != nil {
		return typedStorageManifestSummary{}, err
	}
	if catalog == nil {
		return typedStorageManifestSummary{}, errCollectionNotFound
	}
	cfg := catalog.meta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled {
		return typedStorageManifestSummary{enabled: false}, nil
	}
	if cfg.ActiveManifest == nil || cfg.RecoveryAuthoritativeManifest == nil || cfg.AssetManager == nil {
		return typedStorageManifestSummary{enabled: true, hasActiveManifest: false}, nil
	}
	rootName := collectionColumnManifestRootName(catalog.meta.Name)
	if cfg.ManifestRoot != nil && cfg.ManifestRoot.Name != "" {
		rootName = cfg.ManifestRoot.Name
	}
	baseRoot := catalog.rootID(rootName)
	if baseRoot == 0 {
		return typedStorageManifestSummary{enabled: true, hasActiveManifest: false}, nil
	}
	records, err := loadColumnManifestRecordsFromRoot(snap, baseRoot)
	if err != nil {
		return typedStorageManifestSummary{}, err
	}
	manifest, err := decodeColumnManifestSnapshotForScan(records)
	if err != nil {
		return typedStorageManifestSummary{}, err
	}

	mutationParts := 0
	if cfg.PhysicalMutationParts > uint64(maxCollectionInt) {
		mutationParts = maxCollectionInt
	} else {
		mutationParts = int(cfg.PhysicalMutationParts)
	}
	livePartGens := make(map[uint64]struct{})
	for _, rec := range records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return typedStorageManifestSummary{}, err
		}
		if part.PartRole == ColumnManifestPartRoleTombstone || part.PartRole == ColumnManifestPartRoleDelta {
			if mutationParts == 0 {
				mutationParts++
			}
			continue
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage {
			livePartGens[part.AssetRef.Generation] = struct{}{}
		}
	}

	liveParts := len(livePartGens)
	partCompactionNeeded := mutationParts > 0
	if !partCompactionNeeded && liveParts > DefaultTypedStorageCompactPartThreshold {
		if c.nativeJSON != nil {
			// Native handles rewrite on MergeInsertOnlyParts when multiple data
			// generations exist and do not use the ordinary window planner.
			partCompactionNeeded = true
		} else {
			state := columnStoreCompactionState{
				snap:     snap,
				catalog:  catalog,
				meta:     catalog.meta,
				cfg:      *cfg,
				rootName: rootName,
				baseRoot: baseRoot,
				manifest: manifest,
				records:  records,
			}
			if state.cfg.SchemaEvolved && state.cfg.RetainedPayload == ColumnRetainedPayloadFull && len(state.cfg.Columns) > 1 {
				preEvolGens, preErr := c.columnStoreCompactionPreEvolutionGenerationsFromDisk(state, "")
				if preErr != nil {
					return typedStorageManifestSummary{}, preErr
				}
				partCompactionNeeded = len(preEvolGens) > 0
			}
			if !partCompactionNeeded {
				useCompactBucketMerge := false
				if len(cfg.AggregateMetadata) == 0 && columnStoreHasTypedColumnPartOwners(*cfg) {
					if _, expectedRowCols, _, routeErr := state.buildInsertOnlyColumnRoutes(); routeErr == nil && expectedRowCols == 0 {
						useCompactBucketMerge = true
					}
				}
				targetRows, maxWindowMemBytes, estimateWindowMem := resolveInsertOnlyAutoWindowPlanParamsWithInputs(
					manifest.RowCount,
					cfg.Columns,
					useCompactBucketMerge,
					0,
					resolveGlobalSortRawAutoTotalBudgetBytes(),
				)
				windows, blocked, hasMut, err := planInsertOnlyCompactionMergeWindowsWithBlocked(records, targetRows, false, nil, maxWindowMemBytes, estimateWindowMem)
				if err != nil {
					return typedStorageManifestSummary{}, err
				}
				partCompactionNeeded = hasMut || len(windows) > 0 || len(blocked) > 0
			}
		}
	}

	var capturedBaseGen uint64
	if catalog.typedGraphBase != nil {
		if baseCfg := catalog.typedGraphBase.meta.Options.ColumnStore; baseCfg != nil && baseCfg.ActiveManifest != nil {
			capturedBaseGen = baseCfg.ActiveManifest.Generation
		}
	}
	staleEmptyCapturedBase := manifest.RowCount == 0 && capturedBaseGen != 0 && capturedBaseGen != cfg.ActiveManifest.Generation

	return typedStorageManifestSummary{
		enabled:                true,
		hasActiveManifest:      true,
		hasCapturedGraphBase:   catalog.typedGraphBase != nil,
		staleEmptyCapturedBase: staleEmptyCapturedBase,
		mutationParts:          mutationParts,
		liveParts:              liveParts,
		liveRows:               manifest.RowCount,
		partCompactionNeeded:   partCompactionNeeded,
		assetNamespace:         cfg.AssetManager.Namespace,
	}, nil
}

func (c *Collection) planTypedStorageCompaction(ctx context.Context) (TypedStorageCompactionStats, error) {
	summary, err := c.inspectTypedStorageManifestSummary(ctx)
	if err != nil || !summary.enabled {
		return TypedStorageCompactionStats{Enabled: summary.enabled}, err
	}
	stats := TypedStorageCompactionStats{
		Enabled:                     true,
		MutationPartsBefore:         summary.mutationParts,
		LivePartsBefore:             summary.liveParts,
		PartCompactionNeeded:        summary.partCompactionNeeded,
		MutationPartsAfter:          summary.mutationParts,
		LivePartsAfter:              summary.liveParts,
		RemainingPartCompactionDebt: summary.partCompactionNeeded,
	}
	if !summary.hasActiveManifest {
		return stats, nil
	}

	var (
		gcDry       ColumnAssetGCStats
		gcDryStale  bool
		gcHasPinned bool
	)
	rootDir := c.db.ColumnAssetRootDir()
	assetNamespace := summary.assetNamespace
	if assetNamespace == "" {
		assetNamespace = c.columnAssetNamespace()
	}
	const maxStaleDryPlanRetries = 2
	for attempt := 0; attempt <= maxStaleDryPlanRetries; attempt++ {
		seqBefore := columnAssetActiveBuildsSeq.Load()
		activeBefore := activeColumnAssetBuildCount(rootDir, assetNamespace)
		gcDry, err = c.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
		if err != nil {
			return stats, err
		}
		activeAfter := activeColumnAssetBuildCount(rootDir, assetNamespace)
		seqAfter := columnAssetActiveBuildsSeq.Load()
		if gcDry.SegmentsEligible == 0 && gcDry.BytesEligible == 0 {
			gcDryStale = false
			gcHasPinned = false
			break
		}
		currentCommitSeq, currentSystemRoot := dbCommitSeqAndSystemRoot(c.db)
		if currentCommitSeq != gcDry.Plan.PlanCommitSeq || currentSystemRoot != gcDry.Plan.SystemRoot {
			// A concurrent foreground publish (e.g. InsertBatch or RebuildVectorIndex)
			// committed between snapshot capture and disk scan, making newly published
			// live .tca files appear unreferenced against the older PlanCommitSeq.
			gcDryStale = true
			continue
		}
		if activeBefore > 0 || activeAfter > 0 {
			pinned, pinStale, pinErr := c.filterNonRecoverablePinnedDryRunGC(ctx, &gcDry)
			if pinErr != nil {
				return stats, pinErr
			}
			if pinStale {
				gcDryStale = true
				continue
			}
			gcDryStale = false
			gcHasPinned = pinned
			break
		}
		if seqBefore != seqAfter {
			// A column-asset build started and exited (e.g. aborted and cleaned
			// up) inside the dry-run scan window without advancing CommitSeq.
			// Re-plan instead of reporting a phantom transient candidate.
			gcDryStale = true
			continue
		}
		gcDryStale = false
		gcHasPinned = false
		break
	}
	if gcDryStale {
		// Continuous commits outpaced bounded dry-run retries: suppress
		// unverified phantom GC candidates and mark hidden pinned debt so the
		// worker stays awake without arming clean-latch or no-progress backoff.
		gcDry.SegmentsEligible = 0
		gcDry.BytesEligible = 0
		gcHasPinned = true
	}
	stats.GCReclaimableSegmentsBefore = gcDry.SegmentsEligible
	stats.GCReclaimableBytesBefore = gcDry.BytesEligible
	stats.ColumnAssetsTotalBytes = gcDry.Plan.Segments.BytesTotal
	stats.HasHiddenPinnedDebt = gcHasPinned ||
		gcDry.Plan.Sources.PinnedRefs > 0 ||
		gcDry.Plan.Sources.MappedResourcePins > 0 ||
		gcDry.Plan.Sources.PreparedRefs > 0 ||
		gcDry.Plan.Sources.PreparedQueryRefs > 0 ||
		gcDry.Plan.MappedResources.ActiveHandles > 0
	stats.RemainingGCSegments = gcDry.SegmentsEligible
	stats.RemainingGCBytes = gcDry.BytesEligible
	stats.RemoteImmutableSkippedSegments = gcDry.RemoteImmutableSkippedSegments
	stats.RemoteImmutableSkippedBytes = gcDry.RemoteImmutableSkippedBytes

	allowEvacuateUnknown := summary.liveRows > 0 && c.nativeJSON == nil && ordinaryColumnStableAuthorityEnabled()
	evacuateUnknown := allowEvacuateUnknown && !gcDry.Plan.Complete && gcDry.Plan.Segments.Unknown > 0
	if !gcDryStale && ((gcDry.Plan.Complete && gcDry.Plan.Segments.Mixed > 0) || evacuateUnknown) {
		rwDry, err := c.columnAssetRewriteWithOptions(ctx, columnAssetRewriteOptions{
			ColumnAssetRewriteOptions: ColumnAssetRewriteOptions{DryRun: true},
			evacuateUnknownSegments:   allowEvacuateUnknown,
		})
		if err != nil {
			return stats, err
		}
		stats.RewriteEligibleSegments = rwDry.SegmentsEligible
		stats.RewriteReclaimableBytes = rwDry.BytesReclaimable
		stats.RemainingRewriteSegments = rwDry.SegmentsEligible
		stats.RemainingRewriteBytes = rwDry.BytesReclaimable
	}
	if !stats.RemainingPartCompactionDebt && summary.staleEmptyCapturedBase {
		stats.RemainingPartCompactionDebt = true
	}
	return stats, nil
}

type columnAssetActiveBuildKey struct {
	rootDir   string
	namespace string
}

var (
	columnAssetActiveBuildsTotal atomic.Int64
	columnAssetActiveBuildsSeq   atomic.Uint64
	columnAssetActiveBuildsMu    sync.Mutex
	columnAssetActiveBuilds      = make(map[columnAssetActiveBuildKey]int)
)

func enterActiveColumnAssetBuild(rootDir, namespace string) func() {
	if rootDir == "" || namespace == "" {
		return nil
	}
	key := columnAssetActiveBuildKey{rootDir: filepath.Clean(rootDir), namespace: namespace}
	columnAssetActiveBuildsMu.Lock()
	columnAssetActiveBuilds[key]++
	columnAssetActiveBuildsTotal.Add(1)
	columnAssetActiveBuildsSeq.Add(1)
	columnAssetActiveBuildsMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			columnAssetActiveBuildsMu.Lock()
			if n := columnAssetActiveBuilds[key] - 1; n <= 0 {
				delete(columnAssetActiveBuilds, key)
			} else {
				columnAssetActiveBuilds[key] = n
			}
			columnAssetActiveBuildsTotal.Add(-1)
			columnAssetActiveBuildsMu.Unlock()
		})
	}
}

func activeColumnAssetBuildCount(rootDir, namespace string) int {
	if rootDir == "" || namespace == "" || columnAssetActiveBuildsTotal.Load() == 0 {
		return 0
	}
	key := columnAssetActiveBuildKey{rootDir: filepath.Clean(rootDir), namespace: namespace}
	columnAssetActiveBuildsMu.Lock()
	n := columnAssetActiveBuilds[key]
	columnAssetActiveBuildsMu.Unlock()
	return n
}

func (c *Collection) columnAssetNamespace() string {
	if c == nil {
		return ""
	}
	meta := c.Meta()
	if meta.Options.ColumnStore == nil || meta.Options.ColumnStore.AssetManager == nil {
		return ""
	}
	return meta.Options.ColumnStore.AssetManager.Namespace
}

func (c *Collection) enterActiveColumnAssetBuild() func() {
	if c == nil || c.db == nil {
		return nil
	}
	return enterActiveColumnAssetBuild(c.db.ColumnAssetRootDir(), c.columnAssetNamespace())
}

// filterNonRecoverablePinnedDryRunGC suppresses dry-run GC candidates observed
// while an active column-asset build/publish is in flight in this namespace and
// the candidate is held by an active stable-resource identity pin while absent
// from every recoverable root. Candidates retained by recoverable roots (or
// CommandWAL-pinned superseded segments on quiescent DBs when no active build
// is running) remain eligible so CompactStorage and background maintenance
// reclaim them normally.
func (c *Collection) filterNonRecoverablePinnedDryRunGC(ctx context.Context, gcDry *ColumnAssetGCStats) (hasPinned bool, stale bool, err error) {
	if c == nil || c.db == nil || gcDry == nil || gcDry.SegmentsEligible == 0 {
		return false, false, nil
	}
	registry := c.db.StableResourceIdentityPinRegistry()
	if registry == nil || registry.ActivePins() == 0 {
		return false, false, nil
	}
	gcDryDet, err := c.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true, SegmentDetails: true})
	if err != nil {
		return false, false, err
	}
	if gcDryDet.SegmentsEligible == 0 && gcDryDet.BytesEligible == 0 {
		*gcDry = gcDryDet
		return false, false, nil
	}
	currentCommitSeq, currentSystemRoot := dbCommitSeqAndSystemRoot(c.db)
	if currentCommitSeq != gcDryDet.Plan.PlanCommitSeq || currentSystemRoot != gcDryDet.Plan.SystemRoot {
		return false, true, nil
	}
	anyPinned := false
	for _, entry := range gcDryDet.Plan.SegmentEntries {
		if entry.Status == ColumnAssetReachabilitySegmentReclaimable && registry.PinCount(entry.plannedChildIdentity) > 0 {
			anyPinned = true
			break
		}
	}
	if !anyPinned {
		*gcDry = gcDryDet
		return false, false, nil
	}
	recoverableRoots, err := c.db.CaptureRecoverableRootSetForInspection(ctx)
	if err != nil {
		if errors.Is(err, backenddb.ErrRecoverableRootSetStale) {
			return false, true, nil
		}
		return false, false, err
	}
	defer recoverableRoots.Release()
	recoverablePinnedMaxEnds, err := c.pinRecoverableColumnAssetSegmentsWithMaxEnds(ctx, recoverableRoots, nil, ColumnAssetGCOptions{}, gcDryDet.Plan.Namespace)
	if err != nil {
		if errors.Is(err, backenddb.ErrRecoverableRootSetStale) {
			return false, true, nil
		}
		return false, false, err
	}
	if err := recoverableRoots.Revalidate(); err != nil {
		if errors.Is(err, backenddb.ErrRecoverableRootSetStale) {
			return false, true, nil
		}
		return false, false, err
	}
	currentCommitSeq, currentSystemRoot = dbCommitSeqAndSystemRoot(c.db)
	if currentCommitSeq != gcDryDet.Plan.PlanCommitSeq || currentSystemRoot != gcDryDet.Plan.SystemRoot {
		return false, true, nil
	}
	namespace, err := columnAssetManagerNamespaceForRoot(c.db.ColumnAssetRootDir(), gcDryDet.Plan.Namespace)
	if err != nil {
		return false, false, err
	}
	var eligibleSegs int
	var eligibleBytes int64
	for _, entry := range gcDryDet.Plan.SegmentEntries {
		if !columnAssetGCSegmentEligibleForDelete(namespace.SegmentDir, entry) {
			continue
		}
		_, inRecoverable := recoverablePinnedMaxEnds[entry.FileID]
		if !inRecoverable && registry.PinCount(entry.plannedChildIdentity) > 0 {
			hasPinned = true
			continue
		}
		eligibleSegs++
		eligibleBytes += entry.Bytes
	}
	gcDryDet.SegmentsEligible = eligibleSegs
	gcDryDet.BytesEligible = eligibleBytes
	*gcDry = gcDryDet
	return hasPinned, false, nil
}

func (c *Collection) builtColumnGraphVectorIndexNames(ctx context.Context) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return nil, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	if err != nil {
		return nil, err
	}
	if catalog == nil {
		return nil, errCollectionNotFound
	}
	cfg := catalog.meta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled || cfg.ActiveManifest == nil {
		return nil, nil
	}
	rootName := collectionColumnManifestRootName(catalog.meta.Name)
	if cfg.ManifestRoot != nil && cfg.ManifestRoot.Name != "" {
		rootName = cfg.ManifestRoot.Name
	}
	baseRoot := catalog.rootID(rootName)
	if baseRoot == 0 {
		return nil, nil
	}
	records, err := loadColumnManifestRecordsFromRoot(snap, baseRoot)
	if err != nil {
		return nil, err
	}
	var built []string
	for _, def := range catalog.meta.VectorIndexes {
		if def.Strategy != VectorIndexStrategyColumnGraph {
			continue
		}
		if _, ok := findColumnVectorGraphManifestRecord(records, def.Name); ok {
			built = append(built, def.Name)
		}
	}
	return built, nil
}

func (c *Collection) runColumnAssetGCWithStaleRetry(ctx context.Context, opts ColumnAssetGCOptions) (ColumnAssetGCStats, error) {
	const maxAttempts = 3
	var lastStats ColumnAssetGCStats
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return lastStats, err
		}
		lastStats, lastErr = c.ColumnAssetGC(ctx, opts)
		if lastErr == nil {
			return lastStats, nil
		}
		if lastStats.SegmentsDeleted > 0 || (!errors.Is(lastErr, ErrColumnAssetGCPlanStale) && !errors.Is(lastErr, backenddb.ErrRecoverableRootSetStale)) {
			return lastStats, lastErr
		}
	}
	return lastStats, lastErr
}

// testBeforeCompactTypedStorageRewriteHook is an optional test-only hook invoked
// right before destructive rewrite inside compactTypedStorageWithOptions.
var testBeforeCompactTypedStorageRewriteHook atomic.Pointer[func(*Collection)]

func (c *Collection) beginForegroundAutoMaintainTypedCompactPreempt() func() {
	if c == nil {
		return func() {}
	}
	coord := c.collectionSchemaCoordinator()
	if coord == nil {
		return func() {}
	}
	coord.autoMaintainTypedCompactMu.Lock()
	coord.autoMaintainTypedCompactPreempts++
	slot := coord.autoMaintainTypedCompactActive
	if slot != nil {
		slot.preempted.Store(true)
	}
	coord.autoMaintainTypedCompactMu.Unlock()
	if slot != nil && slot.cancel != nil {
		slot.cancel()
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			coord.autoMaintainTypedCompactMu.Lock()
			if coord.autoMaintainTypedCompactPreempts > 0 {
				coord.autoMaintainTypedCompactPreempts--
			}
			coord.autoMaintainTypedCompactMu.Unlock()
		})
	}
}

func (c *Collection) enterAutoMaintainTypedCompact(ctx context.Context, cancel context.CancelFunc) (*autoMaintainTypedCompactSlot, bool) {
	if c == nil {
		return nil, false
	}
	coord := c.collectionSchemaCoordinator()
	if coord == nil {
		return nil, false
	}
	coord.autoMaintainTypedCompactMu.Lock()
	defer coord.autoMaintainTypedCompactMu.Unlock()
	if coord.autoMaintainTypedCompactPreempts > 0 {
		return nil, true
	}
	slot := &autoMaintainTypedCompactSlot{
		ctx:    ctx,
		cancel: cancel,
	}
	coord.autoMaintainTypedCompactActive = slot
	return slot, false
}

func (c *Collection) leaveAutoMaintainTypedCompact(slot *autoMaintainTypedCompactSlot) {
	if c == nil || slot == nil {
		return
	}
	coord := c.collectionSchemaCoordinator()
	if coord == nil {
		return
	}
	coord.autoMaintainTypedCompactMu.Lock()
	if coord.autoMaintainTypedCompactActive == slot {
		coord.autoMaintainTypedCompactActive = nil
	}
	coord.autoMaintainTypedCompactMu.Unlock()
}

func (c *Collection) compactTypedStorage(ctx context.Context, opts CompactStorageOptions) (TypedStorageCompactionStats, error) {
	return c.compactTypedStorageWithOptions(ctx, opts, false, 0)
}

func (c *Collection) compactTypedStorageWithOptions(ctx context.Context, opts CompactStorageOptions, skipStandaloneGC bool, rewriteLockTimeout time.Duration) (TypedStorageCompactionStats, error) {
	return c.compactTypedStorageWithContexts(ctx, ctx, opts, skipStandaloneGC, rewriteLockTimeout)
}

func (c *Collection) compactTypedStorageWithContexts(ctx, postPublishRestoreCtx context.Context, opts CompactStorageOptions, skipStandaloneGC bool, rewriteLockTimeout time.Duration) (TypedStorageCompactionStats, error) {
	if err := c.flushBufferedWrites(); err != nil {
		return TypedStorageCompactionStats{}, err
	}
	summary, err := c.inspectTypedStorageManifestSummary(ctx)
	if err != nil || !summary.enabled {
		return TypedStorageCompactionStats{Enabled: summary.enabled}, err
	}
	var stats TypedStorageCompactionStats
	if skipStandaloneGC {
		stats = TypedStorageCompactionStats{
			Enabled:                     true,
			MutationPartsBefore:         summary.mutationParts,
			LivePartsBefore:             summary.liveParts,
			PartCompactionNeeded:        summary.partCompactionNeeded,
			MutationPartsAfter:          summary.mutationParts,
			LivePartsAfter:              summary.liveParts,
			RemainingPartCompactionDebt: summary.partCompactionNeeded,
		}
	} else {
		before, err := c.planTypedStorageCompaction(ctx)
		if err != nil {
			return before, err
		}
		stats = before
	}
	if !summary.hasActiveManifest {
		return stats, nil
	}

	stats.RemainingPartCompactionDebt = false
	stats.RemainingRewriteSegments = 0
	stats.RemainingRewriteBytes = 0
	stats.RemainingGCSegments = 0
	stats.RemainingGCBytes = 0

	var allSuperseded []ColumnAssetRef
	var loadedVectorIndexes []string
	var partialBlockedErr error

	if stats.PartCompactionNeeded {
		loadedVectorIndexes, err = c.builtColumnGraphVectorIndexNames(ctx)
		if err != nil {
			return stats, err
		}
		compactStats, err := c.columnStoreCompactWithLockTimeout(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
		}, rewriteLockTimeout)
		if err != nil {
			if errors.Is(err, errInsertOnlyRecompressBlocked) {
				stats.PartsCompacted = compactStats.Compacted
				stats.RemainingPartCompactionDebt = true
				allSuperseded = append(allSuperseded, compactStats.SupersededRefs...)
				// Preserve foreground rewrite/GC eligibility even when no
				// parts compacted; return the blocked error after cleanup.
				partialBlockedErr = err
			} else {
				return stats, err
			}
		} else {
			stats.PartsCompacted = compactStats.Compacted
			allSuperseded = append(allSuperseded, compactStats.SupersededRefs...)
		}
	}

	// When called from autonomous background maintenance (skipStandaloneGC=true)
	// with no part compaction and no stale empty captured base, avoid running
	// unbudgeted GC dry-run scans here; standalone GC discovery is routed
	// exclusively through the budgeted, cursor-rotated autoMaintainColumnAssetGCPass.
	if skipStandaloneGC && !stats.PartsCompacted && !summary.staleEmptyCapturedBase {
		return stats, nil
	}

	// Release stale prepared search handles so superseded graph mmaps cannot
	// pin old segments during mixed-segment rewrite or GC.
	c.closeCollectionAndSiblingVectorIndexPreparedSearchCaches()
	if hookPtr := testBeforeCompactTypedStorageRewriteHook.Load(); hookPtr != nil && *hookPtr != nil {
		(*hookPtr)(c)
	}

	// Evacuate live refs out of mixed or unknown-prefix segments before
	// rebuilding vector indexes so BaseManifestChecksum and base-part
	// FileID/Offset are final when TCMG/TVIS are generated. Using streaming
	// ColumnAssetRewrite keeps memory O(max single asset) instead of
	// materializing all live rows of the collection into RAM.
	gcDry, err := c.ColumnAssetGC(ctx, ColumnAssetGCOptions{
		DryRun:        true,
		CandidateRefs: allSuperseded,
	})
	if err != nil {
		return stats, err
	}
	allowEvacuateUnknown := summary.liveRows > 0 && c.nativeJSON == nil && ordinaryColumnStableAuthorityEnabled()
	evacuateUnknown := allowEvacuateUnknown && !gcDry.Plan.Complete && gcDry.Plan.Segments.Unknown > 0
	if (gcDry.Plan.Complete && gcDry.Plan.Segments.Mixed > 0) || evacuateUnknown {
		rwDry, err := c.columnAssetRewriteWithOptions(ctx, columnAssetRewriteOptions{
			ColumnAssetRewriteOptions: ColumnAssetRewriteOptions{
				DryRun:        true,
				CandidateRefs: allSuperseded,
			},
			evacuateUnknownSegments: allowEvacuateUnknown,
		})
		if err != nil {
			return stats, err
		}
		if rwDry.SegmentsEligible > 0 {
			if !stats.PartCompactionNeeded {
				loadedVectorIndexes, err = c.builtColumnGraphVectorIndexNames(ctx)
				if err != nil {
					return stats, err
				}
			}
			rwStats, err := c.columnAssetRewriteWithOptions(ctx, columnAssetRewriteOptions{
				ColumnAssetRewriteOptions: ColumnAssetRewriteOptions{
					CandidateRefs: allSuperseded,
				},
				evacuateUnknownSegments: allowEvacuateUnknown,
				mutationLockTimeout:     rewriteLockTimeout,
			})
			if err != nil {
				if rewriteLockTimeout > 0 && isLocalDeadlineOnlyError(ctx, err) && stats.PartsCompacted {
					// Part compaction already published new parts and invalidated
					// serving; defer the contended mixed-segment rewrite and
					// continue rebuilding vector indexes + checkpointing so
					// serving is never left offline.
				} else {
					return stats, err
				}
			} else {
				stats.RewriteSegmentsRewritten = rwStats.SegmentsRewritten
				stats.RewriteBytesCopied = rwStats.BytesCopied
				allSuperseded = append(allSuperseded, rwStats.SupersededRefs...)
				c.invalidateTypedGraphPublication()
				c.closeCollectionAndSiblingVectorIndexPreparedSearchCaches()
			}
		}
	}

	// Serving continuity & captured-base retirement: if any declared
	// column_graph vector index was built prior to compaction/rewrite (or has
	// admitted typed graph serving, or holds a durable typedGraphBase alias
	// pinning deleted rows' assets), rebuild it against the final compacted and
	// rewritten manifest so CompactStorage never leaves live vector search
	// offline, typed serving inconsistent, or stale captured bases pinned.
	servingPolicy := c.typedGraphServingPolicy()
	if servingPolicy != nil && (stats.PartsCompacted || stats.RewriteSegmentsRewritten > 0) {
		hasServingIdx := false
		for _, idxName := range loadedVectorIndexes {
			if idxName == servingPolicy.index {
				hasServingIdx = true
				break
			}
		}
		if !hasServingIdx {
			loadedVectorIndexes = append(loadedVectorIndexes, servingPolicy.index)
		}
	}
	postSummary, err := c.inspectTypedStorageManifestSummary(ctx)
	if err != nil {
		return stats, err
	}
	// If a durable typedGraphBase alias still pins an older generation for an
	// empty collection (e.g. direct typed-storage compaction followed by
	// CompactStorage, or compaction of a non-admitted typed collection down to
	// zero rows), ensure its declared column_graph index is included so
	// rebuilding replaces the old captured base with an empty 0-row base at the
	// current manifest generation and unpins old .tca segments.
	staleEmptyCapturedBase := postSummary.staleEmptyCapturedBase
	if staleEmptyCapturedBase && len(loadedVectorIndexes) == 0 {
		for _, def := range c.currentMeta().VectorIndexes {
			if def.Strategy == VectorIndexStrategyColumnGraph {
				loadedVectorIndexes = append(loadedVectorIndexes, def.Name)
			}
		}
	}
	if len(loadedVectorIndexes) > 0 && (stats.PartsCompacted || stats.RewriteSegmentsRewritten > 0 || staleEmptyCapturedBase) {
		restoreCtx := postPublishRestoreCtx
		if restoreCtx == nil {
			restoreCtx = ctx
		}
		for _, idxName := range loadedVectorIndexes {
			if err := restoreCtx.Err(); err != nil {
				return stats, err
			}
			isAdmittedServing := servingPolicy != nil && idxName == servingPolicy.index
			if postSummary.liveRows == 0 && !isAdmittedServing && !staleEmptyCapturedBase {
				continue
			}
			if !stats.PartsCompacted && !isAdmittedServing && !staleEmptyCapturedBase {
				st, stErr := c.VectorIndexStatus(idxName)
				if stErr == nil && st.Loaded && !st.RebuildNeeded {
					continue
				}
			}
			if isAdmittedServing {
				// Admitted typed serving requires rebuilding the durable graph
				// (including the supported empty 0-row graph when all rows were
				// deleted) and re-admitting the serving publication against the
				// new catalog/typedGraphBase.
				if _, err := c.rebuildVectorIndexWithCommandWALIntent(idxName, nil); err != nil {
					return stats, err
				}
				c.invalidateOnlineVectorStates()
				if err := c.EnsureColumnGraphServing(restoreCtx, servingPolicy.index, servingPolicy.options); err != nil {
					return stats, err
				}
				c.retireTypedGraphCapturedBaseKeepers(servingPolicy.index)
			} else {
				// Rebuilding when liveRows > 0 preserves serving continuity;
				// rebuilding when liveRows == 0 with hasCapturedGraphBase
				// atomically replaces the old durable typedGraphBase alias with
				// an empty 0-row base (zero .tca refs) so ColumnAssetGC can
				// reclaim the deleted rows' column and graph assets.
				if _, err := c.RebuildVectorIndex(idxName); err != nil {
					return stats, err
				}
			}
			stats.VectorIndexesRebuilt++
		}
		if servingPolicy == nil {
			c.closeCollectionAndSiblingVectorIndexPreparedSearchCaches()
		}
	}

	needsGC := stats.PartsCompacted || stats.RewriteSegmentsRewritten > 0 || stats.VectorIndexesRebuilt > 0 || gcDry.Plan.Segments.Unknown > 0 || (!skipStandaloneGC && gcDry.SegmentsEligible > 0)
	if needsGC && (rootpublication.StableRelativeNamespaceSupported() || opts.Mode == backenddb.CompactStorageExhaustive) {
		if err := c.AdvanceColumnAssetDurableFallback(ctx); err != nil {
			return stats, err
		}
		stats.DurableFallbackAdvanced = true
		gcOpts := ColumnAssetGCOptions{CandidateRefs: allSuperseded}
		gcDry, err = c.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			DryRun:        true,
			CandidateRefs: allSuperseded,
		})
		if err != nil {
			return stats, err
		}
		if !gcDry.Plan.Complete && len(allSuperseded) > 0 &&
			gcDry.Plan.Sources.PinnedRefs == 0 &&
			!c.columnAssetReachabilityOlderSnapshotPinned(gcDry.Plan.PlanCommitSeq) {
			// After durable fallback advances and no older snapshot predates
			// the compacted manifest, unreferenced whole segments (including
			// evacuated shared segments with untracked dead prefixes) are
			// reclaimable without injecting partial CandidateRefs ranges.
			gcOpts = ColumnAssetGCOptions{}
			gcDry, err = c.ColumnAssetGC(ctx, ColumnAssetGCOptions{DryRun: true})
			if err != nil {
				return stats, err
			}
		}
		if gcDry.SegmentsEligible > 0 {
			gcCtx := ctx
			var gcCancel context.CancelFunc
			if rewriteLockTimeout > 0 {
				gcCtx, gcCancel = autoMaintainBoundedSubContext(ctx, rewriteLockTimeout)
			}
			gcStats, err := c.runColumnAssetGCWithStaleRetry(gcCtx, gcOpts)
			if gcCancel != nil {
				gcCancel()
			}
			if err != nil {
				if rewriteLockTimeout > 0 && isLocalDeadlineOnlyError(ctx, err) {
					// Preserve completed compaction/rewrite progress and defer
					// contended post-rewrite GC to the cursor-rotated GC pass.
				} else {
					return stats, err
				}
			} else {
				stats.GCSegmentsDeleted = gcStats.SegmentsDeleted
				stats.GCBytesDeleted = gcStats.BytesDeleted
			}
		}
	}

	if skipStandaloneGC {
		if partialBlockedErr != nil {
			return stats, partialBlockedErr
		}
		return stats, nil
	}

	after, err := c.planTypedStorageCompaction(ctx)
	if err != nil {
		if partialBlockedErr != nil {
			return stats, partialBlockedErr
		}
		return stats, err
	}
	stats.MutationPartsAfter = after.MutationPartsBefore
	stats.LivePartsAfter = after.LivePartsBefore
	stats.RemainingPartCompactionDebt = after.PartCompactionNeeded || partialBlockedErr != nil
	stats.RemainingRewriteSegments = after.RewriteEligibleSegments
	stats.RemainingRewriteBytes = after.RewriteReclaimableBytes
	stats.RemainingGCSegments = after.GCReclaimableSegmentsBefore
	stats.RemainingGCBytes = after.GCReclaimableBytesBefore
	stats.RemoteImmutableSkippedSegments = after.RemoteImmutableSkippedSegments
	stats.RemoteImmutableSkippedBytes = after.RemoteImmutableSkippedBytes
	return stats, partialBlockedErr
}

func checkpointBackendAllowingStaleCleanupProof(db *backenddb.DB) error {
	if db == nil {
		return errCollectionDBNil
	}
	// Backend checkpointing establishes the durable root boundary before
	// attempting opportunistic command-WAL segment cleanup. Concurrent WAL
	// rotations or automatic checkpoints can stale that cleanup proof without
	// invalidating the durable root cut (matching caching.DB.Checkpoint).
	if err := db.Checkpoint(); err != nil && !errors.Is(err, backenddb.ErrDurableWALCleanupProofStale) {
		return err
	}
	return nil
}

func checkpointCollectionCompactStorageFoldedRoots(db *backenddb.DB, results ...collectionRootOverlayCompactionResult) error {
	if db == nil {
		return errCollectionDBNil
	}
	for _, result := range results {
		if result.systemRootID != 0 {
			// Backend storage compaction protects collection roots by scanning
			// the current system-root descriptors; make the folded descriptors
			// durable before rewrite/pack/GC phases refresh their snapshots.
			return checkpointBackendAllowingStaleCleanupProof(db)
		}
	}
	return nil
}

func appendCollectionCompactStorageProtectedRootIDs(dst []uint64, src []uint64) []uint64 {
	for _, rootID := range src {
		if rootID == 0 {
			continue
		}
		seen := false
		for _, existing := range dst {
			if existing == rootID {
				seen = true
				break
			}
		}
		if !seen {
			dst = append(dst, rootID)
		}
	}
	return dst
}

// hasDirtyStorageMaintenanceState performs a fast 0-I/O check for buffered
// collection writes or dirty native vector indexes so the outer storage
// maintenance controller knows whether to probe even if core CommitSeq has not
// advanced.
func (m *CollectionManager) hasDirtyStorageMaintenanceState() bool {
	if m == nil || m.isClosing() || m.db == nil {
		return false
	}
	return m.hasPendingCheckpointWrites()
}

// planCollectionStorageMaintenance inspects collection-layer storage debt
// (pending root overlays, typed-storage .tca part/rewrite/GC debt, delta-gated
// built column_graph vector indexes, and debt-gated text_v2 indexes) without
// mutating storage or invoking core backend CompactStoragePlan.
func (m *CollectionManager) planCollectionStorageMaintenance(ctx context.Context) (backenddb.CollectionMaintenancePlan, error) {
	var plan backenddb.CollectionMaintenancePlan
	if m == nil || m.isClosing() || m.db == nil {
		return plan, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return plan, err
	}
	metas, err := m.ListCollections()
	if err != nil {
		if isBenignCollectionAutoMaintainError(err) {
			return plan, nil
		}
		return plan, err
	}
	if len(metas) == 0 {
		return plan, nil
	}
	if m.hasPendingRootOverlays(ctx) {
		plan.HasPendingOverlays = true
		plan.StructuralDebt = true
	}
	columnMetas := make([]CollectionMeta, 0, len(metas))
	for _, meta := range metas {
		if meta.Options.ColumnStore != nil && meta.Options.ColumnStore.Enabled {
			columnMetas = append(columnMetas, meta)
		}
	}
	if len(columnMetas) > 0 {
		planStart, planBudget := m.autoMaintainColumnAssetGCBudget()
		beforeSeq := m.currentAutoMaintainCommitSeq()
		start := int(m.autoMaintainColumnAssetPlanCursor.Load() % uint64(len(columnMetas)))
		scannedEntries := make(map[string]autoMaintainPlanCollectionEntry, len(columnMetas))
		planBudgetExhausted := false
		planTimedOut := false
		for offset := 0; offset < len(columnMetas); offset++ {
			if len(scannedEntries) > 0 && planBudget > 0 && time.Since(planStart) >= planBudget {
				planBudgetExhausted = true
				break
			}
			if err := ctx.Err(); err != nil {
				m.resetAutoMaintainPlanCleanCoverage()
				return plan, err
			}
			idx := (start + offset) % len(columnMetas)
			meta := columnMetas[idx]
			collection, err := m.OpenCollection(meta.Name)
			if err != nil {
				m.resetAutoMaintainPlanCleanCoverage()
				if isClosedOnlyCollectionAutoMaintainError(err) {
					return plan, nil
				}
				if isBenignCollectionAutoMaintainError(err) {
					if m.isClosing() {
						return plan, nil
					}
					continue
				}
				return plan, err
			}
			// Always advance the independent planning cursor past each scanned
			// collection so subthreshold byte debt or empty collections cannot
			// stall planning discovery on subsequent collections.
			m.autoMaintainColumnAssetPlanCursor.Store(uint64(idx + 1))
			colTimeout := m.autoMaintainCollectionTimeout(true, meta.Name, defaultAutoMaintainColumnAssetGCMaxDuration)
			colCtx, colCancel := autoMaintainBoundedSubContext(ctx, colTimeout)
			tsStats, err := collection.planTypedStorageCompaction(colCtx)
			if err != nil {
				if colCancel != nil {
					colCancel()
				}
				m.resetAutoMaintainPlanCleanCoverage()
				if isLocalDeadlineOnlyError(ctx, err) {
					m.recordAutoMaintainCollectionTimeout(true, meta.Name)
					// Preserve any part-compaction and confirmed whole-segment
					// GC debt already populated in tsStats before the local
					// deadline expired; do not repeat an unbounded manifest scan
					// after the collection deadline has already elapsed.
					applyTypedStoragePlanStatsWithSupport(&plan, tsStats, m.autoMaintainExactColumnAssetDeletionSupported())
					if m.autoMaintainExactColumnAssetDeletionSupported() &&
						(tsStats.RemainingGCSegments > 0 || tsStats.RemainingRewriteSegments > 0) {
						m.setAutoMaintainColumnAssetGCHintIfIdle(meta.Name)
					}
					planTimedOut = true
					plan.HasHiddenPinnedDebt = true
					break
				}
				if isClosedOnlyCollectionAutoMaintainError(err) {
					return plan, nil
				}
				if isBenignCollectionAutoMaintainError(err) {
					if m.isClosing() {
						return plan, nil
					}
					continue
				}
				return plan, err
			}
			entry := applyTypedStoragePlanStatsWithSupport(&plan, tsStats, m.autoMaintainExactColumnAssetDeletionSupported())
			if m.autoMaintainExactColumnAssetDeletionSupported() &&
				(tsStats.RemainingGCSegments > 0 || tsStats.RemainingRewriteSegments > 0 || entry.reclaimableBytes > 0) {
				m.setAutoMaintainColumnAssetGCHintIfIdle(meta.Name)
			}
			if (!plan.StructuralDebt || !plan.HasHiddenPinnedDebt) && len(meta.VectorIndexes) > 0 {
				dueVecs, _, hasInFlightVec, vecErr := collection.vectorIndexesMeetingMaintenancePolicy(colCtx)
				if vecErr != nil {
					if colCancel != nil {
						colCancel()
					}
					m.resetAutoMaintainPlanCleanCoverage()
					if isLocalDeadlineOnlyError(ctx, vecErr) {
						m.recordAutoMaintainCollectionTimeout(true, meta.Name)
						planTimedOut = true
						plan.HasHiddenPinnedDebt = true
						break
					}
					if isBenignCollectionAutoMaintainError(vecErr) {
						continue
					}
					return plan, vecErr
				}
				if len(dueVecs) > 0 {
					plan.StructuralDebt = true
				}
				if hasInFlightVec {
					// Prevent bgStorageMaintainWorker from arming its clean latch
					// while an async online vector compaction is still in flight
					// so a failed rebuild is retried on the next tick.
					plan.HasHiddenPinnedDebt = true
					entry.hasPinnedDebt = true
				}
			}
			if colCancel != nil {
				colCancel()
			}
			m.resetAutoMaintainCollectionTimeout(true, meta.Name)
			scannedEntries[meta.Name] = entry
		}
		if planTimedOut || plan.StructuralDebt {
			m.resetAutoMaintainPlanCleanCoverage()
			if planTimedOut || planBudgetExhausted {
				plan.HasHiddenPinnedDebt = true
				plan.IncompleteScan = true
			}
			if planTimedOut {
				plan.PlanTimedOut = true
			}
		} else if planBudgetExhausted {
			// Accumulate per-collection byte/pinned debt across budgeted passes
			// at one stable CommitSeq so aggregate rewrite debt triggers
			// maintenance and clean rotations converge to a clean latch.
			aggReclaimable, aggTotal, aggPinned, complete := m.recordAutoMaintainPlanRotation(beforeSeq, scannedEntries, len(columnMetas))
			plan.ReclaimableBytes = aggReclaimable
			plan.ColumnAssetsTotalBytes = aggTotal
			if !complete {
				plan.IncompleteScan = true
			}
			if aggPinned || !complete {
				plan.HasHiddenPinnedDebt = true
			}
		} else {
			m.resetAutoMaintainPlanCleanCoverage()
		}
	}
	if !plan.StructuralDebt {
		hasTextDebt, textErr := m.hasPendingTextV2MaintenanceDebt(ctx, metas)
		if textErr != nil {
			if isBenignCollectionAutoMaintainError(textErr) {
				return plan, nil
			}
			return plan, textErr
		}
		if hasTextDebt {
			plan.StructuralDebt = true
		}
	}
	return plan, nil
}

// runCollectionStorageMaintenance executes collection-layer maintenance only:
// folding root overlays, compacting/rewriting/GCing typed-storage .tca assets,
// refreshing delta-gated built column_graph vector indexes, running bounded
// debt-gated text_v2 logical maintenance, and checkpointing changed root
// descriptors. Core (*treedb.DB).CompactStorage is executed exclusively by the
// outer background storage maintenance worker so cached value-log protection
// and fencing always remain active.
// Returns didWork=true ONLY when real collection-layer maintenance work occurred.
func (m *CollectionManager) runCollectionStorageMaintenance(ctx context.Context) (bool, error) {
	if m == nil || m.isClosing() || m.db == nil {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	metas, err := m.ListCollections()
	if err != nil {
		if isBenignCollectionAutoMaintainError(err) {
			return false, nil
		}
		return false, err
	}
	if len(metas) == 0 {
		return false, nil
	}

	didWork := false
	transientDeferred := false
	foregroundPreempted := false
	rootResults := make([]collectionRootOverlayCompactionResult, 0, len(metas))
	typedStorageMutatedWithoutCheckpoint := false
	l0BufferDrainChecked := false
	l0BufferDrainDeferred := false
	ensureL0BuffersDrained := func() (bool, error) {
		if l0BufferDrainChecked {
			return l0BufferDrainDeferred, nil
		}
		l0BufferDrainChecked = true
		deferred, err := m.drainPendingColumnarBuffersWithContext(ctx, metas, m.autoMaintainRewriteLockTimeout())
		if err != nil {
			l0BufferDrainChecked = false
			return false, err
		}
		l0BufferDrainDeferred = deferred
		return deferred, nil
	}
	for _, meta := range metas {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		collection, err := m.OpenCollection(meta.Name)
		if err != nil {
			if isClosedOnlyCollectionAutoMaintainError(err) {
				return didWork, nil
			}
			if isBenignCollectionAutoMaintainError(err) {
				if m.isClosing() {
					return didWork, nil
				}
				transientDeferred = true
				continue
			}
			return didWork, err
		}
		hasOverlays, overlayCheckErr := collection.hasPendingRootOverlays(ctx)
		if overlayCheckErr != nil {
			if isClosedOnlyCollectionAutoMaintainError(overlayCheckErr) {
				return didWork, nil
			}
			if isBenignCollectionAutoMaintainError(overlayCheckErr) {
				if m.isClosing() {
					return didWork, nil
				}
				transientDeferred = true
				continue
			}
			return didWork, overlayCheckErr
		}
		if hasOverlays {
			overlayCtx, overlayCancel := autoMaintainBoundedSubContext(ctx, defaultAutoMaintainColumnAssetGCMaxDuration)
			rootResult, err := collection.compactRootOverlays(overlayCtx)
			if overlayCancel != nil {
				overlayCancel()
			}
			if err != nil {
				if isLocalDeadlineOnlyError(ctx, err) {
					continue
				}
				if isClosedOnlyCollectionAutoMaintainError(err) {
					return didWork, nil
				}
				if isBenignCollectionAutoMaintainError(err) {
					if m.isClosing() {
						return didWork, nil
					}
					transientDeferred = true
					continue
				}
				return didWork, err
			}
			if rootResult.systemRootID != 0 || rootResult.stats.OverlayRoots > 0 {
				didWork = true
			}
			rootResults = append(rootResults, rootResult)
		}
		if meta.Options.ColumnStore != nil && meta.Options.ColumnStore.Enabled {
			deferredDrain, drainErr := ensureL0BuffersDrained()
			if drainErr != nil {
				if !isBenignCollectionAutoMaintainError(drainErr) {
					return didWork, drainErr
				}
				if !isClosedOnlyCollectionAutoMaintainError(drainErr) {
					transientDeferred = true
				}
			}
			if deferredDrain {
				transientDeferred = true
				continue
			}
			typedSkipVector := false
			if !m.isAutoMaintainTypedBackedOff(autoMaintainTypedPhaseCompaction, meta.Name) {
				tsTimeout := m.autoMaintainCollectionTimeout(false, meta.Name, defaultAutoMaintainColumnAssetGCMaxDuration)
				tsCtx, tsCancel := autoMaintainBoundedSubContext(ctx, tsTimeout)
				autoCtx, autoCancel := context.WithCancel(tsCtx)
				autoSlot, preemptedEarly := collection.enterAutoMaintainTypedCompact(autoCtx, autoCancel)
				if preemptedEarly {
					autoCancel()
					if tsCancel != nil {
						tsCancel()
					}
					typedSkipVector = true
					transientDeferred = true
					foregroundPreempted = true
					break
				}
				tsStats, err := collection.compactTypedStorageWithContexts(autoCtx, ctx, CompactStorageOptions{Mode: backenddb.CompactStorageDefault}, true, m.autoMaintainRewriteLockTimeout())
				collection.leaveAutoMaintainTypedCompact(autoSlot)
				autoCancel()
				if tsCancel != nil {
					tsCancel()
				}
				tsMutated := tsStats.PartsCompacted ||
					tsStats.VectorIndexesRebuilt > 0 ||
					tsStats.RewriteSegmentsRewritten > 0 ||
					tsStats.GCSegmentsDeleted > 0
				if autoSlot != nil && autoSlot.preempted.Load() && (ctx == nil || ctx.Err() == nil) {
					typedSkipVector = true
					transientDeferred = true
					foregroundPreempted = true
					if tsStats.Enabled && tsMutated {
						didWork = true
						if !tsStats.DurableFallbackAdvanced && (tsStats.PartsCompacted || tsStats.VectorIndexesRebuilt > 0 || tsStats.RewriteSegmentsRewritten > 0) {
							typedStorageMutatedWithoutCheckpoint = true
						}
					}
					break
				}
				if err != nil {
					if isLocalDeadlineOnlyError(ctx, err) || errors.Is(err, errInsertOnlyRecompressBlocked) {
						typedSkipVector = true
						if isLocalDeadlineOnlyError(ctx, err) {
							m.recordAutoMaintainCollectionTimeout(false, meta.Name)
						}
						m.recordAutoMaintainTypedBackoff(autoMaintainTypedPhaseCompaction, meta.Name)
						if tsStats.Enabled && tsMutated {
							didWork = true
							if !tsStats.DurableFallbackAdvanced && (tsStats.PartsCompacted || tsStats.VectorIndexesRebuilt > 0 || tsStats.RewriteSegmentsRewritten > 0) {
								typedStorageMutatedWithoutCheckpoint = true
							}
						}
					} else if isBenignCollectionAutoMaintainError(err) {
						if !isClosedOnlyCollectionAutoMaintainError(err) {
							transientDeferred = true
						}
						if tsStats.PartCompactionNeeded {
							typedSkipVector = true
						}
						if tsStats.Enabled && tsMutated {
							didWork = true
							if !tsStats.DurableFallbackAdvanced && (tsStats.PartsCompacted || tsStats.VectorIndexesRebuilt > 0 || tsStats.RewriteSegmentsRewritten > 0) {
								typedStorageMutatedWithoutCheckpoint = true
							}
						}
					} else {
						return false, err
					}
				} else if tsStats.Enabled {
					m.resetAutoMaintainCollectionTimeout(false, meta.Name)
					m.resetAutoMaintainTypedBackoff(autoMaintainTypedPhaseCompaction, meta.Name)
					if tsMutated {
						didWork = true
					}
					if !tsStats.DurableFallbackAdvanced && (tsStats.PartsCompacted || tsStats.VectorIndexesRebuilt > 0 || tsStats.RewriteSegmentsRewritten > 0) {
						typedStorageMutatedWithoutCheckpoint = true
					}
				}
			} else {
				typedSkipVector = true
			}
			if !typedSkipVector && len(meta.VectorIndexes) > 0 && !m.isAutoMaintainTypedBackedOff(autoMaintainTypedPhaseVector, meta.Name) {
				vecCtx, vecCancel := autoMaintainBoundedSubContext(ctx, defaultAutoMaintainVectorIndexMaxDuration)
				vecDidWork, vecDeferred, vecErr := collection.autoMaintainVectorIndexes(vecCtx)
				if vecCancel != nil {
					vecCancel()
				}
				if vecDidWork {
					didWork = true
					typedStorageMutatedWithoutCheckpoint = true
				}
				if vecDeferred {
					transientDeferred = true
				}
				if vecErr != nil {
					if isLocalDeadlineOnlyError(ctx, vecErr) {
						m.recordAutoMaintainTypedBackoff(autoMaintainTypedPhaseVector, meta.Name)
					} else if !isBenignCollectionAutoMaintainError(vecErr) {
						return didWork, vecErr
					} else if !isClosedOnlyCollectionAutoMaintainError(vecErr) {
						transientDeferred = true
					}
				} else {
					m.resetAutoMaintainTypedBackoff(autoMaintainTypedPhaseVector, meta.Name)
				}
			}
		}
	}
	if foregroundPreempted {
		if err := checkpointCollectionCompactStorageFoldedRoots(m.db, rootResults...); err != nil {
			return false, err
		}
		if typedStorageMutatedWithoutCheckpoint {
			if err := checkpointBackendAllowingStaleCleanupProof(m.db); err != nil {
				return false, err
			}
		}
		return didWork, nil
	}
	textRewritten, _, _, textErr := m.autoMaintainTextV2Pass(
		ctx,
		metas,
		DefaultTextIndexMaintenancePolicy(),
		time.Now(),
		defaultAutoMaintainTextIndexPassBudget,
		defaultAutoMaintainTextIndexMaxDuration,
	)
	if textRewritten > 0 {
		didWork = true
	}
	if textErr != nil {
		if !isBenignCollectionAutoMaintainError(textErr) {
			return didWork, textErr
		}
		if !isClosedOnlyCollectionAutoMaintainError(textErr) {
			transientDeferred = true
		}
	}
	if err := checkpointCollectionCompactStorageFoldedRoots(m.db, rootResults...); err != nil {
		return false, err
	}
	if typedStorageMutatedWithoutCheckpoint {
		if err := checkpointBackendAllowingStaleCleanupProof(m.db); err != nil {
			return false, err
		}
	}
	gcPassStart, gcPassBudget := m.autoMaintainColumnAssetGCBudget()
	gcDeleted, _, _, gcYieldContinue, fallbackCol, rewriteCols, gcErr := m.autoMaintainColumnAssetGCPassDetailed(
		ctx,
		metas,
		gcPassStart,
		gcPassBudget,
		m.autoMaintainRewriteLockTimeout(),
		m.autoMaintainExactColumnAssetDeletionSupported(),
	)
	if gcDeleted > 0 {
		didWork = true
	}
	if gcErr != nil {
		if !isBenignCollectionAutoMaintainError(gcErr) {
			return didWork, gcErr
		}
		if !isClosedOnlyCollectionAutoMaintainError(gcErr) {
			transientDeferred = true
		}
	}
	// If eligible segments were retained only by the previous durable fallback
	// root, drain any pending L0 columnar buffers under a bounded lock timeout
	// before advancing the DB-global durable fallback (whose Checkpoint invokes
	// blocking L0 publish barriers). If any buffer drain is contended, defer
	// fallback advancement instead of stalling the coordinator.
	if fallbackCol != nil && (ctx == nil || ctx.Err() == nil) {
		deferredDrain, drainErr := ensureL0BuffersDrained()
		if drainErr != nil && !isBenignCollectionAutoMaintainError(drainErr) {
			return didWork, drainErr
		}
		if deferredDrain || (drainErr != nil && !isClosedOnlyCollectionAutoMaintainError(drainErr)) {
			transientDeferred = true
		}
		if !deferredDrain && drainErr == nil && !m.isAutoMaintainTypedBackedOff(autoMaintainTypedPhaseFallback, fallbackCol.Name()) {
			advCtx, advCancel := autoMaintainBoundedSubContext(ctx, defaultAutoMaintainDurableFallbackMaxDuration)
			advErr := fallbackCol.AdvanceColumnAssetDurableFallback(advCtx)
			if advCancel != nil {
				advCancel()
			}
			if advErr != nil {
				if isLocalDeadlineOnlyError(ctx, advErr) {
					m.recordAutoMaintainTypedBackoff(autoMaintainTypedPhaseFallback, fallbackCol.Name())
				} else if !isBenignCollectionAutoMaintainError(advErr) {
					return didWork, advErr
				} else if !isClosedOnlyCollectionAutoMaintainError(advErr) {
					transientDeferred = true
				}
			} else {
				m.resetAutoMaintainTypedBackoff(autoMaintainTypedPhaseFallback, fallbackCol.Name())
				retryCtx, retryCancel := autoMaintainBoundedSubContext(ctx, defaultAutoMaintainColumnAssetGCMaxDuration)
				retryStats, retryErr := fallbackCol.ColumnAssetGC(retryCtx, ColumnAssetGCOptions{
					MaxStalePlanRetries: 2,
				})
				if retryCancel != nil {
					retryCancel()
				}
				if retryStats.SegmentsDeleted > 0 {
					didWork = true
					m.autoMaintainColumnAssetGCNoProgress.Store(0)
				}
				if retryErr != nil && !isLocalDeadlineOnlyError(ctx, retryErr) {
					if !isBenignCollectionAutoMaintainError(retryErr) {
						return didWork, retryErr
					}
					if !isClosedOnlyCollectionAutoMaintainError(retryErr) {
						transientDeferred = true
					}
				}
			}
		}
	}
	// Run standalone mixed/unknown-segment rewrites discovered during the
	// budgeted dry-run scan under the outer maintenance ctx (not the 15s
	// per-collection GC deadline) after whole-segment GC so rewrites neither
	// abandon repeated partial copies nor abort between publication and
	// admitted vector-serving restoration. Drain any pending L0 columnar
	// buffers under a bounded lock timeout first so post-rewrite
	// AdvanceColumnAssetDurableFallback -> DB.Checkpoint cannot block on a
	// contended sibling L0 barrier. Mutation-lock acquisition itself is
	// bounded separately, and the remaining pass budget is checked before
	// starting additional rewrites so multiple contended collections cannot
	// stack unbounded lock waits before subsequent hooks or core maintenance.
	rewriteLockTimeout := m.autoMaintainRewriteLockTimeout()
	rewriteStarted := 0
	rewriteBudgetExhausted := false
	if len(rewriteCols) > 0 {
		deferredDrain, drainErr := ensureL0BuffersDrained()
		if drainErr != nil && !isBenignCollectionAutoMaintainError(drainErr) {
			return didWork, drainErr
		}
		if deferredDrain || (drainErr != nil && !isClosedOnlyCollectionAutoMaintainError(drainErr)) {
			transientDeferred = true
		}
		if deferredDrain {
			m.setAutoMaintainColumnAssetGCHint(rewriteCols[0].Name())
			rewriteCols = nil
		}
	}
	for _, rwCol := range rewriteCols {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return didWork, err
			}
		}
		if rewriteStarted > 0 && gcPassBudget > 0 && time.Since(gcPassStart) >= gcPassBudget {
			rewriteBudgetExhausted = true
			m.setAutoMaintainColumnAssetGCHint(rwCol.Name())
			if !didWork {
				if m.autoMaintainColumnAssetGCNoProgress.Add(1) < uint64(len(rewriteCols)) {
					gcYieldContinue = true
				} else {
					m.autoMaintainColumnAssetGCNoProgress.Store(0)
				}
			}
			break
		}
		if m.isAutoMaintainTypedBackedOff(autoMaintainTypedPhaseRewrite, rwCol.Name()) {
			continue
		}
		rewriteStarted++
		rwCtx, rwCancel := autoMaintainBoundedSubContext(ctx, defaultAutoMaintainStandaloneRewriteMaxDuration)
		tsStats, rwErr := rwCol.compactTypedStorageWithContexts(rwCtx, ctx, CompactStorageOptions{Mode: backenddb.CompactStorageDefault}, false, rewriteLockTimeout)
		if rwCancel != nil {
			rwCancel()
		}
		rwMutated := tsStats.PartsCompacted || tsStats.VectorIndexesRebuilt > 0 || tsStats.RewriteSegmentsRewritten > 0 || tsStats.GCSegmentsDeleted > 0
		if rwMutated {
			didWork = true
			m.autoMaintainColumnAssetGCNoProgress.Store(0)
			if !tsStats.DurableFallbackAdvanced && (tsStats.PartsCompacted || tsStats.VectorIndexesRebuilt > 0 || tsStats.RewriteSegmentsRewritten > 0) {
				if cpErr := checkpointBackendAllowingStaleCleanupProof(m.db); cpErr != nil {
					return didWork, cpErr
				}
			}
		}
		if rwErr != nil {
			if isLocalDeadlineOnlyError(ctx, rwErr) || errors.Is(rwErr, errInsertOnlyRecompressBlocked) {
				if !rwMutated || errors.Is(rwErr, errInsertOnlyRecompressBlocked) {
					m.recordAutoMaintainTypedBackoff(autoMaintainTypedPhaseRewrite, rwCol.Name())
				}
				continue
			}
			if !isBenignCollectionAutoMaintainError(rwErr) {
				return didWork, rwErr
			}
			if !isClosedOnlyCollectionAutoMaintainError(rwErr) {
				transientDeferred = true
			}
		} else {
			m.resetAutoMaintainTypedBackoff(autoMaintainTypedPhaseRewrite, rwCol.Name())
		}
	}
	if len(rewriteCols) > 0 && !rewriteBudgetExhausted && !gcYieldContinue {
		m.autoMaintainColumnAssetGCNoProgress.Store(0)
	}
	if didWork {
		m.resetAutoMaintainTransientDefer()
		return true, nil
	}
	if gcYieldContinue {
		return false, errStorageMaintenanceBudgetYield
	}
	if transientDeferred && !m.isClosing() && m.shouldYieldAutoMaintainTransientDefer(m.currentAutoMaintainCommitSeq()) {
		return false, errStorageMaintenanceBudgetYield
	}
	m.resetAutoMaintainTransientDefer()
	return false, nil
}

type storageMaintenanceBudgetYieldError struct{}

func (storageMaintenanceBudgetYieldError) Error() string {
	return "collections: storage maintenance pass budget exhausted"
}

func (storageMaintenanceBudgetYieldError) StorageMaintenanceBudgetYield() bool {
	return true
}

var errStorageMaintenanceBudgetYield error = storageMaintenanceBudgetYieldError{}

func hasActionableCollectionMaintenanceDebt(plan CompactStorageStats) bool {
	for _, ts := range plan.TypedStorage {
		if ts.HasDebt() {
			return true
		}
	}
	debt := plan.Storage.RemainingDebt
	if debt.Empty() {
		return false
	}
	if debt.ValueLogRewriteSegments > 0 ||
		debt.ValueLogRewriteBytes > 0 ||
		debt.ValueLogGCSegments > 0 ||
		debt.ValueLogGCBytes > 0 ||
		debt.LeafPackGenerations > 0 ||
		debt.LeafPackBytes > 0 ||
		debt.LeafGCGenerations > 0 ||
		debt.LeafGCBytes > 0 ||
		debt.ZeroByteValueLogFiles > 0 {
		return true
	}
	if debt.IndexVacuumRequired && !compactStoragePhaseUnsupported(plan.Storage.Phases, "index-vacuum") {
		return true
	}
	return false
}

func compactStoragePhaseUnsupported(phases []backenddb.CompactStoragePhaseStats, name string) bool {
	for _, p := range phases {
		if p.Name == name && p.Status == backenddb.CompactStoragePhaseStatusUnsupported {
			return true
		}
	}
	return false
}

func (c *Collection) hasPendingRootOverlays(ctx context.Context) (bool, error) {
	if c == nil || c.db == nil {
		return false, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return false, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return false, err
	}
	if catalog == nil {
		return false, errCollectionNotFound
	}
	return len(catalog.overlayRootNames()) > 0, nil
}

func (m *CollectionManager) hasPendingRootOverlays(ctx context.Context) bool {
	if m == nil || m.isClosing() || m.db == nil {
		return false
	}
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	metas, err := m.ListCollections()
	if err != nil || len(metas) == 0 {
		return false
	}
	snap := m.db.AcquireSnapshot()
	if snap == nil {
		return false
	}
	defer func() { _ = snap.Close() }()
	for _, meta := range metas {
		if ctx != nil && ctx.Err() != nil {
			return false
		}
		col, err := m.OpenCollection(meta.Name)
		if err != nil || col == nil {
			continue
		}
		catalog, err := col.catalogForSnapshot(snap)
		if err != nil || catalog == nil {
			continue
		}
		if len(catalog.overlayRootNames()) > 0 {
			return true
		}
	}
	return false
}

func (m *CollectionManager) hasPendingTextV2MaintenanceDebt(ctx context.Context, metas []CollectionMeta) (bool, error) {
	if m == nil || m.isClosing() || m.db == nil || len(metas) == 0 {
		return false, nil
	}
	hasCandidate := false
	for _, meta := range metas {
		if collectionMetaHasTextV2MaintenanceIndexes(meta) {
			hasCandidate = true
			break
		}
	}
	if !hasCandidate {
		return false, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	snap := m.db.AcquireSnapshot()
	if snap == nil {
		return false, nil
	}
	defer func() { _ = snap.Close() }()

	policy := DefaultTextIndexMaintenancePolicy()
	for _, meta := range metas {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		if !collectionMetaHasTextV2MaintenanceIndexes(meta) {
			continue
		}
		col, err := m.OpenCollection(meta.Name)
		if err != nil {
			if isBenignCollectionAutoMaintainError(err) {
				continue
			}
			return false, err
		}
		if col == nil {
			continue
		}
		catalog, err := col.catalogForSnapshot(snap)
		if err != nil {
			if isBenignCollectionAutoMaintainError(err) {
				continue
			}
			return false, err
		}
		if catalog == nil {
			continue
		}
		for _, def := range catalog.meta.TextIndexes {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return false, err
				}
			}
			if !textIndexDefinitionIsTextV2MaintenanceCandidate(def) {
				continue
			}
			if !textIndexStatusForDefinition(catalog.meta.Name, def).Ready {
				continue
			}
			v2Status, found, err := readTextV2StatusAtRoot(snap, catalog, collectionTextV2GenerationsRootName(catalog.meta.Name, def.Name))
			if err != nil {
				if isBenignCollectionAutoMaintainError(err) {
					continue
				}
				return false, err
			}
			if !found {
				continue
			}
			meets, err := textV2StatusMeetsMaintenancePolicyAtSnapshot(ctx, snap, catalog, def, policy, v2Status)
			if err != nil {
				if isBenignCollectionAutoMaintainError(err) {
					continue
				}
				return false, err
			}
			if meets {
				return true, nil
			}
		}
	}
	return false, nil
}

func (c *Collection) textV2IndexesMeetingMaintenancePolicy(ctx context.Context, mgr *CollectionManager, policy TextIndexMaintenancePolicy) ([]autoMaintainTextV2DueIndex, error) {
	if c == nil || c.db == nil || c.nativeJSON != nil {
		return nil, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return nil, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return nil, err
	}
	if catalog == nil {
		return nil, nil
	}
	var due []autoMaintainTextV2DueIndex
	for _, def := range catalog.meta.TextIndexes {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if !textIndexDefinitionIsTextV2MaintenanceCandidate(def) {
			continue
		}
		if !textIndexStatusForDefinition(catalog.meta.Name, def).Ready {
			continue
		}
		v2Status, found, err := readTextV2StatusAtRoot(snap, catalog, collectionTextV2GenerationsRootName(catalog.meta.Name, def.Name))
		if err != nil {
			if isBenignCollectionAutoMaintainError(err) {
				continue
			}
			return nil, err
		}
		if !found {
			continue
		}
		if mgr != nil && mgr.isAutoMaintainTextBackedOff(catalog.meta.Name, def.Name, v2Status.RootGeneration) {
			continue
		}
		meets, err := textV2StatusMeetsMaintenancePolicyAtSnapshot(ctx, snap, catalog, def, policy, v2Status)
		if err != nil {
			if isBenignCollectionAutoMaintainError(err) {
				continue
			}
			return nil, err
		}
		if meets {
			due = append(due, autoMaintainTextV2DueIndex{
				indexName:      def.Name,
				rootGeneration: v2Status.RootGeneration,
			})
		}
	}
	return due, nil
}

type autoMaintainTextV2DueIndex struct {
	indexName      string
	rootGeneration uint64
}

type autoMaintainTextV2Target struct {
	collection     *Collection
	indexName      string
	rootGeneration uint64
}

func (m *CollectionManager) autoMaintainTextV2Pass(
	ctx context.Context,
	metas []CollectionMeta,
	policy TextIndexMaintenancePolicy,
	passStart time.Time,
	passBudget time.Duration,
	singleIndexMaxDuration time.Duration,
) (rewritten int, attempted int, budgetHit bool, err error) {
	if m == nil || m.isClosing() || m.db == nil || len(metas) == 0 {
		return 0, 0, false, nil
	}
	var targets []autoMaintainTextV2Target
	for _, meta := range metas {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return 0, 0, false, err
			}
		}
		if !collectionMetaHasTextV2MaintenanceIndexes(meta) {
			continue
		}
		col, openErr := m.OpenCollection(meta.Name)
		if openErr != nil {
			if isBenignCollectionAutoMaintainError(openErr) {
				continue
			}
			return 0, 0, false, openErr
		}
		due, dueErr := col.textV2IndexesMeetingMaintenancePolicy(ctx, m, policy)
		if dueErr != nil {
			if isBenignCollectionAutoMaintainError(dueErr) {
				continue
			}
			return 0, 0, false, dueErr
		}
		for _, target := range due {
			targets = append(targets, autoMaintainTextV2Target{
				collection:     col,
				indexName:      target.indexName,
				rootGeneration: target.rootGeneration,
			})
		}
	}
	if len(targets) == 0 {
		return 0, 0, false, nil
	}
	// Rotate starting position across passes using autoMaintainTextCursor so a
	// repeatedly budget-exhausted oversized index cannot starve subsequent due
	// indexes (within the same collection or across collections).
	start := int(m.autoMaintainTextCursor.Load() % uint64(len(targets)))
	for offset := 0; offset < len(targets); offset++ {
		if attempted > 0 && time.Since(passStart) >= passBudget {
			return rewritten, attempted, true, nil
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return rewritten, attempted, false, err
			}
		}
		target := targets[(start+offset)%len(targets)]
		maxDur := singleIndexMaxDuration
		if ctx != nil {
			if deadline, ok := ctx.Deadline(); ok {
				if rem := time.Until(deadline); rem > 0 && rem < maxDur {
					maxDur = rem
				}
			}
		}
		attempted++
		m.autoMaintainTextCursor.Add(1)
		indexCtx := ctx
		var indexCancel context.CancelFunc
		if maxDur > 0 {
			if indexCtx == nil {
				indexCtx = context.Background()
			}
			indexCtx, indexCancel = context.WithTimeout(indexCtx, maxDur)
		}
		mStats, mErr := target.collection.maintainTextIndexWithRetryOptions(indexCtx, target.indexName, TextIndexMaintenanceOptions{
			Policy:                            policy,
			MaxDuration:                       maxDur,
			RunStorageCompaction:              false,
			RunStorageCompactionOnStorageDebt: false,
		}, true)
		if indexCancel != nil {
			indexCancel()
		}
		if mErr != nil {
			if errors.Is(mErr, context.DeadlineExceeded) && (ctx == nil || ctx.Err() == nil) {
				// Local per-index timeout expired across retries while parent
				// context remains active; record backoff and yield.
				m.recordAutoMaintainTextBackoff(target.collection.currentMeta().Name, target.indexName, target.rootGeneration)
				return rewritten, attempted, true, nil
			}
			if isBenignCollectionAutoMaintainError(mErr) {
				continue
			}
			return rewritten, attempted, false, mErr
		}
		if mStats.Applied {
			rewritten++
			m.resetAutoMaintainTextBackoff(target.collection.currentMeta().Name, target.indexName)
		}
		if mStats.BudgetExhausted {
			m.recordAutoMaintainTextBackoff(target.collection.currentMeta().Name, target.indexName, target.rootGeneration)
			return rewritten, attempted, true, nil
		}
	}
	return rewritten, attempted, false, nil
}

func (c *Collection) peekOnlineVectorCollectionState() *onlineVectorCollectionState {
	if c == nil {
		return nil
	}
	if c.writeDomain != nil {
		c.writeDomain.onlineVectorStateMu.Lock()
		st := c.writeDomain.onlineVectorState
		c.writeDomain.onlineVectorStateMu.Unlock()
		return st
	}
	c.onlineVectorStateMu.Lock()
	st := c.onlineVectorState
	c.onlineVectorStateMu.Unlock()
	return st
}

func (c *Collection) inspectOnlineVectorAutoCompactState(indexName string) (needsCompact bool, inFlight bool) {
	cs := c.peekOnlineVectorCollectionState()
	if cs == nil || cs.closed.Load() {
		return false, false
	}
	cs.mu.RLock()
	st := cs.indexes[indexName]
	cs.mu.RUnlock()
	if st == nil {
		return false, false
	}
	if st.compacting.Load() {
		return false, true
	}
	st.mu.Lock()
	needed := st.shouldAutoCompactLocked()
	st.mu.Unlock()
	return needed, false
}

// vectorIndexesMeetingMaintenancePolicy performs an O(1) manifest and in-memory
// delta check for previously built column_graph vector indexes whose row drift
// or hydrated online delta crosses policy thresholds. Unbuilt vector indexes
// and admitted typed-graph serving collections are intentionally skipped.
func (c *Collection) vectorIndexesMeetingMaintenancePolicy(ctx context.Context) ([]string, bool, bool, error) {
	if c == nil || c.db == nil || c.nativeJSON != nil {
		return nil, false, false, nil
	}
	if c.typedGraphServingPolicy() != nil {
		return nil, false, false, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, false, err
		}
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return nil, false, false, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()

	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return nil, false, false, err
	}
	if catalog == nil || len(catalog.meta.VectorIndexes) == 0 {
		return nil, false, false, nil
	}
	cfg := catalog.meta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled || cfg.AssetManager == nil || cfg.ActiveManifest == nil || cfg.RecoveryAuthoritativeManifest == nil {
		return nil, false, false, nil
	}
	if !columnManifestIdentityValueEqual(*cfg.ActiveManifest, *cfg.RecoveryAuthoritativeManifest) {
		return nil, false, false, nil
	}
	rootName := collectionColumnManifestRootName(catalog.meta.Name)
	if cfg.ManifestRoot != nil && cfg.ManifestRoot.Name != "" {
		rootName = cfg.ManifestRoot.Name
	}
	baseRoot := catalog.rootID(rootName)
	if baseRoot == 0 {
		return nil, false, false, nil
	}
	records, err := loadColumnManifestRecordsFromRoot(snap, baseRoot)
	if err != nil {
		return nil, false, false, err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, false, err
		}
	}
	manifest, err := decodeColumnManifestSnapshotForScan(records)
	if err != nil {
		return nil, false, false, nil
	}
	type partGenRows struct {
		addedRows   int
		deletedRows int
	}
	var partsByGen map[uint64]partGenRows
	totalAddedRows := uint64(0)
	for i, rec := range records {
		if ctx != nil && i&63 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, false, false, err
			}
		}
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil || part.Rows <= 0 {
			continue
		}
		if partsByGen == nil {
			partsByGen = make(map[uint64]partGenRows)
		}
		entry := partsByGen[part.AssetRef.Generation]
		if part.PartRole == ColumnManifestPartRoleTombstone {
			if part.Rows > entry.deletedRows {
				entry.deletedRows = part.Rows
			}
		} else if part.Rows > entry.addedRows {
			entry.addedRows = part.Rows
		}
		partsByGen[part.AssetRef.Generation] = entry
	}
	for _, counts := range partsByGen {
		if counts.addedRows > 0 {
			totalAddedRows += uint64(counts.addedRows)
		}
	}
	if manifest.RowCount <= 0 && totalAddedRows == 0 {
		return nil, false, false, nil
	}

	isTypedScalar := columnStoreTypedScalarIndexesSupported(catalog.meta)
	var due []string
	hasInFlight := false
	for _, def := range catalog.meta.VectorIndexes {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, false, false, err
			}
		}
		if def.Strategy != VectorIndexStrategyColumnGraph {
			continue
		}
		if _, err := normalizeVectorMetric(def.Metric); err != nil {
			continue
		}
		graphRecord, ok := findColumnVectorGraphManifestRecord(records, def.Name)
		if !ok {
			continue
		}
		graph, err := decodeColumnVectorGraphManifestRecord(graphRecord.value)
		if err != nil || graph.BaseManifestGeneration == 0 {
			continue
		}
		if graph.BaseManifestGeneration == cfg.ActiveManifest.Generation {
			continue
		}
		graphCfg, err := columnVectorGraphPhysicalColumnStoreConfig(catalog.meta.Name, *cfg, def)
		if err != nil || !columnVectorGraphCoreParametersMatch(&graph, &def, cfg, &graphCfg) {
			continue
		}
		if !isTypedScalar {
			needsCompact, inFlight := c.inspectOnlineVectorAutoCompactState(def.Name)
			if inFlight {
				// Online auto-compaction is already actively rebuilding this index;
				// skip both the online and manifest-delta triggers to avoid redundant
				// serialized rebuilds, and signal HasHiddenPinnedDebt so the outer
				// worker does not latch clean before compaction finishes.
				hasInFlight = true
				continue
			}
			if needsCompact {
				due = append(due, def.Name)
				continue
			}
		}
		var newerAddedRows, newerDeletedRows uint64
		for gen, counts := range partsByGen {
			if gen <= graph.BaseManifestGeneration {
				continue
			}
			if counts.addedRows > 0 {
				newerAddedRows += uint64(counts.addedRows)
			}
			if counts.deletedRows > 0 {
				newerDeletedRows += uint64(counts.deletedRows)
			}
		}
		deltaThreshold := uint64(onlineVectorDeltaMaxVectorsForDef(def))
		var baseRows uint64
		if graph.RowCount > 0 {
			baseRows = uint64(graph.RowCount)
		}
		if deltaThreshold > 0 && newerAddedRows >= deltaThreshold {
			due = append(due, def.Name)
			continue
		}
		if baseRows > 0 && newerDeletedRows > 0 && float64(newerDeletedRows)/float64(baseRows) >= DefaultOnlineVectorTombstoneRatio {
			due = append(due, def.Name)
			continue
		}
	}
	return due, isTypedScalar, hasInFlight, nil
}

func (c *Collection) autoMaintainVectorIndexes(ctx context.Context) (didWork bool, transientDeferred bool, err error) {
	due, isTypedScalar, hasInFlight, err := c.vectorIndexesMeetingMaintenancePolicy(ctx)
	if err != nil {
		return false, false, err
	}
	if len(due) == 0 {
		return false, hasInFlight, nil
	}
	for _, indexName := range due {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return didWork, transientDeferred, err
			}
		}
		var (
			rebuilt          bool
			deferredInFlight bool
			rebuildErr       error
		)
		if isTypedScalar {
			_, rebuildErr = c.RebuildVectorIndex(indexName)
			rebuilt = rebuildErr == nil
		} else {
			rebuilt, deferredInFlight, rebuildErr = c.compactVectorIndexIfAutoMaintainDueDetailed(ctx, indexName)
		}
		if deferredInFlight {
			transientDeferred = true
		}
		if rebuildErr != nil {
			if isBenignCollectionAutoMaintainError(rebuildErr) {
				if !isClosedOnlyCollectionAutoMaintainError(rebuildErr) {
					transientDeferred = true
				}
				continue
			}
			return didWork, transientDeferred, rebuildErr
		}
		if rebuilt {
			didWork = true
		}
	}
	if didWork && isTypedScalar {
		c.closeCollectionAndSiblingVectorIndexPreparedSearchCaches()
	}
	return didWork, !didWork && (transientDeferred || hasInFlight), nil
}

const (
	autoMaintainTransientDeferKey        = "\x00transient_defer"
	maxAutoMaintainTransientDeferRetries = 4
)

func (m *CollectionManager) shouldYieldAutoMaintainTransientDefer(commitSeq uint64) bool {
	if m == nil {
		return false
	}
	m.autoMaintainTimeoutMu.Lock()
	if m.autoMaintainTextBackoff == nil {
		m.autoMaintainTextBackoff = make(map[string]autoMaintainTextBackoffState)
	}
	prev := m.autoMaintainTextBackoff[autoMaintainTransientDeferKey]
	retries := uint32(1)
	if prev.rootGeneration == commitSeq {
		retries = prev.consecutiveTimeouts + 1
	}
	m.autoMaintainTextBackoff[autoMaintainTransientDeferKey] = autoMaintainTextBackoffState{
		rootGeneration:      commitSeq,
		consecutiveTimeouts: retries,
	}
	m.autoMaintainTimeoutMu.Unlock()
	return retries <= maxAutoMaintainTransientDeferRetries
}

func (m *CollectionManager) resetAutoMaintainTransientDefer() {
	if m == nil {
		return
	}
	m.autoMaintainTimeoutMu.Lock()
	delete(m.autoMaintainTextBackoff, autoMaintainTransientDeferKey)
	m.autoMaintainTimeoutMu.Unlock()
}

const (
	autoMaintainTypedPhaseCompaction = "typed_compact"
	autoMaintainTypedPhaseVector     = "vector_maintain"
	autoMaintainTypedPhaseFallback   = "durable_fallback"
	autoMaintainTypedPhaseRewrite    = "standalone_rewrite"
)

type autoMaintainTimeoutBackoffState struct {
	consecutiveTimeouts uint32
	nextEligibleAt      time.Time
}

func autoMaintainTypedBackoffKey(phase, colName string) string {
	return phase + "\x00" + colName
}

func (m *CollectionManager) isAutoMaintainTypedBackedOff(phase, colName string) bool {
	if m == nil || phase == "" || colName == "" {
		return false
	}
	key := autoMaintainTypedBackoffKey(phase, colName)
	now := time.Now()
	m.autoMaintainTimeoutMu.Lock()
	st, ok := m.autoMaintainTypedBackoff[key]
	m.autoMaintainTimeoutMu.Unlock()
	return ok && now.Before(st.nextEligibleAt)
}

func (m *CollectionManager) recordAutoMaintainTypedBackoff(phase, colName string) {
	if m == nil || phase == "" || colName == "" {
		return
	}
	key := autoMaintainTypedBackoffKey(phase, colName)
	m.autoMaintainTimeoutMu.Lock()
	if m.autoMaintainTypedBackoff == nil {
		m.autoMaintainTypedBackoff = make(map[string]autoMaintainTimeoutBackoffState)
	}
	prev := m.autoMaintainTypedBackoff[key]
	timeouts := prev.consecutiveTimeouts + 1
	m.autoMaintainTypedBackoff[key] = autoMaintainTimeoutBackoffState{
		consecutiveTimeouts: timeouts,
		nextEligibleAt:      time.Now().Add(autoMaintainTextBackoffDuration(timeouts)),
	}
	m.autoMaintainTimeoutMu.Unlock()
}

func (m *CollectionManager) resetAutoMaintainTypedBackoff(phase, colName string) {
	if m == nil || phase == "" || colName == "" {
		return
	}
	m.autoMaintainTimeoutMu.Lock()
	delete(m.autoMaintainTypedBackoff, autoMaintainTypedBackoffKey(phase, colName))
	m.autoMaintainTimeoutMu.Unlock()
}

type autoMaintainTextBackoffState struct {
	rootGeneration      uint64
	consecutiveTimeouts uint32
	nextEligibleAt      time.Time
}

func autoMaintainTextBackoffKey(colName, indexName string) string {
	return colName + "\x00" + indexName
}

func autoMaintainTextBackoffDuration(consecutiveTimeouts uint32) time.Duration {
	switch consecutiveTimeouts {
	case 0:
		return 0
	case 1:
		return time.Minute
	case 2:
		return 2 * time.Minute
	case 3:
		return 5 * time.Minute
	case 4:
		return 15 * time.Minute
	default:
		return 30 * time.Minute
	}
}

func (m *CollectionManager) isAutoMaintainTextBackedOff(colName, indexName string, rootGeneration uint64) bool {
	if m == nil || colName == "" || indexName == "" {
		return false
	}
	key := autoMaintainTextBackoffKey(colName, indexName)
	now := time.Now()
	m.autoMaintainTimeoutMu.Lock()
	st, ok := m.autoMaintainTextBackoff[key]
	if ok && st.rootGeneration != rootGeneration {
		delete(m.autoMaintainTextBackoff, key)
		ok = false
	}
	m.autoMaintainTimeoutMu.Unlock()
	return ok && now.Before(st.nextEligibleAt)
}

func (m *CollectionManager) recordAutoMaintainTextBackoff(colName, indexName string, rootGeneration uint64) {
	if m == nil || colName == "" || indexName == "" {
		return
	}
	key := autoMaintainTextBackoffKey(colName, indexName)
	m.autoMaintainTimeoutMu.Lock()
	if m.autoMaintainTextBackoff == nil {
		m.autoMaintainTextBackoff = make(map[string]autoMaintainTextBackoffState)
	}
	prev := m.autoMaintainTextBackoff[key]
	timeouts := uint32(1)
	if prev.rootGeneration == rootGeneration {
		timeouts = prev.consecutiveTimeouts + 1
	}
	m.autoMaintainTextBackoff[key] = autoMaintainTextBackoffState{
		rootGeneration:      rootGeneration,
		consecutiveTimeouts: timeouts,
		nextEligibleAt:      time.Now().Add(autoMaintainTextBackoffDuration(timeouts)),
	}
	m.autoMaintainTimeoutMu.Unlock()
}

func (m *CollectionManager) resetAutoMaintainTextBackoff(colName, indexName string) {
	if m == nil || colName == "" || indexName == "" {
		return
	}
	m.autoMaintainTimeoutMu.Lock()
	delete(m.autoMaintainTextBackoff, autoMaintainTextBackoffKey(colName, indexName))
	m.autoMaintainTimeoutMu.Unlock()
}

func (m *CollectionManager) autoMaintainCollectionTimeout(isPlan bool, colName string, base time.Duration) time.Duration {
	if m == nil || base <= 0 || base < time.Second {
		return base
	}
	m.autoMaintainTimeoutMu.Lock()
	var strikes uint32
	if isPlan {
		strikes = m.autoMaintainPlanTimeoutStrikes[colName]
	} else {
		strikes = m.autoMaintainGCTimeoutStrikes[colName]
	}
	m.autoMaintainTimeoutMu.Unlock()
	if strikes > 3 {
		strikes = 3
	}
	scaled := base << strikes
	if scaled > defaultAutoMaintainColumnAssetGCMaxAdaptiveDuration {
		return defaultAutoMaintainColumnAssetGCMaxAdaptiveDuration
	}
	return scaled
}

func (m *CollectionManager) recordAutoMaintainCollectionTimeout(isPlan bool, colName string) {
	if m == nil || colName == "" {
		return
	}
	m.autoMaintainTimeoutMu.Lock()
	if isPlan {
		if m.autoMaintainPlanTimeoutStrikes == nil {
			m.autoMaintainPlanTimeoutStrikes = make(map[string]uint32)
		}
		if m.autoMaintainPlanTimeoutStrikes[colName] < 3 {
			m.autoMaintainPlanTimeoutStrikes[colName]++
		}
	} else {
		if m.autoMaintainGCTimeoutStrikes == nil {
			m.autoMaintainGCTimeoutStrikes = make(map[string]uint32)
		}
		if m.autoMaintainGCTimeoutStrikes[colName] < 3 {
			m.autoMaintainGCTimeoutStrikes[colName]++
		}
	}
	m.autoMaintainTimeoutMu.Unlock()
}

func (m *CollectionManager) resetAutoMaintainCollectionTimeout(isPlan bool, colName string) {
	if m == nil || colName == "" {
		return
	}
	m.autoMaintainTimeoutMu.Lock()
	if isPlan {
		delete(m.autoMaintainPlanTimeoutStrikes, colName)
	} else {
		delete(m.autoMaintainGCTimeoutStrikes, colName)
	}
	m.autoMaintainTimeoutMu.Unlock()
}

func (m *CollectionManager) currentAutoMaintainCommitSeq() uint64 {
	if m == nil || m.db == nil {
		return 0
	}
	if st := m.db.State(); st != nil {
		return st.CommitSeq
	}
	return 0
}

type autoMaintainPlanCollectionEntry struct {
	reclaimableBytes int64
	totalBytes       int64
	hasPinnedDebt    bool
}

func (m *CollectionManager) autoMaintainExactColumnAssetDeletionSupported() bool {
	if m != nil && m.testDisableExactColumnAssetDeletion.Load() {
		return false
	}
	return rootpublication.StableRelativeNamespaceSupported()
}

func applyTypedStoragePlanStats(plan *backenddb.CollectionMaintenancePlan, tsStats TypedStorageCompactionStats) autoMaintainPlanCollectionEntry {
	return applyTypedStoragePlanStatsWithSupport(plan, tsStats, rootpublication.StableRelativeNamespaceSupported())
}

func applyTypedStoragePlanStatsWithSupport(plan *backenddb.CollectionMaintenancePlan, tsStats TypedStorageCompactionStats, exactDeletionSupported bool) autoMaintainPlanCollectionEntry {
	var entry autoMaintainPlanCollectionEntry
	if plan == nil || !tsStats.Enabled {
		return entry
	}
	if tsStats.RemainingPartCompactionDebt ||
		(tsStats.RemainingGCSegments > 0 && exactDeletionSupported) {
		plan.StructuralDebt = true
	}
	if tsStats.HasHiddenPinnedDebt {
		plan.HasHiddenPinnedDebt = true
		entry.hasPinnedDebt = true
	}
	if exactDeletionSupported {
		if tsStats.RemainingRewriteBytes > 0 {
			plan.ReclaimableBytes += tsStats.RemainingRewriteBytes
			entry.reclaimableBytes += tsStats.RemainingRewriteBytes
		}
		if tsStats.RemainingGCBytes > 0 {
			plan.ReclaimableBytes += tsStats.RemainingGCBytes
			entry.reclaimableBytes += tsStats.RemainingGCBytes
		}
	}
	if tsStats.ColumnAssetsTotalBytes > 0 {
		plan.ColumnAssetsTotalBytes += tsStats.ColumnAssetsTotalBytes
		entry.totalBytes = tsStats.ColumnAssetsTotalBytes
	}
	return entry
}

func (m *CollectionManager) resetAutoMaintainPlanCleanCoverage() {
	if m == nil {
		return
	}
	m.autoMaintainPlanCleanMu.Lock()
	clear(m.autoMaintainPlanRotationEntries)
	m.autoMaintainPlanCleanMu.Unlock()
}

// recordAutoMaintainPlanRotation merges per-collection planning results across
// budget-limited ticks at one stable CommitSeq, returning aggregate reclaimable
// bytes, aggregate column-asset total bytes, whether any scanned collection had
// pinned debt, and whether every column-store collection has been scanned.
func (m *CollectionManager) recordAutoMaintainPlanRotation(
	beforeSeq uint64,
	scanned map[string]autoMaintainPlanCollectionEntry,
	totalCols int,
) (aggReclaimable int64, aggTotal int64, aggPinned bool, complete bool) {
	if m == nil || totalCols <= 0 || len(scanned) == 0 {
		return 0, 0, false, false
	}
	afterSeq := m.currentAutoMaintainCommitSeq()
	m.autoMaintainPlanCleanMu.Lock()
	defer m.autoMaintainPlanCleanMu.Unlock()
	if afterSeq != beforeSeq {
		m.autoMaintainPlanCleanCommitSeq = afterSeq
		m.autoMaintainPlanCleanColCount = totalCols
		clear(m.autoMaintainPlanRotationEntries)
		for _, e := range scanned {
			aggReclaimable += e.reclaimableBytes
			aggTotal += e.totalBytes
			if e.hasPinnedDebt {
				aggPinned = true
			}
		}
		return aggReclaimable, aggTotal, aggPinned, false
	}
	if m.autoMaintainPlanCleanCommitSeq != beforeSeq || m.autoMaintainPlanCleanColCount != totalCols || m.autoMaintainPlanRotationEntries == nil {
		m.autoMaintainPlanCleanCommitSeq = beforeSeq
		m.autoMaintainPlanCleanColCount = totalCols
		m.autoMaintainPlanRotationEntries = make(map[string]autoMaintainPlanCollectionEntry, totalCols)
	}
	for name, e := range scanned {
		if name != "" {
			m.autoMaintainPlanRotationEntries[name] = e
		}
	}
	for _, e := range m.autoMaintainPlanRotationEntries {
		aggReclaimable += e.reclaimableBytes
		aggTotal += e.totalBytes
		if e.hasPinnedDebt {
			aggPinned = true
		}
	}
	return aggReclaimable, aggTotal, aggPinned, len(m.autoMaintainPlanRotationEntries) >= totalCols
}

func (m *CollectionManager) setAutoMaintainColumnAssetGCHint(name string) {
	if m == nil || name == "" {
		return
	}
	n := name
	m.autoMaintainColumnAssetGCHint.Store(&n)
}

func (m *CollectionManager) setAutoMaintainColumnAssetGCHintIfIdle(name string) {
	if m == nil || name == "" ||
		m.autoMaintainColumnAssetGCNoProgress.Load() > 0 ||
		m.autoMaintainColumnAssetGCRotationPending.Load() {
		return
	}
	n := name
	m.autoMaintainColumnAssetGCHint.CompareAndSwap(nil, &n)
}

func (m *CollectionManager) takeAutoMaintainColumnAssetGCHint() string {
	if m == nil {
		return ""
	}
	if p := m.autoMaintainColumnAssetGCHint.Swap(nil); p != nil {
		return *p
	}
	return ""
}

func (m *CollectionManager) drainPendingColumnarBuffersWithContext(ctx context.Context, metas []CollectionMeta, lockTimeout time.Duration) (deferred bool, err error) {
	if m == nil || m.db == nil || len(metas) == 0 {
		return false, nil
	}
	for _, meta := range metas {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled {
			continue
		}
		col, openErr := m.OpenCollection(meta.Name)
		if openErr != nil {
			if isClosedOnlyCollectionAutoMaintainError(openErr) {
				return false, nil
			}
			if isBenignCollectionAutoMaintainError(openErr) {
				continue
			}
			return false, openErr
		}
		state := getTypedColumnL0BufferState(col, false)
		if state == nil || (state.pendingRows.Load() == 0 && state.inFlightFlushes.Load() == 0) {
			continue
		}
		drainCtx, drainCancel := autoMaintainBoundedSubContext(ctx, lockTimeout)
		_, flushErr := col.flushColumnarBufferWithContext(drainCtx)
		if drainCancel != nil {
			drainCancel()
		}
		if flushErr != nil {
			if isLocalDeadlineOnlyError(ctx, flushErr) {
				return true, nil
			}
			if isClosedOnlyCollectionAutoMaintainError(flushErr) {
				return false, nil
			}
			if isBenignCollectionAutoMaintainError(flushErr) {
				continue
			}
			return false, flushErr
		}
	}
	return false, nil
}

func (m *CollectionManager) autoMaintainRewriteLockTimeout() time.Duration {
	if m != nil {
		if v := m.testAutoMaintainRewriteLockTimeout.Load(); v > 0 {
			return time.Duration(v)
		}
	}
	return defaultAutoMaintainColumnAssetGCMaxDuration
}

func (m *CollectionManager) autoMaintainColumnAssetGCBudget() (time.Time, time.Duration) {
	passBudget := defaultAutoMaintainColumnAssetGCPassBudget
	passStart := time.Now()
	if m != nil {
		if override := m.testAutoMaintainColumnAssetGCPassBudget.Load(); override < 0 {
			// Negative test override simulates an already-exhausted pass budget so
			// coordinator-path tests deterministically verify 1-collection-per-pass
			// budgeting and cursor rotation.
			passStart = passStart.Add(-time.Second)
			passBudget = time.Nanosecond
		} else if override > 0 {
			passBudget = time.Duration(override)
		}
	}
	return passStart, passBudget
}

func autoMaintainBoundedSubContext(parent context.Context, maxDuration time.Duration) (context.Context, context.CancelFunc) {
	if maxDuration <= 0 {
		if parent == nil {
			return context.Background(), nil
		}
		return parent, nil
	}
	if parent == nil {
		parent = context.Background()
	}
	if deadline, ok := parent.Deadline(); ok {
		if rem := time.Until(deadline); rem > 0 && rem < maxDuration {
			maxDuration = rem
		}
	}
	return context.WithTimeout(parent, maxDuration)
}

func (m *CollectionManager) autoMaintainColumnAssetGCPass(
	ctx context.Context,
	metas []CollectionMeta,
	passStart time.Time,
	passBudget time.Duration,
	singleCollectionMaxDuration time.Duration,
) (deletedSegments int, attempted int, budgetHit bool, err error) {
	return m.autoMaintainColumnAssetGCPassWithSupport(
		ctx,
		metas,
		passStart,
		passBudget,
		singleCollectionMaxDuration,
		rootpublication.StableRelativeNamespaceSupported(),
	)
}

func (m *CollectionManager) autoMaintainColumnAssetGCPassWithSupport(
	ctx context.Context,
	metas []CollectionMeta,
	passStart time.Time,
	passBudget time.Duration,
	singleCollectionMaxDuration time.Duration,
	deleteSupported bool,
) (deletedSegments int, attempted int, budgetHit bool, err error) {
	deletedSegments, attempted, budgetHit, _, _, _, err = m.autoMaintainColumnAssetGCPassDetailed(
		ctx,
		metas,
		passStart,
		passBudget,
		singleCollectionMaxDuration,
		deleteSupported,
	)
	return deletedSegments, attempted, budgetHit, err
}

func (m *CollectionManager) autoMaintainColumnAssetGCPassDetailed(
	ctx context.Context,
	metas []CollectionMeta,
	passStart time.Time,
	passBudget time.Duration,
	singleCollectionMaxDuration time.Duration,
	deleteSupported bool,
) (deletedSegments int, attempted int, budgetHit bool, continueRotation bool, fallbackCol *Collection, rewriteCols []*Collection, err error) {
	if m == nil || m.isClosing() || m.db == nil || len(metas) == 0 || !deleteSupported {
		return 0, 0, false, false, nil, nil, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, 0, false, false, nil, nil, err
		}
	}
	candidates := make([]CollectionMeta, 0, len(metas))
	for _, meta := range metas {
		cfg := meta.Options.ColumnStore
		if cfg != nil && cfg.Enabled && cfg.ActiveManifest != nil && cfg.RecoveryAuthoritativeManifest != nil && cfg.AssetManager != nil {
			candidates = append(candidates, meta)
		}
	}
	if len(candidates) == 0 {
		return 0, 0, false, false, nil, nil, nil
	}
	// Rotate starting position across passes using autoMaintainColumnAssetGCCursor
	// so a repeatedly busy or budget-exhausted collection (including slow dry-run
	// scans over clean collections) cannot starve other collections.
	start := int(m.autoMaintainColumnAssetGCCursor.Load() % uint64(len(candidates)))
	if hintName := m.takeAutoMaintainColumnAssetGCHint(); hintName != "" {
		for i, cand := range candidates {
			if cand.Name == hintName {
				start = i
				break
			}
		}
	}
	scanned := 0
	finishBudgetYield := func() (int, int, bool, bool, *Collection, []*Collection, error) {
		m.autoMaintainColumnAssetGCRotationPending.Store(true)
		if deletedSegments > 0 {
			m.autoMaintainColumnAssetGCNoProgress.Store(0)
			return deletedSegments, attempted, true, false, fallbackCol, rewriteCols, nil
		}
		if scanned <= 0 {
			return 0, attempted, true, false, fallbackCol, rewriteCols, nil
		}
		noProgress := m.autoMaintainColumnAssetGCNoProgress.Add(uint64(scanned))
		if noProgress < uint64(len(candidates)) {
			// Unvisited candidates remain in this rotation; signal the outer
			// worker to continue rotating without applying no-progress backoff.
			return 0, attempted, true, true, fallbackCol, rewriteCols, nil
		}
		// A complete rotation across all candidates made zero reclamation
		// progress (e.g., repeated single-collection timeouts); reset the
		// rotation counter and let the outer worker apply normal backoff.
		m.autoMaintainColumnAssetGCNoProgress.Store(0)
		return 0, attempted, true, false, fallbackCol, rewriteCols, nil
	}
	for offset := 0; offset < len(candidates); offset++ {
		if scanned > 0 && passBudget > 0 && time.Since(passStart) >= passBudget {
			return finishBudgetYield()
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return deletedSegments, attempted, false, false, fallbackCol, rewriteCols, err
			}
		}
		idx := (start + offset) % len(candidates)
		meta := candidates[idx]
		col, openErr := m.OpenCollection(meta.Name)
		if openErr != nil {
			if isClosedOnlyCollectionAutoMaintainError(openErr) {
				return deletedSegments, attempted, false, false, fallbackCol, rewriteCols, nil
			}
			if isBenignCollectionAutoMaintainError(openErr) {
				if m.isClosing() {
					return deletedSegments, attempted, false, false, fallbackCol, rewriteCols, nil
				}
				continue
			}
			return deletedSegments, attempted, false, false, fallbackCol, rewriteCols, openErr
		}
		if col == nil {
			continue
		}
		scanned++
		m.autoMaintainColumnAssetGCCursor.Store(uint64(idx + 1))
		// Share a single per-collection deadline across both the read-only
		// dry-run check and whole-segment destructive reclamation so total
		// wall-clock time per collection stays bounded by singleCollectionMaxDuration.
		colTimeout := m.autoMaintainCollectionTimeout(false, meta.Name, singleCollectionMaxDuration)
		colCtx, colCancel := autoMaintainBoundedSubContext(ctx, colTimeout)
		// Cheap read-only dry-run gate: avoids acquiring destructive GC write
		// locks or storage barriers when there are 0 reclaimable segments.
		gcDry, dryErr := col.ColumnAssetGC(colCtx, ColumnAssetGCOptions{DryRun: true})
		if dryErr != nil {
			if colCancel != nil {
				colCancel()
			}
			if isLocalDeadlineOnlyError(ctx, dryErr) {
				m.recordAutoMaintainCollectionTimeout(false, meta.Name)
				return finishBudgetYield()
			}
			if isClosedOnlyCollectionAutoMaintainError(dryErr) {
				return deletedSegments, attempted, false, false, fallbackCol, rewriteCols, nil
			}
			if isBenignCollectionAutoMaintainError(dryErr) {
				if m.isClosing() {
					return deletedSegments, attempted, false, false, fallbackCol, rewriteCols, nil
				}
				continue
			}
			return deletedSegments, attempted, false, false, fallbackCol, rewriteCols, dryErr
		}
		needsMixedRewrite := (gcDry.Plan.Complete && gcDry.Plan.Segments.Mixed > 0) ||
			(col.nativeJSON == nil && ordinaryColumnStableAuthorityEnabled() && !gcDry.Plan.Complete && gcDry.Plan.Segments.Unknown > 0)
		if gcDry.SegmentsEligible <= 0 {
			if colCancel != nil {
				colCancel()
			}
			m.resetAutoMaintainCollectionTimeout(false, meta.Name)
			if needsMixedRewrite {
				// Record standalone mixed/unknown-segment rewrite eligibility so
				// the outer maintenance pass executes it after whole-segment GC
				// under the outer context (never aborted mid-copy or mid-serving
				// restoration by a local 15s GC deadline).
				rewriteCols = append(rewriteCols, col)
			}
			continue
		}
		attempted++
		gcStats, gcErr := col.ColumnAssetGC(colCtx, ColumnAssetGCOptions{
			MaxStalePlanRetries: 2,
		})
		if colCancel != nil {
			colCancel()
		}
		if gcStats.SegmentsDeleted > 0 {
			deletedSegments += gcStats.SegmentsDeleted
		}
		if gcErr == nil && gcStats.SegmentsRetainedByRecoverableRoots > 0 &&
			!col.columnAssetReachabilityOlderSnapshotPinned(gcStats.Plan.PlanCommitSeq) &&
			fallbackCol == nil {
			// Record that at least one collection has eligible segments pinned
			// by a recoverable root (e.g. previous durable fallback root) so
			// the caller can advance the DB-global fallback once outside this
			// per-collection deadline loop. Segments retained only by
			// independent resource pins do not trigger unnecessary fallback
			// checkpoints.
			fallbackCol = col
		}
		if gcErr != nil {
			if isLocalDeadlineOnlyError(ctx, gcErr) {
				m.recordAutoMaintainCollectionTimeout(false, meta.Name)
				return finishBudgetYield()
			}
			if isClosedOnlyCollectionAutoMaintainError(gcErr) {
				return deletedSegments, attempted, false, false, fallbackCol, rewriteCols, nil
			}
			if isBenignCollectionAutoMaintainError(gcErr) {
				if m.isClosing() {
					return deletedSegments, attempted, false, false, fallbackCol, rewriteCols, nil
				}
				continue
			}
			return deletedSegments, attempted, false, false, fallbackCol, rewriteCols, gcErr
		}
		m.resetAutoMaintainCollectionTimeout(false, meta.Name)
		if needsMixedRewrite {
			rewriteCols = append(rewriteCols, col)
		}
	}
	m.autoMaintainColumnAssetGCRotationPending.Store(false)
	if len(rewriteCols) == 0 || deletedSegments > 0 {
		m.autoMaintainColumnAssetGCNoProgress.Store(0)
	}
	return deletedSegments, attempted, false, false, fallbackCol, rewriteCols, nil
}

func isLocalDeadlineOnlyError(parentCtx context.Context, err error) bool {
	if err == nil || (parentCtx != nil && parentCtx.Err() != nil) {
		return false
	}
	return isPureContextDeadlineExceeded(err)
}

func isPureContextDeadlineExceeded(err error) bool {
	if err == nil {
		return false
	}
	if err == context.DeadlineExceeded {
		return true
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		errs := multi.Unwrap()
		if len(errs) == 0 {
			return false
		}
		for _, sub := range errs {
			if !isPureContextDeadlineExceeded(sub) {
				return false
			}
		}
		return true
	}
	if wrapped := errors.Unwrap(err); wrapped != nil {
		return isPureContextDeadlineExceeded(wrapped)
	}
	return false
}

func isClosedOnlyCollectionAutoMaintainError(err error) bool {
	if err == nil {
		return false
	}
	if !isBenignCollectionAutoMaintainError(err) {
		return false
	}
	return isClosedCollectionAutoMaintainError(err)
}

func isClosedCollectionAutoMaintainError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, backenddb.ErrClosed) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "db closed") ||
		strings.Contains(msg, "database is closed") ||
		strings.Contains(msg, "collection manager is closed")
}

func isBenignCollectionAutoMaintainError(err error) bool {
	if err == nil {
		return false
	}
	hasStaleRoot := errors.Is(err, backenddb.ErrRecoverableRootSetStale) ||
		errors.Is(err, ErrColumnAssetGCPlanStale)
	return isBenignCollectionAutoMaintainErrorWithContext(err, hasStaleRoot)
}

func containsJoinedError(err error) bool {
	for err != nil {
		if _, ok := err.(interface{ Unwrap() []error }); ok {
			return true
		}
		err = errors.Unwrap(err)
	}
	return false
}

func isBenignCollectionAutoMaintainErrorWithContext(err error, allowInvalidCandidate bool) bool {
	if err == nil {
		return false
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		errs := multi.Unwrap()
		if len(errs) == 0 {
			return false
		}
		hasNonNil := false
		for _, sub := range errs {
			if sub == nil {
				continue
			}
			hasNonNil = true
			if !isBenignCollectionAutoMaintainErrorWithContext(sub, allowInvalidCandidate) {
				return false
			}
		}
		return hasNonNil
	}
	if wrapped := errors.Unwrap(err); wrapped != nil && containsJoinedError(wrapped) {
		return isBenignCollectionAutoMaintainErrorWithContext(wrapped, allowInvalidCandidate)
	}
	if allowInvalidCandidate && errors.Is(err, rootpublication.ErrInvalidCandidate) {
		return true
	}
	if errors.Is(err, ErrColumnAssetReachabilityIncomplete) ||
		errors.Is(err, ErrColumnAssetGCPlanStale) ||
		errors.Is(err, ErrConcurrentMutation) ||
		errors.Is(err, ErrIndexNotFound) ||
		errors.Is(err, errCollectionNotFound) ||
		errors.Is(err, errColumnAssetRewritePublishPreflightFailed) ||
		errors.Is(err, backenddb.ErrClosed) ||
		errors.Is(err, backenddb.ErrDurableWALCleanupProofStale) ||
		errors.Is(err, backenddb.ErrRecoverableRootSetStale) {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "replacement requires two recoverable durable slots") ||
		strings.Contains(msg, "db closed") ||
		strings.Contains(msg, "database is closed") ||
		strings.Contains(msg, "collection manager is closed")
}
