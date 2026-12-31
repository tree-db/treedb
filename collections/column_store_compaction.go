package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/node"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/storagemaintenance"
)

// ColumnStoreCompactOptions controls logical column-store compaction.
type ColumnStoreCompactOptions struct {
	// ReadIntegrity controls validation while reading existing column assets to
	// materialize the latest-visible row set. The zero value uses the default
	// column-asset read policy.
	ReadIntegrity ColumnAssetReadIntegrity
	// MergeInsertOnlyParts merges small insert-only typed-column generations
	// into bounded-memory merged generations even when there are no mutation parts.
	MergeInsertOnlyParts bool
	// TargetMergedPartRows targets this many rows per merged generation when
	// MergeInsertOnlyParts is enabled. Zero selects an automatic scale-,
	// schema-, and memory-aware target (starting at DefaultTargetMergedPartRows
	// and scaling up smoothly on high-memory hosts for large tables while
	// remaining conservative on memory-constrained machines).
	TargetMergedPartRows int
	// MaxWindowsPerCommit bounds how many insert-only merge windows are
	// combined into a single atomic root-publication commit wave. Zero defaults
	// to DefaultMaxInsertOnlyMergeWindowsPerCommit.
	MaxWindowsPerCommit int
	// MaxWindowWorkers optionally bounds the maximum number of insert-only merge
	// windows built concurrently within a commit wave. Zero selects an automatic
	// worker count bounded by GOMAXPROCS and WindowMemoryBudgetBytes; 1 forces
	// serial window builds.
	MaxWindowWorkers int
	// WindowMemoryBudgetBytes optionally bounds the estimated working-set memory
	// (in bytes) for concurrent in-flight insert-only compaction window builds.
	// Zero derives a conservative default from GOMEMLIMIT and host memory.
	WindowMemoryBudgetBytes int64
	// TypedColumnCompression optionally overrides declared-column granule
	// compression (e.g. zstd, auto) for merged parts built during compaction.
	TypedColumnCompression ColumnStoreTypedColumnCompression
	// AutoCodecProfile optionally overrides the AutoCodec profile ("",
	// "balanced", "speed", or "density") used when compaction builds parts with
	// AutoCodec enabled (TypedColumnCompression == "auto" or an AutoCodec
	// collection policy). Empty string preserves the collection's configured
	// ColumnStoreConfig.AutoCodecProfile (which defaults to "balanced").
	AutoCodecProfile string
	// CompressionGoal optionally overrides the semantic compression goal used
	// for L1 compaction parts (CompressionGoalBalanced,
	// CompressionGoalWriteSpeed, CompressionGoalReadLatency,
	// CompressionGoalStorageDense, CompressionGoalOff). Zero
	// (CompressionGoalAuto) preserves the collection's configured goal/policy.
	CompressionGoal CompressionGoal
	// BalanceProfile optionally overrides the semantic CompressionBalanceProfile
	// used for L1 compaction parts. Zero (CompressionBalanceAuto) preserves the
	// collection's configured balance profile / goal / policy unless
	// OverrideBalanceProfile is true.
	BalanceProfile CompressionBalanceProfile
	// OverrideBalanceProfile marks BalanceProfile as an explicit override even
	// when BalanceProfile is CompressionBalanceAuto (for example, COMPACT TABLE
	// WITH (compression_profile = 'auto') on a table configured with a non-auto
	// profile).
	OverrideBalanceProfile bool
	// GlobalSortMerge globally re-partitions and sort-merges insert-only
	// generations according to the collection's declared SortKey so output L1
	// parts have tightly bounded sort-key zone maps (adjacent parts may share a
	// boundary key when equal keys exceed TargetMergedPartRows). Requires
	// MergeInsertOnlyParts and a non-empty typed-column SortKey; otherwise it
	// falls back to standard insert-only window merging.
	GlobalSortMerge bool
	// GlobalSortMergeMemoryBudgetBytes optionally bounds in-memory column-data
	// staging and external sort-merge runs for GlobalSortMerge (zero uses a
	// conservative default). Note that when OmitPrimaryKeyIndex is false, atomic
	// single-wave root publication still materializes primary-key locators for
	// all rows; enable OmitPrimaryKeyIndex on large columnar tables to avoid
	// primary-key locator memory overhead.
	GlobalSortMergeMemoryBudgetBytes int64
	// Force rewrites the active manifest into a fresh isolated generation even
	// when there are no mutation parts or insert-only merge windows (for
	// example, to evacuate live parts out of a shared segment with unknown
	// prefix bytes so ColumnAssetGC can reclaim it).
	Force bool
}

var (
	columnStoreCompactionAfterPrepareHookMu sync.RWMutex
	columnStoreCompactionAfterPrepareHook   func(ColumnPublishPreparedAssets) error

	typedStorageCompactionPublishTestHookMu sync.RWMutex
	typedStorageCompactionPublishTestHook   func(releaseResources func(), publish func() (uint64, []uint64, error)) (uint64, []uint64, error)
)

func runTypedStorageCompactionPublish(releaseResources func(), publish func() (uint64, []uint64, error)) (uint64, []uint64, error) {
	typedStorageCompactionPublishTestHookMu.RLock()
	hook := typedStorageCompactionPublishTestHook
	typedStorageCompactionPublishTestHookMu.RUnlock()
	if hook == nil {
		return publish()
	}
	return hook(releaseResources, publish)
}

func setTypedStorageCompactionPublishTestHook(hook func(releaseResources func(), publish func() (uint64, []uint64, error)) (uint64, []uint64, error)) func() {
	typedStorageCompactionPublishTestHookMu.Lock()
	previous := typedStorageCompactionPublishTestHook
	typedStorageCompactionPublishTestHook = hook
	typedStorageCompactionPublishTestHookMu.Unlock()
	return func() {
		typedStorageCompactionPublishTestHookMu.Lock()
		typedStorageCompactionPublishTestHook = previous
		typedStorageCompactionPublishTestHookMu.Unlock()
	}
}

func runColumnStoreCompactionAfterPrepareHook(prepared ColumnPublishPreparedAssets) error {
	columnStoreCompactionAfterPrepareHookMu.RLock()
	hook := columnStoreCompactionAfterPrepareHook
	columnStoreCompactionAfterPrepareHookMu.RUnlock()
	if hook == nil {
		return nil
	}
	return hook(prepared)
}

func setColumnStoreCompactionAfterPrepareTestHook(hook func(ColumnPublishPreparedAssets) error) func() {
	columnStoreCompactionAfterPrepareHookMu.Lock()
	previous := columnStoreCompactionAfterPrepareHook
	columnStoreCompactionAfterPrepareHook = hook
	columnStoreCompactionAfterPrepareHookMu.Unlock()
	return func() {
		columnStoreCompactionAfterPrepareHookMu.Lock()
		columnStoreCompactionAfterPrepareHook = previous
		columnStoreCompactionAfterPrepareHookMu.Unlock()
	}
}

// ColumnStoreCompactStats summarizes a logical column-store compaction.
type ColumnStoreCompactStats struct {
	Compacted bool

	PreviousGeneration uint64
	NewGeneration      uint64
	ManifestRoot       uint64
	SystemRoot         uint64

	ManifestRecordsBefore int
	ManifestRecordsAfter  int
	PartsBefore           int
	PartsAfter            int
	MutationPartsBefore   int
	MutationPartsAfter    int

	RowsScanned       int
	DeletedRows       int
	RowsCompacted     int
	PhysicalBytesRead int64
	Commits           int

	AssetsPublished            int
	AggregateMetadataPublished int
	PublishedRefs              []ColumnAssetRef
	SupersededRefs             []ColumnAssetRef
}

type columnStoreCompactionState struct {
	snap           *backenddb.Snapshot
	catalog        *collectionCatalog
	meta           CollectionMeta
	cfg            ColumnStoreConfig
	rootName       string
	baseRoot       uint64
	baseCommitSeq  uint64
	baseSystemRoot uint64
	manifest       columnManifestSnapshot
	records        []columnManifestRecord
}

// ColumnStoreCompact collapses the current mutation-bearing column manifest
// lineage into one insert-only generation containing exactly latest-visible live
// rows. It rewrites only column assets/manifest metadata; primary document and
// index roots are unchanged.
func (c *Collection) ColumnStoreCompact(ctx context.Context, opts ColumnStoreCompactOptions) (ColumnStoreCompactStats, error) {
	return c.columnStoreCompactWithLockTimeoutAndPreempt(ctx, opts, 0, true)
}

func (c *Collection) columnStoreCompactFromBackground(ctx context.Context, opts ColumnStoreCompactOptions) (ColumnStoreCompactStats, error) {
	return c.columnStoreCompactWithLockTimeoutAndPreempt(ctx, opts, 0, false)
}

func (c *Collection) preemptBackgroundColumnCompaction(ctx context.Context) (func(), error) {
	ctrl := lookupBackgroundColumnCompactionController(c)
	if ctrl == nil {
		return func() {}, nil
	}
	return ctrl.beginForegroundPreempt(ctx)
}

func (c *Collection) lockMutationWithOptionalTimeout(ctx context.Context, timeout time.Duration) (collectionMutationUnlock, error) {
	lockCtx := ctx
	var lockCancel context.CancelFunc
	if timeout > 0 {
		lockCtx, lockCancel = autoMaintainBoundedSubContext(ctx, timeout)
	}
	unlock, err := c.lockMutationWithContext(lockCtx)
	if lockCancel != nil {
		lockCancel()
	}
	if err == nil {
		// Preserve the parent operation context rather than the canceled
		// acquisition-only timeout context for post-unlock work such as
		// deferred generation-summary refreshes.
		unlock.ctx = ctx
	}
	return unlock, err
}

func (c *Collection) columnStoreCompactWithLockTimeout(ctx context.Context, opts ColumnStoreCompactOptions, mutationLockTimeout time.Duration) (ColumnStoreCompactStats, error) {
	return c.columnStoreCompactWithLockTimeoutAndPreempt(ctx, opts, mutationLockTimeout, false)
}

func (c *Collection) columnStoreCompactWithLockTimeoutAndPreempt(ctx context.Context, opts ColumnStoreCompactOptions, mutationLockTimeout time.Duration, preemptBackground bool) (ColumnStoreCompactStats, error) {
	var stats ColumnStoreCompactStats
	if c == nil {
		return stats, errCollectionNil
	}
	if !compresspolicy.CompressionGoal(opts.CompressionGoal).Valid() {
		return stats, fmt.Errorf("collections: invalid compression_goal %d", opts.CompressionGoal)
	}
	if !opts.BalanceProfile.Valid() {
		return stats, fmt.Errorf("collections: unsupported compaction balance profile %d", opts.BalanceProfile)
	}
	if opts.AutoCodecProfile != "" {
		canonicalProfile, err := canonicalColumnStoreAutoCodecProfile(opts.AutoCodecProfile)
		if err != nil {
			return stats, err
		}
		opts.AutoCodecProfile = canonicalProfile
	}
	if (opts.OverrideBalanceProfile || opts.BalanceProfile != CompressionBalanceAuto) && (opts.CompressionGoal != CompressionGoalAuto || opts.AutoCodecProfile != "") {
		return stats, fmt.Errorf("collections: conflicting compaction overrides: balance_profile=%s cannot be combined with compression_goal=%s or auto_codec_profile=%q", opts.BalanceProfile, opts.CompressionGoal, opts.AutoCodecProfile)
	}
	if opts.CompressionGoal != CompressionGoalAuto && opts.AutoCodecProfile != "" {
		return stats, fmt.Errorf("collections: conflicting compaction overrides: compression_goal=%s and auto_codec_profile=%q cannot both be set", opts.CompressionGoal, opts.AutoCodecProfile)
	}
	if opts.TypedColumnCompression != "" {
		canonicalComp, err := canonicalCompactionTypedColumnCompression(opts.TypedColumnCompression)
		if err != nil {
			return stats, err
		}
		opts.TypedColumnCompression = canonicalComp
	}
	if c.nativeJSON != nil {
		return c.nativeColumnStoreCompact(ctx, opts)
	}
	if c.db == nil {
		return stats, errCollectionDBNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	if err := c.db.CheckStorageMaintenanceReady(); err != nil {
		return stats, err
	}
	if preemptBackground {
		releasePreempt, err := c.preemptBackgroundColumnCompaction(ctx)
		if err != nil {
			return stats, err
		}
		defer releasePreempt()
		releaseAutoMaintainPreempt := c.beginForegroundAutoMaintainTypedCompactPreempt()
		defer releaseAutoMaintainPreempt()
	}
	defer c.beginBackgroundIndexVacuumDeferral()()
	if err := c.waitBackgroundStorageMaintenanceIdle(ctx); err != nil {
		return stats, err
	}
	if mutationLockTimeout > 0 {
		flushCtx, flushCancel := autoMaintainBoundedSubContext(ctx, mutationLockTimeout)
		_, err := c.flushColumnarBufferWithContext(flushCtx)
		if flushCancel != nil {
			flushCancel()
		}
		if err != nil {
			return stats, err
		}
	} else if !preemptBackground {
		if _, err := c.flushColumnarBufferWithContext(ctx); err != nil {
			return stats, err
		}
	} else if _, err := c.FlushColumnarBuffer(); err != nil {
		return stats, err
	}
	var err error
	stats, err = c.columnStoreCompactWithPublishLock(ctx, opts, mutationLockTimeout)
	if stats.Compacted {
		c.invalidateTypedGraphPublication()
		c.invalidateOnlineVectorStates()
		c.closeCollectionAndSiblingVectorIndexPreparedSearchCaches()
	}
	return stats, err
}

func (c *Collection) invalidateTypedGraphPublication() {
	if c == nil || c.db == nil {
		return
	}
	coord := c.collectionSchemaCoordinator()
	if coord == nil {
		return
	}
	coord.typedPublicationDebtMu.Lock()
	defer coord.typedPublicationDebtMu.Unlock()
	defer coord.wakeTypedGraphPublicationWaitersLocked()
	for {
		state := coord.typedPublication.Load()
		if state == nil || state.invalid {
			return
		}
		invalid := *state
		invalid.invalid = true
		if coord.typedPublication.CompareAndSwap(state, &invalid) {
			return
		}
	}
}

func (c *Collection) closeCollectionAndSiblingVectorIndexPreparedSearchCaches() {
	if c == nil {
		return
	}
	_ = c.CloseVectorIndexPreparedSearchCache()
	name := c.currentMeta().Name
	seen := map[*Collection]struct{}{c: {}}
	var siblings []*Collection
	if c.manager != nil {
		c.manager.collectionsMu.RLock()
		for handle := range c.manager.collections {
			if handle == nil {
				continue
			}
			if _, ok := seen[handle]; ok {
				continue
			}
			if handle.currentMeta().Name == name {
				seen[handle] = struct{}{}
				siblings = append(siblings, handle)
			}
		}
		c.manager.collectionsMu.RUnlock()
	}
	if coord := c.collectionSchemaCoordinator(); coord != nil {
		for _, domain := range coord.snapshotDomains() {
			if domain.manager == nil {
				continue
			}
			domain.manager.collectionsMu.RLock()
			for handle := range domain.manager.collections {
				if handle == nil {
					continue
				}
				if _, ok := seen[handle]; ok {
					continue
				}
				if handle.currentMeta().Name == name {
					seen[handle] = struct{}{}
					siblings = append(siblings, handle)
				}
			}
			domain.manager.collectionsMu.RUnlock()
		}
	}
	for _, handle := range siblings {
		_ = handle.CloseVectorIndexPreparedSearchCache()
	}
}

func canonicalCompactionTypedColumnCompression(raw ColumnStoreTypedColumnCompression) (ColumnStoreTypedColumnCompression, error) {
	if strings.EqualFold(strings.TrimSpace(string(raw)), string(ColumnStoreTypedColumnCompressionZSTD)) {
		return ColumnStoreTypedColumnCompressionZSTD, nil
	}
	return canonicalColumnStoreTypedColumnCompression("typed_column_compression", raw)
}

func applyColumnStoreCompactionCompressionDefaults(cfg ColumnStoreConfig, opts *ColumnStoreCompactOptions) {
	if opts == nil {
		return
	}
	effectiveBalanceProfile := cfg.BalanceProfile
	effectiveGoal := cfg.CompressionGoal
	if opts.OverrideBalanceProfile || opts.BalanceProfile != CompressionBalanceAuto {
		effectiveBalanceProfile = opts.BalanceProfile
		effectiveGoal = CompressionGoalAuto
	} else if opts.CompressionGoal != CompressionGoalAuto {
		effectiveGoal = opts.CompressionGoal
		effectiveBalanceProfile = CompressionBalanceAuto
	} else if opts.AutoCodecProfile != "" {
		effectiveBalanceProfile = CompressionBalanceAuto
		effectiveGoal = CompressionGoalAuto
	}
	if opts.BalanceProfile == CompressionBalanceOff || opts.CompressionGoal == CompressionGoalOff {
		opts.TypedColumnCompression = ColumnStoreTypedColumnCompressionNone
	} else if opts.TypedColumnCompression == "" {
		if effectiveBalanceProfile == CompressionBalanceOff || effectiveGoal == CompressionGoalOff {
			opts.TypedColumnCompression = ColumnStoreTypedColumnCompressionNone
		} else if opts.OverrideBalanceProfile && opts.BalanceProfile == CompressionBalanceAuto {
			opts.TypedColumnCompression = ColumnStoreTypedColumnCompressionAuto
		} else if opts.AutoCodecProfile != "" {
			if cfg.TypedColumnCompression == ColumnStoreTypedColumnCompressionAuto ||
				cfg.CompressionPolicy == TypedColumnTieredAutoCodec ||
				cfg.BalanceProfile != CompressionBalanceAuto ||
				cfg.CompressionGoal != CompressionGoalAuto {
				opts.TypedColumnCompression = ColumnStoreTypedColumnCompressionAuto
			}
		} else if effectiveBalanceProfile != CompressionBalanceAuto || effectiveGoal != CompressionGoalAuto {
			opts.TypedColumnCompression = ColumnStoreTypedColumnCompressionAuto
		} else {
			switch cfg.CompressionPolicy {
			case TypedColumnTieredCompression:
				opts.TypedColumnCompression = TypedColumnCompressionZSTD
			case TypedColumnTieredAutoCodec:
				opts.TypedColumnCompression = ColumnStoreTypedColumnCompressionAuto
			}
		}
	}
}

func (c *Collection) columnStoreCompact(ctx context.Context, opts ColumnStoreCompactOptions) (ColumnStoreCompactStats, error) {
	return c.columnStoreCompactWithPublishLock(ctx, opts, 0)
}

func (c *Collection) columnStoreCompactWithPublishLock(ctx context.Context, opts ColumnStoreCompactOptions, mutationLockTimeout time.Duration) (ColumnStoreCompactStats, error) {
	state, closeState, err := c.loadColumnStoreCompactionState(ctx)
	if closeState != nil {
		defer closeState()
	}
	stats := ColumnStoreCompactStats{}
	if err != nil {
		return stats, err
	}
	stats.PreviousGeneration = state.manifest.Generation
	stats.ManifestRecordsBefore = len(state.records)

	if opts.AutoCodecProfile != "" {
		canonicalProfile, err := canonicalColumnStoreAutoCodecProfile(opts.AutoCodecProfile)
		if err != nil {
			return stats, err
		}
		opts.AutoCodecProfile = canonicalProfile
	}
	if !opts.BalanceProfile.Valid() {
		return stats, fmt.Errorf("collections: unsupported compaction balance profile %d", opts.BalanceProfile)
	}
	if (opts.OverrideBalanceProfile || opts.BalanceProfile != CompressionBalanceAuto) && (opts.CompressionGoal != CompressionGoalAuto || opts.AutoCodecProfile != "") {
		return stats, fmt.Errorf("collections: conflicting compaction overrides: balance_profile=%s cannot be combined with compression_goal=%s or auto_codec_profile=%q", opts.BalanceProfile, opts.CompressionGoal, opts.AutoCodecProfile)
	}
	if opts.CompressionGoal != CompressionGoalAuto && opts.AutoCodecProfile != "" {
		return stats, fmt.Errorf("collections: conflicting compaction overrides: compression_goal=%s and auto_codec_profile=%q cannot both be set", opts.CompressionGoal, opts.AutoCodecProfile)
	}
	applyColumnStoreCompactionCompressionDefaults(state.cfg, &opts)

	var preEvolGens map[uint64]bool
	hasPreEvolParts := false
	if state.cfg.SchemaEvolved && state.cfg.RetainedPayload == ColumnRetainedPayloadFull && len(state.cfg.Columns) > 1 {
		var preErr error
		preEvolGens, preErr = c.columnStoreCompactionPreEvolutionGenerationsFromDisk(state, opts.ReadIntegrity)
		if preErr != nil {
			return stats, preErr
		}
		hasPreEvolParts = len(preEvolGens) > 0
	}

	if state.cfg.AssetManager != nil && c.db != nil {
		if releaseBuild := enterActiveColumnAssetBuild(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace); releaseBuild != nil {
			defer releaseBuild()
		}
	}

	if !opts.Force && !hasPreEvolParts && opts.MergeInsertOnlyParts && state.cfg.PhysicalMutationParts == 0 {
		if opts.GlobalSortMerge {
			gsStats, handled, err := c.columnStoreCompactGlobalSortMerge(ctx, state, opts, stats, &closeState, mutationLockTimeout)
			if err != nil || handled {
				return gsStats, err
			}
		}
		windows, blockedRecompress, hasMutation, err := c.planInsertOnlyCompactionMergeWindowsForStateWithBlocked(state, opts)
		if err != nil {
			return stats, err
		}
		if !hasMutation {
			closeState()
			closeState = nil
			mergeStats, mergeErr := c.columnStoreCompactInsertOnlyMergeWithLockTimeout(ctx, windows, opts, stats, mutationLockTimeout)
			if mergeErr != nil {
				return mergeStats, mergeErr
			}
			if len(blockedRecompress) > 0 {
				maxMem := opts.WindowMemoryBudgetBytes
				if maxMem <= 0 {
					maxMem = resolveGlobalSortRawAutoTotalBudgetBytes()
				}
				return mergeStats, formatInsertOnlyBlockedRecompressError(blockedRecompress, maxMem)
			}
			return mergeStats, nil
		}
	}

	rows, visibilityDiag, err := c.materializeColumnStoreCompactionRowsWithPreEvolGens(ctx, state, opts.ReadIntegrity, preEvolGens, true)
	if err != nil {
		return stats, err
	}
	stats.MutationPartsBefore = visibilityDiag.MutationParts
	stats.RowsScanned = visibilityDiag.RowsScanned
	stats.DeletedRows = visibilityDiag.DeletedRows
	stats.PhysicalBytesRead = visibilityDiag.PhysicalBytesScanned
	if !opts.Force && !hasPreEvolParts && visibilityDiag.MutationParts == 0 && state.cfg.PhysicalMutationParts == 0 {
		return stats, nil
	}
	stats.RowsCompacted = len(rows)
	supersededRefs, err := columnStoreCompactionAllSupersededRefs(state.records, state.manifest.Generation, state.cfg.AssetManager.Namespace)
	if err != nil {
		return stats, err
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}

	prepState := state
	prepState.cfg = state.cfg.copy()
	allowCompactionZSTD := applyCompactionCompressionOverridesWithBalanceProfileExplicit(&prepState.cfg, opts.TypedColumnCompression, opts.AutoCodecProfile, opts.CompressionGoal, opts.BalanceProfile, opts.OverrideBalanceProfile)
	prepared, err := c.prepareColumnStoreCompactionAssets(prepState, allowCompactionZSTD, rows)
	if err != nil {
		return stats, err
	}
	ownedCleanupTargets := collectUnpublishedRebuildOwnedSegmentTargets(c.db.ColumnAssetRootDir(), &prepared)
	releasePrepared := func() {
		if prepared.stableResources != nil {
			prepared.stableResources.Release()
			prepared.stableResources = nil
		}
	}
	defer releasePrepared()
	cleanupPrepared := func(baseErr error) error {
		releasePrepared()
		if !prepared.stableResourcesRequired {
			if cleanupErr := cleanupColumnPreparedAssets(c.db.ColumnAssetRootDir(), prepared.Assets); cleanupErr != nil {
				return errors.Join(baseErr, cleanupErr)
			}
			return baseErr
		}
		// Safely unlink only freshly created O_EXCL segments owned exclusively
		// by this unpublished compaction pass after verifying exact parent and
		// child physical identities via StableIdentity + IdentityPinRegistry.
		// Rebound or shared segments are left untouched.
		if cleanupErr := c.deleteUnpublishedCompactionOwnedSegments(ownedCleanupTargets); cleanupErr != nil {
			return errors.Join(baseErr, cleanupErr)
		}
		return baseErr
	}
	if prepared.stableResourcesRequired || prepared.stableResources != nil {
		if err := validateStableColumnResourcesMatchPrepared(prepared.Assets, prepared.stableResources); err != nil {
			return stats, cleanupPrepared(err)
		}
	}
	if err := runColumnStoreCompactionAfterPrepareHook(prepared); err != nil {
		return stats, cleanupPrepared(err)
	}
	if err := ctx.Err(); err != nil {
		return stats, cleanupPrepared(err)
	}
	manifest, err := encodeColumnManifestForWrite(ColumnPublishManifestEncodeInput{
		Collection:        state.meta.Name,
		ColumnStore:       state.cfg,
		Operation:         ColumnPublishOperationInsert,
		AppliedCommandLSN: state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
		CurrentManifest:   state.cfg.ActiveManifest,
		Prepared:          prepared,
	})
	if err != nil {
		return stats, cleanupPrepared(fmt.Errorf("collections: column store compaction manifest encode failed: %w", err))
	}
	stats.NewGeneration = manifest.Identity.Generation
	stats.ManifestRecordsAfter = len(manifest.Records)

	updatedMeta, err := columnStoreCompactionUpdatedMeta(state.meta, manifest.Identity)
	if err != nil {
		return stats, cleanupPrepared(err)
	}
	policy, err := columnStoreCompactionManifestRootStoragePolicy(state)
	if err != nil {
		return stats, cleanupPrepared(err)
	}
	if err := ctx.Err(); err != nil {
		return stats, cleanupPrepared(err)
	}
	identityRecord := encodeColumnManifestIdentityRecordArray(manifest.Identity)
	deltaIter := columnStoreCompactionManifestDeltaIterator(identityRecord, state.records, manifest.Records)
	durableRequirements, err := stableColumnManifestDurableRequirements(manifest.Records, manifest.Identity.Generation, state.cfg.AssetManager.Namespace)
	if err != nil {
		_ = deltaIter.Close()
		return stats, cleanupPrepared(fmt.Errorf("collections: compaction durable requirements: %w", err))
	}
	durableRequirements, _, err = c.unionTypedGraphBaseRequirements(durableRequirements, state.catalog.typedGraphBase)
	if err != nil {
		_ = deltaIter.Close()
		return stats, cleanupPrepared(err)
	}
	rootNames := []string{state.rootName}
	baseRootIDs := map[string]uint64{state.rootName: state.baseRoot}
	var locatorBaseRoot uint64
	var locatorPolicy backenddb.OrderedRootStoragePolicy
	var locatorIter iterator.UnsafeIterator
	if len(rows) > 0 && !columnStoreOmitPrimaryKeyIndex(state.meta) {
		locatorRootName := collectionColumnRowLocatorRootName(state.meta.Name)
		locatorBaseRoot = state.catalog.rootID(locatorRootName)
		locatorPolicy, err = collectionRootStoragePolicyForDB(c.db, state.meta, locatorRootName)
		if err != nil {
			_ = deltaIter.Close()
			return stats, cleanupPrepared(err)
		}
		locatorDocuments := make([]columnWriteDocument, len(rows))
		for i := range rows {
			locatorDocuments[i].ID = rows[i].ID
		}
		supersededGens := make(map[uint64]struct{}, len(state.manifest.Parts))
		for _, part := range state.manifest.Parts {
			if part.GenerationID != 0 {
				supersededGens[part.GenerationID] = struct{}{}
			}
		}
		locatorTable, err := buildColumnPrimaryRowLocatorTableWithOptions(ColumnPublishPlan{
			Operation:             ColumnPublishOperationInsert,
			AppliedCommandLSN:     state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
			UpdatedActiveManifest: manifest.Identity,
			Rows:                  len(rows),
		}, locatorDocuments, columnPrimaryRowLocatorBuildOptions{
			snap:                  state.snap,
			roots:                 state.catalog.rootStack(locatorRootName),
			allowRange:            columnMetaAllowsRangeLocators(state.meta),
			supersededGenerations: supersededGens,
		})
		if err != nil {
			_ = deltaIter.Close()
			return stats, cleanupPrepared(err)
		}
		locatorIter = locatorTable.NewIterator(nil, nil)
		rootNames = append(rootNames, locatorRootName)
		baseRootIDs[locatorRootName] = locatorBaseRoot
	}
	preflight := c.columnStoreCompactionRootDescriptorPreflight(state, rootNames, baseRootIDs)
	// Acquire domain.mutationMu only for the brief publish + catalog/meta
	// update critical section so foreground writes are never blocked across
	// snapshot materialization, column compression, or locator construction.
	unlock, err := c.lockMutationWithOptionalTimeout(ctx, mutationLockTimeout)
	if err != nil {
		_ = deltaIter.Close()
		if locatorIter != nil {
			_ = locatorIter.Close()
		}
		return stats, cleanupPrepared(err)
	}
	defer unlock.Unlock()
	// The maintenance publisher owns and releases the producer closure once it
	// is attached to the candidate durable slot.
	durableResources := prepared.stableResources
	prepared.stableResources = nil
	orderedInputs := []backenddb.StorageMaintenanceRootDeltaPublishInput{{
		BaseRoot:                    state.baseRoot,
		Iter:                        deltaIter,
		StoragePolicy:               policy,
		DurableResources:            durableResources,
		DurableResourceRequirements: durableRequirements,
	}}
	if locatorIter != nil {
		orderedInputs = append(orderedInputs, backenddb.StorageMaintenanceRootDeltaPublishInput{
			BaseRoot:      locatorBaseRoot,
			Iter:          locatorIter,
			StoragePolicy: locatorPolicy,
		})
	}
	newSystemRoot, rootIDs, err := c.db.PublishOrderedRootDeltaGroupWithPreflightMaintenanceSystemDeltaBuilder(
		storagemaintenance.ColumnAssetRewritePlan(),
		orderedInputs,
		preflight,
		func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
			return c.buildColumnAssetRewriteSystemDeltaIteratorForMeta(state.meta, updatedMeta, state.baseCommitSeq, state.baseSystemRoot, rootNames, baseRootIDs, rootIDs)
		},
	)
	if err != nil {
		if columnAssetRewritePublishFailedBeforeApply(err) {
			return stats, cleanupPrepared(err)
		}
		return stats, err
	}
	if len(rootIDs) != len(rootNames) {
		return stats, unexpectedOrderedRootCountError(state.meta.Name, len(rootNames), len(rootIDs))
	}
	for _, rootID := range rootIDs {
		if rootID == 0 {
			return stats, unexpectedOrderedRootCountError(state.meta.Name, len(rootNames), len(rootIDs))
		}
	}
	stats.AssetsPublished = len(prepared.Assets)
	stats.AggregateMetadataPublished = columnStoreCompactionAggregateMetadataAssets(prepared.Assets)
	stats.PublishedRefs = columnStoreCompactionPreparedRefs(prepared.Assets)
	stats.SupersededRefs = supersededRefs
	stats.Compacted = true
	stats.Commits = 1
	stats.ManifestRoot = rootIDs[0]
	stats.SystemRoot = newSystemRoot
	stats.MutationPartsAfter = 0
	nextCatalog := cloneCatalogWithRootUpdates(state.catalog, updatedMeta, rootNames, rootIDs)
	c.setMeta(updatedMeta)
	c.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
	c.noteWriteDomainCatalog(newSystemRoot, nextCatalog)
	c.invalidateTypedGraphPublication()
	return stats, nil
}

func (c *Collection) loadColumnStoreCompactionState(ctx context.Context) (columnStoreCompactionState, func(), error) {
	return c.loadColumnStoreCompactionStateWithBudget(ctx, nil)
}

func (c *Collection) loadColumnStoreCompactionStateWithBudget(ctx context.Context, cold *typedGraphColdLimits) (columnStoreCompactionState, func(), error) {
	if err := ctx.Err(); err != nil {
		return columnStoreCompactionState{}, nil, err
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return columnStoreCompactionState{}, nil, backenddb.ErrClosed
	}
	closeState := func() { _ = snap.Close() }
	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	if err != nil {
		closeState()
		return columnStoreCompactionState{}, nil, err
	}
	if catalog == nil {
		closeState()
		return columnStoreCompactionState{}, nil, errCollectionNotFound
	}
	state, err := c.loadColumnStoreCompactionStateFromSnapshot(ctx, snap, catalog, cold)
	if err != nil {
		closeState()
		return columnStoreCompactionState{}, nil, err
	}
	return state, closeState, nil
}

func (c *Collection) loadColumnStoreCompactionStateFromSnapshot(ctx context.Context, snap *backenddb.Snapshot, catalog *collectionCatalog, cold *typedGraphColdLimits) (columnStoreCompactionState, error) {
	if err := ctx.Err(); err != nil {
		return columnStoreCompactionState{}, err
	}
	if snap == nil {
		return columnStoreCompactionState{}, backenddb.ErrClosed
	}
	if catalog == nil {
		return columnStoreCompactionState{}, errCollectionNotFound
	}
	meta := catalog.meta
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled {
		return columnStoreCompactionState{}, errors.New("collections: column store compaction requires enabled column_store")
	}
	cfg := meta.Options.ColumnStore.copy()
	if cfg.ActiveManifest == nil {
		return columnStoreCompactionState{}, errors.New("collections: column store compaction requires active column manifest")
	}
	if cfg.RecoveryAuthoritativeManifest == nil {
		return columnStoreCompactionState{}, errors.New("collections: column store compaction requires recovery-authoritative column manifest")
	}
	if !columnManifestIdentityValueEqual(*cfg.ActiveManifest, *cfg.RecoveryAuthoritativeManifest) {
		return columnStoreCompactionState{}, errors.New("collections: column store compaction requires active recovery-authoritative manifest")
	}
	if cfg.AssetManager == nil {
		return columnStoreCompactionState{}, errors.New("collections: column store compaction requires column asset manager metadata")
	}
	rootName := collectionColumnManifestRootName(meta.Name)
	if cfg.ManifestRoot != nil && cfg.ManifestRoot.Name != "" {
		rootName = cfg.ManifestRoot.Name
	}
	baseRoot := catalog.rootID(rootName)
	if baseRoot == 0 {
		return columnStoreCompactionState{}, fmt.Errorf("collections: column store compaction missing manifest root %q", rootName)
	}
	if err := validateColumnManifestIdentityAtRoot(snap, baseRoot, *cfg.ActiveManifest); err != nil {
		return columnStoreCompactionState{}, err
	}
	if cfg.RecoveryAuthoritativeAppliedCommandLSN == 0 {
		return columnStoreCompactionState{}, errors.New("collections: column store compaction requires recovery-authoritative AppliedCommandLSN")
	}
	if cold != nil {
		if err := validateTypedGraphColdManifestBudget(ctx, snap, baseRoot, *cold); err != nil {
			return columnStoreCompactionState{}, err
		}
	}
	records, err := loadColumnManifestRecordsFromRoot(snap, baseRoot)
	if err != nil {
		return columnStoreCompactionState{}, err
	}
	manifest, err := decodeColumnManifestSnapshotForScan(records)
	if err != nil {
		return columnStoreCompactionState{}, err
	}
	if err := validateColumnManifestSnapshot(manifest, records, cfg, *cfg.ActiveManifest, meta.Name, "column store compaction"); err != nil {
		return columnStoreCompactionState{}, err
	}
	return columnStoreCompactionState{
		snap:           snap,
		catalog:        catalog,
		meta:           meta,
		cfg:            cfg,
		rootName:       rootName,
		baseRoot:       baseRoot,
		baseCommitSeq:  snapshotCommitSeq(snap),
		baseSystemRoot: snapshotSystemRoot(snap),
		manifest:       manifest,
		records:        records,
	}, nil
}

func (c *Collection) materializeColumnStoreCompactionRows(ctx context.Context, state columnStoreCompactionState, readIntegrity ColumnAssetReadIntegrity) ([]columnDeclaredRow, columnPhysicalScanDiagnostics, error) {
	return c.materializeColumnStoreCompactionRowsWithPreEvolGens(ctx, state, readIntegrity, nil, false)
}

func (c *Collection) materializeColumnStoreCompactionRowsWithPreEvolGens(ctx context.Context, state columnStoreCompactionState, readIntegrity ColumnAssetReadIntegrity, preEvolGens map[uint64]bool, preEvolGensResolved bool) ([]columnDeclaredRow, columnPhysicalScanDiagnostics, error) {
	if columnStoreOmitPrimaryKeyIndex(state.meta) {
		genSet := make(map[uint64]struct{}, len(state.records))
		for _, rec := range state.records {
			if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
				continue
			}
			part, err := decodeColumnManifestPartRecord(rec.value)
			if err != nil {
				return nil, columnPhysicalScanDiagnostics{}, err
			}
			if part.PartRole == ColumnManifestPartRoleTombstone {
				continue
			}
			if part.AssetRef.Generation != 0 {
				genSet[part.AssetRef.Generation] = struct{}{}
			}
		}
		if len(genSet) == 0 {
			return nil, columnPhysicalScanDiagnostics{}, nil
		}
		rows, physBytes, err := c.materializeInsertOnlyWindowRows(ctx, state, genSet, readIntegrity)
		if err != nil {
			return nil, columnPhysicalScanDiagnostics{}, err
		}
		return rows, columnPhysicalScanDiagnostics{
			RowsScanned:          len(rows),
			PhysicalBytesScanned: physBytes,
		}, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, columnPhysicalScanDiagnostics{}, err
		}
	}
	if state.cfg.AssetManager == nil {
		return nil, columnPhysicalScanDiagnostics{}, errors.New("collections: physical column scan requires column asset manager metadata")
	}
	cipher, cipherBound := resolveHandleColumnAssetCipher(c.db)
	visible, err := func() (res columnPhysicalVisibilityResult, retErr error) {
		scanReadCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
		if err != nil {
			return columnPhysicalVisibilityResult{}, err
		}
		scanReadCache.operationLocal = c.nativeOperationLocalReads
		scanReadCache.returnViews = !c.nativeOperationLocalReads
		scanReadCache.setCipherBound(cipher, cipherBound)
		defer func() {
			if closeErr := scanReadCache.close(); closeErr != nil {
				retErr = errors.Join(retErr, closeErr)
			}
		}()
		return c.scanColumnPhysicalVisibleRowsAtSnapshotForTargetsWithReadCache(state.snap, state.catalog, state.meta.Name, state.baseRoot, state.cfg, true, nil, nil, readIntegrity, ctx, &scanReadCache, len(state.cfg.Columns))
	}()
	if err != nil {
		return nil, visible.Diagnostics, err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, visible.Diagnostics, err
		}
	}
	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
	if err != nil {
		return nil, visible.Diagnostics, err
	}
	readCache.operationLocal = c.nativeOperationLocalReads
	readCache.returnViews = !c.nativeOperationLocalReads
	readCache.setCipherBound(cipher, cipherBound)
	defer func() { _ = readCache.close() }()
	if !preEvolGensResolved && state.cfg.SchemaEvolved && state.cfg.RetainedPayload == ColumnRetainedPayloadFull && len(state.cfg.Columns) > 1 {
		preEvolGens, err = c.columnStoreCompactionPreEvolutionGenerations(state, &readCache)
		if err != nil {
			return nil, visible.Diagnostics, err
		}
	}
	var (
		preEvolResolver templateV1Resolver
		preEvolDocBuf   []byte
		primaryRoot     string
	)
	if len(preEvolGens) > 0 {
		primaryRoot = state.catalog.primaryRootName
		if primaryRoot == "" {
			primaryRoot = collectionPrimaryRootName(state.meta.Name)
		}
		if normalizedDocumentFormat(state.meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
			preEvolResolver = &templateV1SnapshotResolver{
				snap:   state.snap,
				rootID: state.catalog.rootID(collectionTemplateRootName(state.meta.Name)),
				byID:   make(map[uint64]*templateV1Template),
				byHash: make(map[[32]byte]*templateV1Template),
			}
		}
	}
	typedCache := typedColumnPartReconstructionCache{ReadCache: &readCache}
	rows := make([]columnDeclaredRow, 0, len(visible.Rows))
	var typedScratch []columnDeclaredValue
	var fullScratch []columnDeclaredValue
	for _, row := range visible.Rows {
		if err := ctx.Err(); err != nil {
			return nil, visible.Diagnostics, err
		}
		if row.Deleted {
			continue
		}
		if preEvolGens[row.Generation] {
			docBytes, found, getErr := collectionGetAppendAtCatalogRoot(state.snap, state.catalog, primaryRoot, row.ID, preEvolDocBuf[:0])
			if getErr != nil {
				return nil, visible.Diagnostics, fmt.Errorf("collections: compaction pre-evolution primary doc read: %w", getErr)
			}
			preEvolDocBuf = docBytes
			if !found {
				continue
			}
			extracted, extErr := extractColumnDeclaredRowsFromDocumentsForFormat(state.meta, []columnWriteDocument{{ID: row.ID, Document: docBytes}}, preEvolResolver)
			if extErr != nil {
				return nil, visible.Diagnostics, fmt.Errorf("collections: compaction pre-evolution doc extract: %w", extErr)
			}
			if len(extracted) == 1 {
				rows = append(rows, extracted[0])
			}
			continue
		}
		typedValues, err := c.typedColumnPartValuesForVisibleRowAtSnapshotIntoWithCache(state.snap, state.baseRoot, state.cfg, row, &typedCache, typedScratch)
		if err != nil {
			return nil, visible.Diagnostics, err
		}
		typedScratch = typedValues.Values
		fullValues, err := mergeColumnReconstructionValuesInto(state.cfg, row.Values, typedValues.Values, fullScratch)
		if err != nil {
			return nil, visible.Diagnostics, err
		}
		fullScratch = fullValues
		rows = append(rows, columnDeclaredRow{
			ID:     bytes.Clone(row.ID),
			Values: cloneColumnDeclaredValuesInto(row.Values, fullValues),
		})
	}
	return rows, visible.Diagnostics, nil
}

// columnStoreCompactionPreEvolHeaderScanCount counts pre-evolution typed-part
// header scans performed during compaction (used by tests to verify zero scans
// on non-evolved collections and at most one scan per evolved compaction).
var columnStoreCompactionPreEvolHeaderScanCount atomic.Int64

func (c *Collection) columnStoreCompactionPreEvolutionGenerations(state columnStoreCompactionState, readCache *columnPhysicalAssetReadCache) (map[uint64]bool, error) {
	if !state.cfg.Enabled || !state.cfg.SchemaEvolved || state.cfg.RetainedPayload != ColumnRetainedPayloadFull || len(state.cfg.Columns) <= 1 {
		return nil, nil
	}
	columnStoreCompactionPreEvolHeaderScanCount.Add(1)
	wantVersion := uint32(state.cfg.SchemaHash)
	prefixes := typedColumnPrefixSchemaVersionsForConfig(state.cfg)
	var (
		out        map[uint64]bool
		rawScratch []byte
	)
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return nil, err
		}
		if part.AssetRef.Kind != ColumnAssetKindTCS1TypedColumnPart || part.PartRole == ColumnManifestPartRoleTombstone {
			continue
		}
		if part.AssetRef.Generation > state.manifest.Generation {
			continue
		}
		raw, err := readCache.read(part.AssetRef, rawScratch)
		if err != nil {
			return nil, fmt.Errorf("collections: compaction pre-evolution header read generation=%d part_id=%d: %w", part.AssetRef.Generation, part.AssetRef.PartID, err)
		}
		rawScratch = raw
		gotVersion, err := typedColumnAdapterImageSchemaVersion(raw)
		if err != nil {
			return nil, fmt.Errorf("collections: compaction pre-evolution header parse generation=%d part_id=%d: %w", part.AssetRef.Generation, part.AssetRef.PartID, err)
		}
		if gotVersion != wantVersion {
			matched := false
			for _, p := range prefixes {
				if p.SchemaVersion == gotVersion {
					matched = true
					break
				}
			}
			if !matched {
				return nil, fmt.Errorf("collections: compaction typed_column_part generation=%d part_id=%d schema_version=%d want %d", part.AssetRef.Generation, part.AssetRef.PartID, gotVersion, wantVersion)
			}
			if out == nil {
				out = make(map[uint64]bool)
			}
			out[part.AssetRef.Generation] = true
		}
	}
	return out, nil
}

func (c *Collection) columnStoreCompactionPreEvolutionGenerationsFromDisk(state columnStoreCompactionState, readIntegrity ColumnAssetReadIntegrity) (map[uint64]bool, error) {
	if !state.cfg.Enabled || !state.cfg.SchemaEvolved || state.cfg.RetainedPayload != ColumnRetainedPayloadFull || len(state.cfg.Columns) <= 1 {
		return nil, nil
	}
	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
	if err != nil {
		return nil, err
	}
	readCache.operationLocal = c.nativeOperationLocalReads
	readCache.returnViews = !c.nativeOperationLocalReads
	readCache.setCipherBound(resolveHandleColumnAssetCipher(c.db))
	defer func() { _ = readCache.close() }()
	return c.columnStoreCompactionPreEvolutionGenerations(state, &readCache)
}

type resolvedCompactionCompressionPlan struct {
	prepCfg             ColumnStoreConfig
	allowCompactionZSTD bool
	effectiveGoalOff    bool
	isAutoTarget        bool
	forceRecompress     bool
}

func resolveCompactionCompressionPlan(stateCfg ColumnStoreConfig, opts ColumnStoreCompactOptions) resolvedCompactionCompressionPlan {
	prepCfg := stateCfg.copy()
	allowZSTD := applyCompactionCompressionOverridesWithBalanceProfileExplicit(&prepCfg, opts.TypedColumnCompression, opts.AutoCodecProfile, opts.CompressionGoal, opts.BalanceProfile, opts.OverrideBalanceProfile)
	effectiveGoalOff := prepCfg.BalanceProfile == CompressionBalanceOff || prepCfg.CompressionGoal == CompressionGoalOff
	hasOverride := opts.TypedColumnCompression != "" ||
		opts.AutoCodecProfile != "" ||
		opts.CompressionGoal != CompressionGoalAuto ||
		opts.OverrideBalanceProfile ||
		opts.BalanceProfile != CompressionBalanceAuto ||
		stateCfg.BalanceProfile != CompressionBalanceAuto ||
		stateCfg.CompressionGoal != CompressionGoalAuto ||
		stateCfg.CompressionPolicy != TypedColumnCompressionPolicyDefault
	isAutoTarget := hasOverride && !allowZSTD && !effectiveGoalOff && prepCfg.TypedColumnCompression == ColumnStoreTypedColumnCompressionAuto
	forceRecompress := isAutoTarget ||
		effectiveGoalOff ||
		allowZSTD ||
		prepCfg.TypedColumnCompression != stateCfg.TypedColumnCompression ||
		(opts.TypedColumnCompression != "" && opts.TypedColumnCompression != stateCfg.TypedColumnCompression)
	return resolvedCompactionCompressionPlan{
		prepCfg:             prepCfg,
		allowCompactionZSTD: allowZSTD,
		effectiveGoalOff:    effectiveGoalOff,
		isAutoTarget:        isAutoTarget,
		forceRecompress:     forceRecompress,
	}
}

func applyCompactionCompressionOverridesWithBalanceProfile(prepCfg *ColumnStoreConfig, override ColumnStoreTypedColumnCompression, autoCodecProfile string, compressionGoal CompressionGoal, balanceProfile CompressionBalanceProfile) bool {
	return applyCompactionCompressionOverridesWithBalanceProfileExplicit(prepCfg, override, autoCodecProfile, compressionGoal, balanceProfile, false)
}

func applyCompactionCompressionOverridesWithBalanceProfileExplicit(prepCfg *ColumnStoreConfig, override ColumnStoreTypedColumnCompression, autoCodecProfile string, compressionGoal CompressionGoal, balanceProfile CompressionBalanceProfile, overrideBalanceProfile bool) bool {
	if prepCfg != nil {
		if overrideBalanceProfile || balanceProfile != CompressionBalanceAuto {
			prepCfg.BalanceProfile = balanceProfile
			prepCfg.CompressionGoal = CompressionGoalAuto
			prepCfg.AutoCodecProfile = ""
			if overrideBalanceProfile && balanceProfile == CompressionBalanceAuto {
				prepCfg.CompressionPolicy = TypedColumnCompressionPolicyDefault
			}
		} else if compressionGoal != CompressionGoalAuto {
			// Explicit compaction CompressionGoal is authoritative over any
			// inherited BalanceProfile/AutoCodecProfile on the collection config.
			prepCfg.BalanceProfile = CompressionBalanceAuto
			prepCfg.CompressionGoal = compressionGoal
			prepCfg.AutoCodecProfile = ""
		} else if autoCodecProfile != "" {
			// Explicit compaction AutoCodecProfile override supersedes any
			// inherited BalanceProfile/CompressionGoal on the collection config.
			prepCfg.BalanceProfile = CompressionBalanceAuto
			prepCfg.CompressionGoal = CompressionGoalAuto
			prepCfg.AutoCodecProfile = autoCodecProfile
		}
	}
	return applyCompactionTypedColumnCompressionOverride(prepCfg, override)
}

func applyCompactionCompressionOverridesWithGoal(prepCfg *ColumnStoreConfig, override ColumnStoreTypedColumnCompression, autoCodecProfile string, compressionGoal CompressionGoal) bool {
	return applyCompactionCompressionOverridesWithBalanceProfile(prepCfg, override, autoCodecProfile, compressionGoal, CompressionBalanceAuto)
}

func applyCompactionCompressionOverrides(prepCfg *ColumnStoreConfig, override ColumnStoreTypedColumnCompression, autoCodecProfile string) bool {
	return applyCompactionCompressionOverridesWithGoal(prepCfg, override, autoCodecProfile, CompressionGoalAuto)
}

func applyCompactionTypedColumnCompressionOverride(prepCfg *ColumnStoreConfig, override ColumnStoreTypedColumnCompression) bool {
	if prepCfg == nil {
		return false
	}
	if prepCfg.BalanceProfile != CompressionBalanceAuto || prepCfg.CompressionGoal != CompressionGoalAuto {
		// L1 compaction clears CompressionPolicy so policy resolution evaluates
		// TierGen1ColumnL1 (or explicit BalanceProfile tier) via compresspolicy
		// instead of TierGen0ColumnL0.
		prepCfg.CompressionPolicy = TypedColumnCompressionPolicyDefault
		if prepCfg.BalanceProfile == CompressionBalanceOff || prepCfg.CompressionGoal == CompressionGoalOff {
			prepCfg.TypedColumnCompression = ColumnStoreTypedColumnCompressionNone
			prepCfg.TypedColumnSectionCompression = ColumnStoreTypedColumnCompressionNone
			return false
		}
		if override == "" || override == ColumnStoreTypedColumnCompressionAuto || override == ColumnStoreTypedColumnCompressionZSTD {
			prepCfg.TypedColumnCompression = ColumnStoreTypedColumnCompressionAuto
			if prepCfg.TypedColumnSectionCompression != ColumnStoreTypedColumnCompressionNone {
				prepCfg.TypedColumnSectionCompression = ColumnStoreTypedColumnCompressionAuto
			}
			return false
		}
		prepCfg.TypedColumnCompression = override
		return false
	}
	if override == "" {
		return false
	}
	if override == ColumnStoreTypedColumnCompressionZSTD {
		return true
	}
	if override == ColumnStoreTypedColumnCompressionAuto {
		// L1 compaction clears CompressionPolicy so policy resolution uses
		// TierGen1ColumnL1 (default AutoCodecBalanced) rather than the L0
		// ingest TierGen0ColumnL0 (AutoCodecSpeed) policy.
		prepCfg.CompressionPolicy = TypedColumnCompressionPolicyDefault
		prepCfg.TypedColumnCompression = ColumnStoreTypedColumnCompressionAuto
		if prepCfg.TypedColumnSectionCompression != ColumnStoreTypedColumnCompressionNone {
			prepCfg.TypedColumnSectionCompression = ColumnStoreTypedColumnCompressionAuto
		}
		return false
	}
	prepCfg.TypedColumnCompression = override
	return false
}

func (c *Collection) prepareColumnStoreCompactionAssets(state columnStoreCompactionState, allowCompactionZSTD bool, rows []columnDeclaredRow) (ColumnPublishPreparedAssets, error) {
	prepared := ColumnPublishPreparedAssets{RowCount: len(rows)}
	if len(rows) == 0 {
		return prepared, nil
	}
	input := columnWritePublishInput{
		allowCompactionZSTD: allowCompactionZSTD,
		meta:                state.meta,
		operation:           ColumnPublishOperationInsert,
		rows:                len(rows),
		declaredRows:        rows,
		declaredRowsReady:   true,
	}
	return c.prepareColumnPhysicalAssetRowsForCompaction(prepared, input, ColumnPublishAssetPrepareInput{
		Collection:        state.meta.Name,
		ColumnStore:       state.cfg,
		Operation:         ColumnPublishOperationInsert,
		AppliedCommandLSN: state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
		CurrentManifest:   state.cfg.ActiveManifest,
	}, rows)
}

// prepareColumnPhysicalAssetRowsForCompaction writes compacted column assets
// into a fresh isolated segment (when stable namespace authority is supported)
// so compaction never appends back into the shared segment-000001.tca file
// containing superseded parts.
func (c *Collection) prepareColumnPhysicalAssetRowsForCompaction(prepared ColumnPublishPreparedAssets, input columnWritePublishInput, hookInput ColumnPublishAssetPrepareInput, rows []columnDeclaredRow) (ColumnPublishPreparedAssets, error) {
	generation := uint64(1)
	if hookInput.CurrentManifest != nil {
		generation = hookInput.CurrentManifest.Generation + 1
	}
	return (columnPhysicalAssetBuildContext{
		rootDir:      c.db.ColumnAssetRootDir(),
		registry:     c.db.StableResourceIdentityPinRegistry(),
		cipher:       handleColumnAssetWriteCipher(c.db),
		cipherBound:  true,
		singleOutput: ordinaryColumnStableAuthorityEnabled(),
	}).prepareRows(prepared, input, hookInput, rows, nil, nil, generation, columnPhysicalRowAssetPartID+input.partIDOffset, typedColumnPartAssetPartID)
}

func columnStoreCompactionUpdatedMeta(base CollectionMeta, identity ColumnManifestIdentity) (CollectionMeta, error) {
	if base.Options.ColumnStore == nil || !base.Options.ColumnStore.Enabled {
		return CollectionMeta{}, errors.New("collections: column store compaction requires enabled column_store")
	}
	updated := copyCollectionMeta(base)
	cfg := updated.Options.ColumnStore.copy()
	active := identity
	recovery := identity
	cfg.ActiveManifest = &active
	cfg.RecoveryAuthoritativeManifest = &recovery
	cfg.PhysicalMutationParts = 0
	cfg.SchemaEvolved = false
	updated.Options.ColumnStore = &cfg
	return normalizeCollectionMeta(updated)
}

func columnStoreCompactionManifestRootStoragePolicy(state columnStoreCompactionState) (backenddb.OrderedRootStoragePolicy, error) {
	if state.cfg.ManifestRoot == nil {
		return backenddb.OrderedRootStorageDefault, nil
	}
	return backendRootStoragePolicy(state.cfg.ManifestRoot.StoragePolicy)
}

func cleanupColumnPreparedAssets(rootDir string, assets []ColumnPreparedAsset) error {
	type cleanupTarget struct {
		path       string
		truncateTo int64
		maxEnd     int64
		remove     bool
	}
	targets := make(map[string]*cleanupTarget)
	var cleanupErrs []error
	for _, asset := range assets {
		ref := asset.Ref
		if ref.Namespace == "" || ref.FileID == 0 {
			continue
		}
		assetPath, err := columnAssetSegmentPath(rootDir, ref)
		if err != nil {
			cleanupErrs = append(cleanupErrs, err)
			continue
		}
		target := targets[assetPath]
		if target == nil {
			target = &cleanupTarget{path: assetPath, truncateTo: ref.Offset, maxEnd: ref.Offset + ref.Length}
			targets[assetPath] = target
		}
		if ref.Offset < target.truncateTo {
			target.truncateTo = ref.Offset
		}
		if end := ref.Offset + ref.Length; end > target.maxEnd {
			target.maxEnd = end
		}
	}
	for _, target := range targets {
		lock := columnAssetSegmentWriteLock(target.path)
		lock.Lock()
		info, err := os.Stat(target.path)
		if err != nil {
			lock.Unlock()
			if os.IsNotExist(err) {
				continue
			}
			cleanupErrs = append(cleanupErrs, err)
			continue
		}
		if info.Size() != target.maxEnd {
			lock.Unlock()
			// Another writer appended to the shared segment after these assets were
			// prepared. Leave the orphaned bytes for reachability/GC rather than
			// truncating potentially live refs from the winning manifest.
			continue
		}
		if target.truncateTo == 0 {
			target.remove = true
		}
		if target.remove {
			if err := os.Remove(target.path); err != nil && !os.IsNotExist(err) {
				cleanupErrs = append(cleanupErrs, err)
				lock.Unlock()
				continue
			}
			clearColumnAssetSegmentDirSyncKnown(target.path)
			_ = globalColumnAssetMmapPool.InvalidateSegment(target.path)
		} else if err := os.Truncate(target.path, target.truncateTo); err != nil && !os.IsNotExist(err) {
			cleanupErrs = append(cleanupErrs, err)
			lock.Unlock()
			continue
		} else {
			_ = globalColumnAssetMmapPool.InvalidateSegment(target.path)
		}
		lock.Unlock()
		if err := syncColumnAssetDir(filepath.Dir(target.path)); err != nil {
			cleanupErrs = append(cleanupErrs, err)
		}
	}
	return errors.Join(cleanupErrs...)
}

func (c *Collection) waitBackgroundStorageMaintenanceIdle(ctx context.Context) error {
	if c == nil {
		return nil
	}
	if c.db != nil {
		return c.db.WaitBackgroundStorageMaintenanceIdle(ctx)
	}
	if c.nativeJSON != nil && c.nativeJSON.db != nil {
		return c.nativeJSON.db.WaitBackgroundStorageMaintenanceIdle(ctx)
	}
	return nil
}

// deleteUnpublishedCompactionOwnedSegments removes unpublished compaction
// segments using exact parent/child StableIdentity verification,
// IdentityPinRegistry deletion leases, and parent-handle unlink/sync strictly
// when publication is known not to have applied. Rebound or pinned segments
// fail closed and are left untouched.
func (c *Collection) deleteUnpublishedCompactionOwnedSegments(targets []unpublishedRebuildOwnedSegmentTarget) error {
	if c == nil || c.db == nil || len(targets) == 0 {
		return nil
	}
	if !rootpublication.StableRelativeNamespaceSupported() {
		return nil
	}
	registry := c.db.StableResourceIdentityPinRegistry()
	if registry == nil {
		return nil
	}
	var cleanupErrs []error
	for _, target := range targets {
		if err := deleteUnpublishedRebuildOwnedSegment(registry, target); err != nil {
			cleanupErrs = append(cleanupErrs, err)
		}
	}
	return errors.Join(cleanupErrs...)
}

func (c *Collection) columnStoreCompactionRootDescriptorPreflight(state columnStoreCompactionState, rootNames []string, baseRootIDs map[string]uint64) backenddb.OrderedRootGroupPreflight {
	return func() error {
		if err := c.validateRootDescriptorSystemDeltaForMeta(state.meta, state.baseCommitSeq, state.baseSystemRoot, rootNames, baseRootIDs); err != nil {
			return errors.Join(errColumnAssetRewritePublishPreflightFailed, err)
		}
		return nil
	}
}

func columnStoreCompactionManifestDeltaIterator(identityRecord [columnManifestIdentityRecordSize]byte, oldRecords, newRecords []columnManifestRecord) *systemTargetIterator {
	entries := make([]systemTargetEntry, 0, 1+len(newRecords)+len(oldRecords))
	identityValue := make([]byte, len(identityRecord))
	copy(identityValue, identityRecord[:])
	entries = append(entries, systemTargetEntry{key: newColumnManifestIdentityRecordKey(), value: identityValue})
	newKeys := make(map[string]struct{}, len(newRecords))
	for _, record := range newRecords {
		newKeys[string(record.key)] = struct{}{}
		entries = append(entries, systemTargetEntry{key: bytes.Clone(record.key), value: bytes.Clone(record.value)})
	}
	for _, record := range oldRecords {
		if _, keep := newKeys[string(record.key)]; keep {
			continue
		}
		entries = append(entries, systemTargetEntry{key: bytes.Clone(record.key), flags: node.FlagTombstone})
	}
	sort.Slice(entries, func(i, j int) bool { return bytes.Compare(entries[i].key, entries[j].key) < 0 })
	return &systemTargetIterator{entries: entries}
}

// columnStoreCompactionRejectUnsupportedManifestRecords is retained for the
// native compaction path which does not yet invalidate vector graph records.
func columnStoreCompactionRejectUnsupportedManifestRecords(records []columnManifestRecord) error {
	for _, record := range records {
		if bytes.HasPrefix(record.key, columnManifestVectorGraphRecordPrefixBytes) || bytes.HasPrefix(record.key, columnVectorIndexStateRecordPrefixBytes) {
			return fmt.Errorf("%w: column store compaction with vector graph/index state records is not supported in C5", ErrColumnQueryPlanUnsupported)
		}
	}
	return nil
}

func columnStoreCompactionVectorRefsFromRecord(record columnManifestRecord, activeGeneration uint64, expectedNamespace string) ([]ColumnAssetRef, bool, error) {
	if bytes.HasPrefix(record.key, columnManifestVectorGraphRecordPrefixBytes) {
		graph, err := decodeColumnVectorGraphManifestRecord(record.value)
		if err != nil {
			return nil, true, fmt.Errorf("collections: decode vector graph manifest record during compaction: %w", err)
		}
		refs, err := columnVectorGraphManifestAssetRefsForScan(graph, activeGeneration, expectedNamespace)
		if err != nil {
			return nil, true, fmt.Errorf("collections: extract vector graph manifest refs during compaction: %w", err)
		}
		return refs, true, nil
	}
	if bytes.HasPrefix(record.key, columnVectorIndexStateRecordPrefixBytes) {
		state, err := decodeColumnVectorIndexStateRecord(record.value)
		if err != nil {
			return nil, true, fmt.Errorf("collections: decode vector index state record during compaction: %w", err)
		}
		refs, err := columnVectorIndexStateManifestAssetRefsForScan(state, activeGeneration, expectedNamespace)
		if err != nil {
			return nil, true, fmt.Errorf("collections: extract vector index state refs during compaction: %w", err)
		}
		return refs, true, nil
	}
	return nil, false, nil
}

func columnStoreCompactionAllSupersededRefs(records []columnManifestRecord, activeGeneration uint64, expectedNamespace string) ([]ColumnAssetRef, error) {
	refs := make([]ColumnAssetRef, 0, len(records))
	seen := make(map[ColumnAssetRef]struct{}, len(records))
	appendUnique := func(ref ColumnAssetRef) {
		if _, dup := seen[ref]; dup {
			return
		}
		seen[ref] = struct{}{}
		refs = append(refs, ref)
	}
	for _, record := range records {
		if vecRefs, isVec, err := columnStoreCompactionVectorRefsFromRecord(record, activeGeneration, expectedNamespace); err != nil {
			return nil, err
		} else if isVec {
			for _, ref := range vecRefs {
				appendUnique(ref)
			}
			continue
		}
		if bytes.HasPrefix(record.key, columnManifestAggregateRollupRecordPrefixBytes) {
			rollup, err := decodeColumnManifestAggregateRollupRecord(record.key, record.value)
			if err != nil {
				return nil, err
			}
			appendUnique(rollup.AssetRef)
			continue
		}
		if !bytes.HasPrefix(record.key, columnManifestPartRecordPrefixBytes) &&
			!bytes.HasPrefix(record.key, columnManifestAggregateMetadataRecordPrefixBytes) &&
			!bytes.HasPrefix(record.key, columnManifestDictionaryCodesRecordPrefixBytes) &&
			!bytes.HasPrefix(record.key, columnManifestInt64ValuesRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(record.value)
		if err != nil {
			continue
		}
		appendUnique(part.AssetRef)
	}
	return refs, nil
}

func columnStoreCompactionRefsFromManifestRecords(records []columnManifestRecord) []ColumnAssetRef {
	refs := make([]ColumnAssetRef, 0, len(records))
	for _, record := range records {
		if bytes.HasPrefix(record.key, columnManifestAggregateRollupRecordPrefixBytes) {
			rollup, err := decodeColumnManifestAggregateRollupRecord(record.key, record.value)
			if err != nil {
				continue
			}
			refs = append(refs, rollup.AssetRef)
			continue
		}
		if !bytes.HasPrefix(record.key, columnManifestPartRecordPrefixBytes) &&
			!bytes.HasPrefix(record.key, columnManifestAggregateMetadataRecordPrefixBytes) &&
			!bytes.HasPrefix(record.key, columnManifestDictionaryCodesRecordPrefixBytes) &&
			!bytes.HasPrefix(record.key, columnManifestInt64ValuesRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(record.value)
		if err != nil {
			continue
		}
		refs = append(refs, part.AssetRef)
	}
	return refs
}

func columnStoreCompactionPreparedRefs(assets []ColumnPreparedAsset) []ColumnAssetRef {
	if len(assets) == 0 {
		return nil
	}
	refs := make([]ColumnAssetRef, len(assets))
	for i, asset := range assets {
		refs[i] = asset.Ref
	}
	return refs
}

func columnStoreCompactionAggregateMetadataAssets(assets []ColumnPreparedAsset) int {
	count := 0
	for _, asset := range assets {
		if asset.Ref.Kind == ColumnAssetKindTCS1AggregateMetadata {
			count++
		}
	}
	return count
}
