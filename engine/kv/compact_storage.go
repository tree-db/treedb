package kv

import (
	"context"
	"errors"
	"time"

	"treedb.dev/engine/caching"

	treedbdb "treedb.dev/engine/db"
)

// CompactStorageMode selects how aggressively CompactStorage should reclaim
// storage. Empty/default currently maps to full storage compaction.
type CompactStorageMode = treedbdb.CompactStorageMode

const (
	CompactStorageDefault    = treedbdb.CompactStorageDefault
	CompactStorageFull       = treedbdb.CompactStorageFull
	CompactStorageQuick      = treedbdb.CompactStorageQuick
	CompactStorageExhaustive = treedbdb.CompactStorageExhaustive
)

type CompactStorageOwnerStatus = treedbdb.CompactStorageOwnerStatus

const (
	CompactStorageOwnerStatusSupportedTarget      = treedbdb.CompactStorageOwnerStatusSupportedTarget
	CompactStorageOwnerStatusLiveWriterFailClosed = treedbdb.CompactStorageOwnerStatusLiveWriterFailClosed
	CompactStorageOwnerStatusExternalUnsupported  = treedbdb.CompactStorageOwnerStatusExternalUnsupported
	CompactStorageOwnerStatusBlockingBug          = treedbdb.CompactStorageOwnerStatusBlockingBug
)

type CompactStorageLeafPageLogOwnerClass = treedbdb.CompactStorageLeafPageLogOwnerClass

const (
	CompactStorageLeafPageLogOwnerNone                     = treedbdb.CompactStorageLeafPageLogOwnerNone
	CompactStorageLeafPageLogOwnerCommandWALReplayInline   = treedbdb.CompactStorageLeafPageLogOwnerCommandWALReplayInline
	CompactStorageLeafPageLogOwnerInternalHiddenByWrapper  = treedbdb.CompactStorageLeafPageLogOwnerInternalHiddenByWrapper
	CompactStorageLeafPageLogOwnerCachedWrapper            = treedbdb.CompactStorageLeafPageLogOwnerCachedWrapper
	CompactStorageLeafPageLogOwnerStandaloneCallerExternal = treedbdb.CompactStorageLeafPageLogOwnerStandaloneCallerExternal
)

type CompactStorageLifecycleState = treedbdb.CompactStorageLifecycleState

const (
	CompactStorageLifecycleExclusiveMaintenance = treedbdb.CompactStorageLifecycleExclusiveMaintenance
	CompactStorageLifecycleQuiescedMaintenance  = treedbdb.CompactStorageLifecycleQuiescedMaintenance
	CompactStorageLifecycleActiveWriter         = treedbdb.CompactStorageLifecycleActiveWriter
)

var ErrCompactStorageLeafPageLogOwnerUnsupported = treedbdb.ErrCompactStorageLeafPageLogOwnerUnsupported

var ErrCompactStorageLeafPageLogHandoffCleanup = treedbdb.ErrCompactStorageLeafPageLogHandoffCleanup

var ErrCompactStorageAuditStale = treedbdb.ErrCompactStorageAuditStale

type CompactStorageLeafPageLogOwnerClassification = treedbdb.CompactStorageLeafPageLogOwnerClassification

type CompactStorageLeafPageLogOwnerError = treedbdb.CompactStorageLeafPageLogOwnerError

type CompactStorageLeafPageLogHandoffError = treedbdb.CompactStorageLeafPageLogHandoffError

// CompactStorageOptions controls full storage compaction across TreeDB storage
// domains. Prefer this high-level API over manually sequencing value-log
// rewrite, value-log GC, leaf-generation pack/GC, and index vacuum.
type CompactStorageOptions = treedbdb.CompactStorageOptions

// CompactStorageUsage summarizes file usage for a storage domain.
type CompactStorageUsage = treedbdb.CompactStorageUsage

// CompactStorageDebt summarizes remaining work after planning or compaction.
type CompactStorageDebt = treedbdb.CompactStorageDebt

// CompactStoragePhaseStats records one phase in a full compaction run.
type CompactStoragePhaseStats = treedbdb.CompactStoragePhaseStats

type CompactStoragePhaseStatus = treedbdb.CompactStoragePhaseStatus

// VacuumOnlineStats records the production index replacement's phase and pause
// timings when CompactStorage runs index vacuum.
type VacuumOnlineStats = treedbdb.VacuumOnlineStats

const (
	CompactStoragePhaseStatusPlanned     = treedbdb.CompactStoragePhaseStatusPlanned
	CompactStoragePhaseStatusNotRequired = treedbdb.CompactStoragePhaseStatusNotRequired
	CompactStoragePhaseStatusSucceeded   = treedbdb.CompactStoragePhaseStatusSucceeded
	CompactStoragePhaseStatusDeferred    = treedbdb.CompactStoragePhaseStatusDeferred
	CompactStoragePhaseStatusUnsupported = treedbdb.CompactStoragePhaseStatusUnsupported
	CompactStoragePhaseStatusFailed      = treedbdb.CompactStoragePhaseStatusFailed
)

// CompactStorageAuditStats records shared reachability work and reuse decisions.
type CompactStorageAuditStats = treedbdb.CompactStorageAuditStats

// CompactStorageStats is the single high-level report for TreeDB storage
// compaction and planning.
type CompactStorageStats = treedbdb.CompactStorageStats

// CompactStoragePlan reports full storage compaction debt without mutating the
// database. It is safe for read-only opens.
func (db *DB) CompactStoragePlan(ctx context.Context, opts CompactStorageOptions) (CompactStorageStats, error) {
	var out CompactStorageStats
	if err := db.ensureOpen(); err != nil {
		return out, err
	}
	if db.backend == nil {
		return out, ErrClosed
	}
	if _, err := db.applyCachedCompactStorageOptions(ctx, &opts, false); err != nil {
		return out, err
	}
	return db.backend.CompactStoragePlan(ctx, treedbdb.CompactStorageOptions(opts))
}

var errCompactStorageDeferredVectorBuildActive = errors.New("treedb: compact storage deferred while vector build active")

// CompactStorage runs the canonical full storage cleanup sequence across all
// TreeDB storage domains: value_vlog rewrite & GC, leaf_vlog active-lane
// sealing + ZSTD repack & GC (in CompactStorageFull / CompactStorageExhaustive),
// system metadata GC, index.db online vacuum, final GC settle passes, empty
// value-log file cleanup, and a final audit.
//
// Maintenance taxonomy (3 verbs):
//   - Checkpoint: durability boundary that flushes buffered memtables and
//     advances the durable root (does not repack or defragment storage).
//   - CompactStorage (Mode: CompactStorageFull): canonical full storage cleanup
//     across value_vlog, leaf_vlog (including sealing active lanes and
//     upgrading fast MinLZ/LZ4 outer leaves to ZSTD when configured), and
//     index.db. Use CompactStorageQuick for bounded/fast reclamation without
//     active-lane sealing or codec-upgrade repack.
//   - VacuumIndexOnline: low-level index.db-only B-tree defragmentation
//     (< 1ms no-op when the published index root is already clean).
func (db *DB) CompactStorage(ctx context.Context, opts CompactStorageOptions) (CompactStorageStats, error) {
	return db.compactStorage(ctx, opts, false)
}

func (db *DB) compactStorage(ctx context.Context, opts CompactStorageOptions, respectDeferredVectorBuild bool) (CompactStorageStats, error) {
	var out CompactStorageStats
	if err := db.ensureOpen(); err != nil {
		return out, err
	}
	if db.backend == nil {
		return out, ErrClosed
	}
	if db.cached != nil && db.cached.COWMode() && opts.UnsafeValueLogReclaimFencedUnreferenced {
		// The ordinary maintenance wrapper owns the COW writer fence. This
		// specialized option holds another fence across that wrapper.
		return out, caching.ErrCOWUnsupported
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	if err := lockFullScanMaintenanceContext(ctx, &db.bgVac.runMu); err != nil {
		return out, err
	}
	defer db.bgVac.runMu.Unlock()
	if db.bgVac.deferredVectorBuildClosed.Load() {
		return out, ErrClosed
	}
	if respectDeferredVectorBuild && db.bgVac.deferredVectorBuildActive(time.Now(), db) {
		return out, errCompactStorageDeferredVectorBuildActive
	}
	_, finishMaintenance, err := db.beginFullScanMaintenanceContext(ctx, "compact-storage")
	if err != nil {
		return out, err
	}
	if !respectDeferredVectorBuild {
		db.endDeferredVectorBuild()
	}
	success := false
	defer func() { finishMaintenance(success) }()

	callerExplicitFence := opts.UnsafeValueLogReclaimFencedUnreferenced
	autoFencedInUseOnly, err := db.applyCachedCompactStorageOptions(ctx, &opts, true)
	if err != nil {
		return out, err
	}
	if db.cached != nil && db.cached.COWMode() && db.cached.HotBlockCodecMinLZEnabled() &&
		(opts.Mode == CompactStorageDefault || opts.Mode == CompactStorageFull || opts.Mode == CompactStorageExhaustive) {
		rotated, _, rotErr := db.cached.SealActiveMinLZValueLogLanesIfCOWIdleContext(ctx, 1)
		if rotErr != nil {
			return out, rotErr
		}
		if rotated > 0 {
			if err := db.backend.RefreshValueLogSet(); err != nil {
				return out, err
			}
		}
	}
	finishValueLogFence := func() {}
	fenceActive := false
	defer func() {
		if fenceActive {
			finishValueLogFence()
		}
	}()
	var preReclaimedSegments int
	var preReclaimedBytes int64
	var preReclaimedPendingSegments int
	var preReclaimedPendingBytes int64
	if db.cached != nil && opts.UnsafeValueLogReclaimFencedUnreferenced {
		var err error
		// Quick and Full/Default avoid blindly rotating all 8 striped active
		// value/leaf lanes when underfilled active writers have 0% (or below-policy)
		// stale data. In Default/Full, selectively rotate only active value_vlog
		// segments that are fully dead or cross stale-evacuation thresholds; only
		// Exhaustive (or an explicit caller fence) rotates all active writers.
		if !callerExplicitFence && autoFencedInUseOnly && opts.Mode != CompactStorageExhaustive {
			if opts.Mode != CompactStorageQuick {
				staleActiveIDs, staleErr := db.backend.SelectStaleActiveValueLogIDs(ctx, treedbdb.CompactStorageOptions(opts), db.cached.ValueLogInUsePaths())
				if staleErr != nil {
					return out, staleErr
				}
				if len(staleActiveIDs) > 0 {
					reclaimStart := time.Now()
					reclaimStats, reclaimErr := db.cached.ReclaimObservedValueLogSources(ctx, staleActiveIDs)
					if reclaimErr != nil && !treedbdb.IsCompactStorageOnlyStaleRootError(reclaimErr) {
						return out, reclaimErr
					}
					if reclaimStats.SegmentsDeleted > 0 || reclaimStats.ObservedSourceSegmentsDeleted > 0 {
						preReclaimedSegments = max(reclaimStats.SegmentsDeleted, reclaimStats.ObservedSourceSegmentsDeleted)
						preReclaimedBytes = max(reclaimStats.BytesDeleted, reclaimStats.ObservedSourceBytesDeleted)
						out.Phases = append(out.Phases, treedbdb.CompactStoragePhaseStats{
							Name:          "reclaim-stale-active-value-logs",
							Status:        CompactStoragePhaseStatusSucceeded,
							WallTimeNanos: time.Since(reclaimStart).Nanoseconds(),
						})
					}
					preReclaimedPendingSegments = reclaimStats.SegmentsPending
					preReclaimedPendingBytes = reclaimStats.BytesPending
				}
			}
			finishValueLogFence, err = db.cached.BeginValueLogWriterFence(ctx)
		} else {
			finishValueLogFence, err = db.cached.BeginValueLogMaintenanceFence(ctx)
		}
		if err != nil {
			return out, err
		}
		fenceActive = true
		start := time.Now()
		pruned, err := db.cached.PruneRetainedValueLogsForMaintenanceWithProgress(ctx)
		if pruned {
			// Retained segments can leave the current set before the backend
			// compactor audits it. Report the fenced prune as compaction work.
			out.Phases = append(out.Phases, treedbdb.CompactStoragePhaseStats{
				Name:          "prune-retained-value-logs",
				Status:        CompactStoragePhaseStatusSucceeded,
				WallTimeNanos: time.Since(start).Nanoseconds(),
			})
		}
		if err != nil {
			return out, err
		}
		if err := db.backend.RefreshValueLogSet(); err != nil {
			return out, err
		}
	}
	var stats treedbdb.CompactStorageStats
	if db.cached != nil && db.cached.COWMode() {
		stats, err = db.cached.CompactStorage(ctx, treedbdb.CompactStorageOptions(opts), nil)
	} else {
		run := func() error {
			var runErr error
			stats, runErr = db.backend.CompactStorage(ctx, treedbdb.CompactStorageOptions(opts))
			return runErr
		}
		err = db.runCachedBackendMaintenance(run)
	}
	if len(out.Phases) > 0 {
		stats.Phases = append(out.Phases, stats.Phases...)
	}
	if preReclaimedSegments > 0 || preReclaimedBytes > 0 {
		stats.ValueLogGC.SegmentsDeleted += preReclaimedSegments
		stats.ValueLogGC.BytesDeleted += preReclaimedBytes
	}
	if preReclaimedPendingSegments > stats.ValueLogGC.SegmentsPending {
		stats.ValueLogGC.SegmentsPending = preReclaimedPendingSegments
	}
	if preReclaimedPendingBytes > stats.ValueLogGC.BytesPending {
		stats.ValueLogGC.BytesPending = preReclaimedPendingBytes
	}
	if err != nil {
		return CompactStorageStats(stats), err
	}
	if db.cached != nil && len(stats.SystemMetadataGC.Audit.ReclaimableTemplateIDs) > 0 && stats.SystemMetadataGC.TemplatesDeleted > 0 {
		db.cached.EvictTemplateIDs(stats.SystemMetadataGC.Audit.ReclaimableTemplateIDs)
	}
	finishValueLogFence()
	fenceActive = false
	if db.cached != nil && len(stats.ValueLogRewrite.SourceFileIDsUnreferenced) > 0 {
		reclaimStats, err := db.cached.ReclaimObservedValueLogSources(ctx, stats.ValueLogRewrite.SourceFileIDsUnreferenced)
		stats.ValueLogRewrite.SourceSegmentsReclaimed += reclaimStats.ObservedSourceSegmentsDeleted
		stats.ValueLogRewrite.SourceBytesReclaimed += reclaimStats.ObservedSourceBytesDeleted
		if err != nil {
			if treedbdb.IsCompactStorageOnlyStaleRootError(err) {
				stats.Phases = append(stats.Phases, treedbdb.CompactStoragePhaseStats{
					Name:       "reclaim-observed-value-log-sources",
					Status:     CompactStoragePhaseStatusDeferred,
					Reason:     err.Error(),
					Skipped:    true,
					SkipReason: err.Error(),
				})
			} else {
				return CompactStorageStats(stats), err
			}
		} else {
			// The cache checkpoint can release retained files before the observed
			// GC counts any deletions. Audit the result without assuming a fence
			// after the cache has reopened writes.
			opts.UnsafeValueLogReclaimFencedUnreferenced = false
			stats.ValueLogGC.SegmentsPending = max(stats.ValueLogGC.SegmentsPending, reclaimStats.SegmentsPending)
			stats.ValueLogGC.BytesPending = max(stats.ValueLogGC.BytesPending, reclaimStats.BytesPending)
			if err := db.backend.RefreshCompactStorageReport(ctx, treedbdb.CompactStorageOptions(opts), &stats); err != nil {
				return CompactStorageStats(stats), err
			}
		}
	}
	success = true
	db.bgVac.deferredVectorBuildDebt.Store(false)
	if db.cached != nil {
		db.cached.ReleaseQuiescentArenas()
	}
	return CompactStorageStats(stats), nil
}

// CompactStorageLeafPageLogOwnerClassification reports the backend leaf-log
// owner classification currently visible to CompactStorage. The lifecycle
// argument is a modeled contract category, not runtime proof of quiescence.
func (db *DB) CompactStorageLeafPageLogOwnerClassification(lifecycle CompactStorageLifecycleState) CompactStorageLeafPageLogOwnerClassification {
	if db == nil || db.backend == nil {
		return treedbdb.CompactStorageLeafPageLogOwnerClassification{}
	}
	return db.backend.CompactStorageLeafPageLogOwnerClassification(lifecycle)
}

func (db *DB) applyCachedCompactStorageOptions(ctx context.Context, opts *CompactStorageOptions, checkpoint bool) (autoFencedInUseOnly bool, err error) {
	if db == nil || db.cached == nil || opts == nil {
		return false, nil
	}
	if checkpoint {
		if err := db.checkpointContextNoAutoVacuum(ctx); err != nil {
			return false, err
		}
	}
	explicitProtectedPaths := append([]string(nil), opts.ValueLogProtectedPaths...)
	userProtectedPathsFunc := opts.ValueLogProtectedPathsFunc
	explicitProtectedRootIDs := append([]uint64(nil), opts.LeafGenerationProtectedRootIDs...)
	userProtectedRootIDsFunc := opts.LeafGenerationProtectedRootIDsFunc
	explicitProtectedSystemRootIDs := append([]uint64(nil), opts.LeafGenerationProtectedSystemRootIDs...)
	userProtectedSystemRootIDsFunc := opts.LeafGenerationProtectedSystemRootIDsFunc
	userProtectedRootIDPairFunc := opts.LeafGenerationProtectedRootIDPairFunc
	opts.ValueLogProtectedPathsFunc = func() []string {
		var out []string
		if userProtectedPathsFunc != nil {
			out = appendCompactStorageProtectedPaths(out, userProtectedPathsFunc())
		}
		out = appendCompactStorageProtectedPaths(out, db.cached.ValueLogProtectedPaths())
		return out
	}
	opts.LeafGenerationProtectedRootIDPairFunc = func() ([]uint64, []uint64) {
		var rootIDs []uint64
		var systemRootIDs []uint64
		if userProtectedRootIDPairFunc != nil {
			userRootIDs, userSystemRootIDs := userProtectedRootIDPairFunc()
			rootIDs = appendCompactStorageProtectedRootIDs(rootIDs, userRootIDs)
			systemRootIDs = appendCompactStorageProtectedRootIDs(systemRootIDs, userSystemRootIDs)
		}
		cachedRootIDs, cachedSystemRootIDs := db.cached.ProtectedLeafGenerationRootIDPair()
		rootIDs = appendCompactStorageProtectedRootIDs(rootIDs, cachedRootIDs)
		systemRootIDs = appendCompactStorageProtectedRootIDs(systemRootIDs, cachedSystemRootIDs)
		return rootIDs, systemRootIDs
	}
	opts.LeafGenerationProtectedRootIDsFunc = userProtectedRootIDsFunc
	opts.LeafGenerationProtectedSystemRootIDsFunc = userProtectedSystemRootIDsFunc
	opts.ValueLogProtectedPaths = explicitProtectedPaths
	opts.LeafGenerationProtectedRootIDs = explicitProtectedRootIDs
	opts.LeafGenerationProtectedSystemRootIDs = explicitProtectedSystemRootIDs
	userProtectedSystemMetaIDsFunc := opts.SystemMetadataProtectedIDsFunc
	opts.SystemMetadataProtectedIDsFunc = func() ([]uint64, []uint64) {
		var dictIDs, tplIDs []uint64
		if userProtectedSystemMetaIDsFunc != nil {
			uDicts, uTpls := userProtectedSystemMetaIDsFunc()
			dictIDs = appendUniqueUint64s(dictIDs, uDicts)
			tplIDs = appendUniqueUint64s(tplIDs, uTpls)
		}
		dictIDs = appendUniqueUint64s(dictIDs, db.cached.ActiveDictIDs())
		tplIDs = appendUniqueUint64s(tplIDs, db.cached.RecentTemplateIDs())
		return dictIDs, tplIDs
	}
	if opts.ReserveRIDs == nil {
		opts.ReserveRIDs = db.cached.ReserveValueLogRIDs
	}
	if !db.cached.COWMode() && len(explicitProtectedPaths) == 0 && userProtectedPathsFunc == nil {
		if checkpoint {
			opts.UnsafeValueLogReclaimFencedUnreferenced = true
		}
		// Scope audit/plan protected paths to currently in-use writer/queued
		// segments rather than historical valueLogRetain entries so
		// CompactStoragePlan accurately reports dead rotated value_vlog debt
		// that CompactStorage will reclaim under its maintenance fence, while
		// leaving UnsafeValueLogReclaimFencedUnreferenced false during
		// read-only planning.
		if opts.ValueLogFencedProtectedPathsFunc == nil {
			opts.ValueLogFencedProtectedPathsFunc = db.cached.ValueLogInUsePaths
			autoFencedInUseOnly = checkpoint
		}
	}
	return autoFencedInUseOnly, nil
}

func appendCompactStorageProtectedRootIDs(dst []uint64, src []uint64) []uint64 {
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

func mergeCompactStorageProtectedRootIDs(dst []uint64, src []uint64) []uint64 {
	out := append([]uint64(nil), dst...)
	return appendCompactStorageProtectedRootIDs(out, src)
}

func appendCompactStorageProtectedPaths(dst []string, src []string) []string {
	for _, path := range src {
		seen := false
		for _, existing := range dst {
			if existing == path {
				seen = true
				break
			}
		}
		if !seen {
			dst = append(dst, path)
		}
	}
	return dst
}
