package kv

import (
	"context"

	treedbdb "treedb.dev/engine/db"
)

// LeafGenerationMaintenanceLimits bounds explicit leaf planning, packing, and
// garbage-collection input footprints.
type LeafGenerationMaintenanceLimits = treedbdb.LeafGenerationMaintenanceLimits

// LeafGenerationGCOptions controls whole-generation leaf-log garbage
// collection.
type LeafGenerationGCOptions struct {
	MaintenanceLimits      LeafGenerationMaintenanceLimits
	DryRun                 bool
	ProtectedRootIDs       []uint64
	ProtectedSystemRootIDs []uint64
}

// LeafGenerationGCStats summarizes whole-generation leaf-log GC work.
type LeafGenerationGCStats struct {
	GenerationsTotal    int
	GenerationsWritable int
	GenerationsLive     int
	GenerationsRetiring int
	GenerationsEligible int
	GenerationsDeleted  int
	FilesDeleted        int
}

// LeafGenerationGC deletes fully unreachable, unpinned sealed leaf generations.
//
// In cached mode, this checkpoints before collecting and refreshes the cached
// root authority after backend maintenance, including a dry run.
func (db *DB) LeafGenerationGC(ctx context.Context, opts LeafGenerationGCOptions) (LeafGenerationGCStats, error) {
	return db.leafGenerationGC(ctx, opts, false)
}

func (db *DB) leafGenerationGC(ctx context.Context, opts LeafGenerationGCOptions, background bool) (LeafGenerationGCStats, error) {
	var out LeafGenerationGCStats
	if err := db.ensureOpen(); err != nil {
		return out, err
	}
	if db.backend == nil {
		return out, ErrClosed
	}
	waitCtx := context.Background()
	if background {
		waitCtx = ctx
	}
	_, finishMaintenance, err := db.beginFullScanMaintenanceContext(waitCtx, "leaf-gc")
	if err != nil {
		return out, err
	}
	success := false
	defer func() { finishMaintenance(success) }()

	if db.cached != nil {
		if background {
			// The residual sweep must not enqueue unrelated index work.
			err = db.checkpointContextNoAutoVacuum(ctx)
		} else {
			err = db.Checkpoint()
		}
		if err != nil {
			return out, err
		}
	}

	var stats treedbdb.LeafGenerationGCStats
	err = db.runCachedBackendMaintenance(func() error {
		if db.cached != nil {
			protectedRootIDs, protectedSystemRootIDs := db.cached.ProtectedLeafGenerationRootIDPair()
			opts.ProtectedRootIDs = mergeCompactStorageProtectedRootIDs(opts.ProtectedRootIDs, protectedRootIDs)
			opts.ProtectedSystemRootIDs = mergeCompactStorageProtectedRootIDs(opts.ProtectedSystemRootIDs, protectedSystemRootIDs)
		}
		var runErr error
		stats, runErr = db.backend.LeafGenerationGC(ctx, treedbdb.LeafGenerationGCOptions{
			MaintenanceLimits:      opts.MaintenanceLimits,
			DryRun:                 opts.DryRun,
			ProtectedRootIDs:       opts.ProtectedRootIDs,
			ProtectedSystemRootIDs: opts.ProtectedSystemRootIDs,
		})
		return runErr
	})
	if err != nil {
		return out, err
	}
	out.GenerationsTotal = stats.GenerationsTotal
	out.GenerationsWritable = stats.GenerationsWritable
	out.GenerationsLive = stats.GenerationsLive
	out.GenerationsRetiring = stats.GenerationsRetiring
	out.GenerationsEligible = stats.GenerationsEligible
	out.GenerationsDeleted = stats.GenerationsDeleted
	out.FilesDeleted = stats.FilesDeleted
	success = true
	return out, nil
}
