package collections

import (
	"context"
	"fmt"
	"time"

	backenddb "treedb.dev/engine/db"
)

// VectorIndexCompactionStats reports the outcome of one online vector index
// compaction / rebuild cycle.
type VectorIndexCompactionStats struct {
	IndexName         string        `json:"index_name"`
	BaseRowsBefore    int           `json:"base_rows_before"`
	DeltaRowsMerged   int           `json:"delta_rows_merged"`
	TombstonesCleared int           `json:"tombstones_cleared"`
	BaseRowsAfter     int           `json:"base_rows_after"`
	DeltaRowsAfter    int           `json:"delta_rows_after"`
	UsedColumnGraph   bool          `json:"used_column_graph"`
	Duration          time.Duration `json:"duration"`
}

func (c *Collection) hasColumnGraphAssetSupport() bool {
	if c == nil || c.db == nil {
		return false
	}
	meta := c.meta.Load()
	if meta == nil {
		return false
	}
	layout, err := ResolveTypedStorageLayout(*meta)
	return err == nil && layout.Enabled
}

// CompactVectorIndex builds a fresh immutable column_graph + hnsw_search_pack
// generation over the current collection snapshot (when typed-column asset
// storage is enabled), carries forward any concurrent delta writes committed
// during rebuild, atomically swaps the active online snapshot, invalidates the
// prepared search cache, and clears covered delta entries and tombstones.
//
// When typed-column asset storage is not enabled on the collection (e.g.
// ordinary json, template-v1, or bson collections without physical asset
// backing), CompactVectorIndex compacts dead/superseded slots out of the
// contiguous online delta arena in-place and publishes the compacted snapshot.
func (c *Collection) CompactVectorIndex(ctx context.Context, indexName string) (VectorIndexCompactionStats, error) {
	started := time.Now()
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return VectorIndexCompactionStats{}, err
	}
	if c == nil {
		return VectorIndexCompactionStats{}, errCollectionNil
	}
	if c.db == nil {
		return VectorIndexCompactionStats{}, errCollectionDBNil
	}

	cs := c.getOnlineVectorCollectionState()
	releaseCompact, err := cs.acquireCompact(ctx)
	if err != nil {
		return VectorIndexCompactionStats{}, err
	}
	defer releaseCompact()

	return c.compactVectorIndexHoldingLock(ctx, cs, indexName, started)
}

func (c *Collection) compactVectorIndexIfAutoMaintainDue(ctx context.Context, indexName string) (bool, error) {
	rebuilt, _, err := c.compactVectorIndexIfAutoMaintainDueDetailed(ctx, indexName)
	return rebuilt, err
}

func (c *Collection) compactVectorIndexIfAutoMaintainDueDetailed(ctx context.Context, indexName string) (rebuilt bool, deferredInFlight bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, false, err
	}
	if c == nil {
		return false, false, errCollectionNil
	}
	if c.db == nil {
		return false, false, errCollectionDBNil
	}
	if _, inFlight := c.inspectOnlineVectorAutoCompactState(indexName); inFlight {
		return false, true, nil
	}
	var (
		retrigger   bool
		retriggerSt *onlineVectorIndexState
	)
	cs := c.getOnlineVectorCollectionState()
	defer func() {
		if retrigger && retriggerSt != nil {
			c.maybeTriggerAutoCompaction(cs, retriggerSt)
		}
	}()
	releaseCompact, err := cs.acquireCompact(ctx)
	if err != nil {
		return false, false, err
	}
	defer releaseCompact()

	// Recheck eligibility after acquiring compaction ownership so a concurrent
	// maybeTriggerAutoCompaction that just finished does not trigger a second
	// redundant rebuild.
	due, _, hasInFlight, err := c.vectorIndexesMeetingMaintenancePolicy(ctx)
	if err != nil {
		return false, false, err
	}
	stillDue := false
	for _, name := range due {
		if name == indexName {
			stillDue = true
			break
		}
	}
	if !stillDue {
		return false, hasInFlight, nil
	}
	// Coordinate per-index ownership with maybeTriggerAutoCompaction so online
	// writes arriving during this rebuild coalesce instead of queuing a
	// duplicate background CompactVectorIndex behind cs.compactSem.
	def, defErr := c.declaredVectorIndexDefinition(indexName)
	if defErr != nil {
		return false, false, defErr
	}
	st := cs.getOrCreate(def)
	if !st.compacting.CompareAndSwap(false, true) {
		return false, true, nil
	}
	st.pendingCompaction.Store(false)
	defer func() {
		// Release compacting BEFORE checking pendingCompaction so any
		// concurrent maybeTriggerAutoCompaction that observed compacting=true
		// and stored pendingCompaction=true is guaranteed to be seen either
		// by its own retry CAS or by our Swap(false) below (zero lost triggers).
		st.compacting.Store(false)
		if st.pendingCompaction.Swap(false) {
			st.mu.Lock()
			stillNeeds := st.shouldAutoCompactLocked()
			st.mu.Unlock()
			if stillNeeds {
				retrigger = true
				retriggerSt = st
			}
		}
	}()

	if _, err := c.compactVectorIndexHoldingLock(ctx, cs, indexName, time.Now()); err != nil {
		return false, false, err
	}
	return true, false, nil
}

func (c *Collection) compactOnlineVectorIndexIfNeeded(ctx context.Context, cs *onlineVectorCollectionState, st *onlineVectorIndexState) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c == nil {
		return errCollectionNil
	}
	if c.db == nil {
		return errCollectionDBNil
	}
	releaseCompact, err := cs.acquireCompact(ctx)
	if err != nil {
		return err
	}
	defer releaseCompact()

	st.mu.Lock()
	hydrated := st.hydrated
	needed := st.shouldAutoCompactLocked()
	st.mu.Unlock()
	if !needed {
		if hydrated {
			return nil
		}
		// Another index rebuild on the same collection invalidates all sibling
		// online states (marking hydrated=false) without rebuilding this index.
		// Check whether this index's own persisted base graph is already current
		// before skipping the queued compaction.
		snap := c.db.AcquireSnapshot()
		if snap == nil {
			return backenddb.ErrClosed
		}
		status, statusErr := c.columnGraphVectorIndexStatusAtSnapshot(st.indexName, snap)
		_ = snap.Close()
		if statusErr != nil {
			return statusErr
		}
		if status.Loaded && !status.RebuildNeeded {
			return nil
		}
	}
	_, err = c.compactVectorIndexHoldingLock(ctx, cs, st.indexName, time.Now())
	return err
}

func (c *Collection) compactVectorIndexHoldingLock(ctx context.Context, cs *onlineVectorCollectionState, indexName string, started time.Time) (VectorIndexCompactionStats, error) {

	if err := c.flushBufferedWrites(); err != nil {
		return VectorIndexCompactionStats{}, err
	}

	beforeSnap, status, err := c.onlineVectorSnapshotWithAutoCompact(indexName, false)
	if err != nil {
		return VectorIndexCompactionStats{}, err
	}
	def, defErr := c.declaredVectorIndexDefinition(indexName)
	if defErr != nil {
		return VectorIndexCompactionStats{}, defErr
	}
	stats := VectorIndexCompactionStats{
		IndexName: def.Name,
	}
	if beforeSnap != nil {
		stats.BaseRowsBefore = beforeSnap.baseRowCount
		stats.DeltaRowsMerged = beforeSnap.DeltaLiveCount()
		stats.TombstonesCleared = beforeSnap.TombstoneCount()
	} else {
		stats.BaseRowsBefore = status.Stats.Nodes
	}

	if err := ctx.Err(); err != nil {
		return VectorIndexCompactionStats{}, err
	}

	st := cs.getOrCreate(def)

	// When typed-column asset storage is enabled, rebuild the immutable
	// column_graph + hnsw_search_pack generation and reconcile the online state.
	if status.Reason != VectorIndexReasonPhysicalColumnAssetSupportMissing && c.hasColumnGraphAssetSupport() {
		if _, err := c.RebuildVectorIndex(def.Name); err != nil {
			return VectorIndexCompactionStats{}, err
		}
		_ = c.closeCollectionVectorIndexPreparedSearchCache()
		if err := ctx.Err(); err != nil {
			return VectorIndexCompactionStats{}, err
		}
		snap := c.db.AcquireSnapshot()
		if snap == nil {
			return VectorIndexCompactionStats{}, backenddb.ErrClosed
		}
		defer func() { _ = snap.Close() }()

		postStatus, statusErr := c.columnGraphVectorIndexStatusAtSnapshot(def.Name, snap)
		if statusErr != nil {
			return VectorIndexCompactionStats{}, statusErr
		}
		if isOnlineVectorFailClosedReason(postStatus.Reason) {
			return VectorIndexCompactionStats{}, fmt.Errorf("%w: column_graph %q fail-closed after compaction: state=%s reason=%s", ErrVectorIndexSearchUnavailable, def.Name, postStatus.State, postStatus.Reason)
		}
		afterSnap, err := c.rehydrateOnlineVectorIndexStateAtSnapshot(st, def, postStatus, snap)
		if err != nil {
			return VectorIndexCompactionStats{}, err
		}
		stats.BaseRowsAfter = afterSnap.baseRowCount
		stats.DeltaRowsAfter = afterSnap.DeltaLiveCount()
		stats.UsedColumnGraph = true
		stats.Duration = time.Since(started)
		return stats, nil
	}

	// Ordinary json / template-v1 / bson collection without physical column
	// asset backing: compact dead slots out of the online delta arena.
	st.mu.Lock()
	st.compactDeltaArenaLocked()
	afterSnap := st.publishLocked()
	st.mu.Unlock()

	stats.BaseRowsAfter = afterSnap.baseRowCount
	stats.DeltaRowsAfter = afterSnap.DeltaLiveCount()
	stats.UsedColumnGraph = false
	stats.Duration = time.Since(started)
	return stats, nil
}

func (c *Collection) maybeTriggerAutoCompaction(cs *onlineVectorCollectionState, st *onlineVectorIndexState) {
	if c == nil || cs == nil || st == nil {
		return
	}
	if !c.hasColumnGraphAssetSupport() {
		return
	}
	if !st.compacting.CompareAndSwap(false, true) {
		st.pendingCompaction.Store(true)
		if !st.compacting.CompareAndSwap(false, true) {
			return
		}
	}
	cs.bgMu.Lock()
	if cs.closed.Load() || (c.manager != nil && c.manager.isClosing()) || (c.db != nil && c.db.IsClosing()) {
		cs.bgMu.Unlock()
		st.pendingCompaction.Store(false)
		st.compacting.Store(false)
		return
	}
	cs.bgWG.Add(1)
	ctx := cs.bgCtx
	cs.bgMu.Unlock()

	go func() {
		defer cs.bgWG.Done()
		defer st.compacting.Store(false)
		for {
			st.pendingCompaction.Store(false)
			if cs.closed.Load() || ctx.Err() != nil {
				return
			}
			if err := c.compactOnlineVectorIndexIfNeeded(ctx, cs, st); err != nil {
				if cs.closed.Load() || ctx.Err() != nil {
					return
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(50 * time.Millisecond):
				}
				return
			}
			if !st.pendingCompaction.Load() {
				st.compacting.Store(false)
				if !st.pendingCompaction.Load() || !st.compacting.CompareAndSwap(false, true) {
					return
				}
			}
		}
	}()
}
