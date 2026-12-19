"""Add cache Close and final checkpoint phases after close_stage_probe.py."""
from pathlib import Path


def within(path, start, end, receiver, phases):
    file = Path(path)
    source = file.read_text(encoding="utf-8")
    start_at = source.index(start)
    end_at = source.index(end, start_at + len(start))
    old = source[start_at:end_at]
    new = old
    for stage, anchor in phases:
        anchor = '\n' + anchor
        if new.count(anchor) != 1:
            raise ValueError(f"{path}: expected one occurrence of {anchor!r}")
        line = anchor[1:]
        indent = line[:len(line) - len(line.lstrip("\t"))]
        new = new.replace(anchor, f'\n{indent}{receiver}("{stage}"){anchor}', 1)
    file.write_text(source[:start_at] + new + source[end_at:], encoding="utf-8")


within(
    "engine/kv/public.go",
    "func (db *DB) Close() error {",
    "func (db *DB) reportError(",
    "qualificationBackend.QualificationCloseStage",
    [
        ("kv-cache-final-cmdwal-checkpoint", "\t\t\tif e := db.checkpointCachedForPublicCommandWAL();"),
        ("kv-cache-teardown", "\t\terr = errors.Join(err, db.cached.Close())"),
    ],
)

within(
    "engine/kv/public.go",
    "func (db *DB) checkpointCachedForPublicCommandWALContextWithOptions(",
    "\nconst (",
    "db.backend.QualificationCloseStage",
    [
        ("kv-final-checkpoint-begin", "\tif db.commandWALCached && db.backend != nil {"),
        ("kv-final-checkpoint-wal-prescan", "\t\tpreScan := db.backend.StartCommandWALClosedSegmentPreScan()"),
        ("kv-final-checkpoint-wal-fallback", "\t\trefreshErr := db.refreshPublicCommandWALCheckpointFallback()"),
        ("kv-final-checkpoint-wal-cleanup", "\t\tif err := db.backend.CleanupCommandWALCoveredSegmentsAtCheckpointWithPreScan"),
        ("kv-final-checkpoint-post-cleanup", "\tdb.clearPublishedPublicCommandWALPending()"),
    ],
)

cache_db = "engine/caching/db.go"
cache_probe = "db.qualificationCloseStage"

within(
    cache_db,
    "func (db *DB) checkpointContextWithOptions(",
    "func (db *DB) cleanupCommandWALCheckpointTimed(",
    cache_probe,
    [
        ("cache-checkpoint-enter", "\tif db.closing.Load() {"),
        ("cache-checkpoint-wal-prewarm", "\tif !db.checkpointing.Load() && db.externalCommandWAL"),
        ("cache-checkpoint-flush-gate", "\tbarrierWaitStart := time.Now()"),
        ("cache-checkpoint-owner", "\tdefer unlockFlushMu()"),
        ("cache-checkpoint-write-gate", "\tif err := lockCheckpointWriteMutexContext"),
        ("cache-checkpoint-cutover", "\tcutoverStart := time.Now()"),
        ("cache-checkpoint-empty-backend-boundary", "\t\tbackendBoundaryStart := time.Now()\n\t\terr := db.backendCheckpointBoundary(automatic)"),
        ("cache-checkpoint-clean-wal-publish", "\t\t\tif publishHook := db.loadCommandWALCheckpointPublishHook();"),
        ("cache-checkpoint-clean-backend-boundary", "\t\t\t\tbackendBoundaryStart := time.Now()"),
        ("cache-checkpoint-wal-rotate", "\twalRotateStart := time.Now()"),
        ("cache-checkpoint-vlog-flush", "\tvalueLogFlushStart := time.Now()"),
        ("cache-checkpoint-wal-piggyback", "\tif publishHook := db.loadCommandWALCheckpointPublishHook(); publishHook != nil &&"),
        ("cache-checkpoint-memtable-drain", "\tleafLogAppendWaitBefore := db.flushApplyLeafLogAppendWaitNs.Load()"),
        ("cache-checkpoint-segment-list-and-publish", "\tcommandWALPublishCovered :="),
        ("cache-checkpoint-data-boundary", "\tcommitErr := db.backendCheckpointBoundary(automatic)"),
        ("cache-checkpoint-wal-cleanup", "\twalCleanupStart := time.Now()"),
        ("cache-checkpoint-post-maintenance", "\tpostMaintenanceStart := time.Now()"),
        ("cache-checkpoint-watermark", "\tdb.persistValueLogRIDWatermark()"),
    ],
)

within(
    cache_db,
    "func (db *DB) Close() error {",
    "func (db *DB) enterUpdateMode(",
    cache_probe,
    [
        ("cache-close-guard", "\tif err := db.ownedCloseGuard.CheckClose();"),
        ("cache-close-hooks", "\tvar errs []error"),
        ("cache-close-disarm", "\thadMemtables := false"),
        ("cache-close-ingress-stop", "\tdb.stopDomainIngressWorkers()"),
        ("cache-close-early-prune-drain", "\tdb.waitForRetainedValueLogPrune()\n\n\t// Lock order"),
        ("cache-close-flush-gate", "\tdb.flushMu.Lock()\n\tdb.writeMu.Lock()"),
        ("cache-close-write-gate", "\tdb.writeMu.Lock()\n\twriteMuHeld"),
        ("cache-close-cow-frontier", "\t\tdb.cowCloseReadBarrier.Store(true)"),
        ("cache-close-memtable-rotate", "\tdb.mu.Lock()\n\tif db.cow == nil"),
        ("cache-close-memtable-flush", "\t\tdb.flushAllLocked(true, nil)"),
        ("cache-close-lane-stop", "\tclose(db.closeCh)"),
        ("cache-close-workers", "\tdb.wg.Wait()"),
        ("cache-close-arenas", "\tif release := db.releasePoolPressureSampler;"),
        ("cache-close-dict-apply", "\tdb.valueLogDictApplyMu.Lock()"),
        ("cache-close-late-prune-drain", "\tdb.waitForRetainedValueLogPrune()\n\tdb.valueLogDictTrainerMu.Lock()"),
        ("cache-close-trainers", "\tdb.valueLogDictTrainerMu.Lock()"),
        ("cache-close-template-and-indexer", "\tif db.valueLogTemplateEngine != nil {"),
        ("cache-close-reader", "\tdb.valueLogReaderMu.Lock()"),
        ("cache-close-writers", "\tvar walBytes int64"),
        ("cache-close-aux-value-writers", "\t\tif err := db.closeLeafValueLogLane(l); err != nil {\n\t\t\terrs = append(errs, err)\n\t\t}\n\t}\n\tif db.indexOuterLeavesInValueLog"),
        ("cache-close-leaf-writers", "\tif db.indexOuterLeavesInValueLog {"),
        ("cache-close-wal-sync", "\tif walBytes > 0 && !hadMemtables {"),
        ("cache-close-wal-delete", "\tseen := make(map[string]struct{}, len(walPaths))"),
        ("cache-close-watermark-prune-drain", "\tdb.waitForRetainedValueLogPrune()\n\tif len(errs) == 0"),
        ("cache-close-save-watermark", "\t\tdb.saveRIDWatermark(writerTokens)"),
        ("cache-close-journal-owner", "\tif db.journalOwner != nil {"),
        ("cache-close-final-prune-drain", "\tdb.waitForRetainedValueLogPrune()\n\tif err := db.backend.Close()"),
        ("cache-close-backend", "\tif err := db.backend.Close();"),
        ("cache-close-dict-store", "\tif db.dictStore != nil {"),
        ("cache-close-deferred-cleanup", "\treturn errors.Join(errs...)"),
    ],
)

Path("engine/caching/footprint_probe_close.go").write_text(
    """package caching

func (db *DB) qualificationCloseStage(stage string) {
    if backend, ok := db.backend.(interface{ QualificationCloseStage(string) }); ok {
        backend.QualificationCloseStage(stage)
    }
}
""",
    encoding="utf-8",
)
