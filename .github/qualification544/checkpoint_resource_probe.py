"""Add correlated checkpoint and durable I/O spans in the attribution checkout."""
import re
from pathlib import Path


def edit(path, start, end, edits):
    file = Path(path)
    source = file.read_text(encoding="utf-8")
    left = source.index(start)
    right = source.index(end, left + len(start))
    section = source[left:right]
    for expected, replacement in edits:
        if section.count(expected) != 1:
            raise ValueError(f"{path}: expected one {expected!r}, found {section.count(expected)}")
        section = section.replace(expected, replacement)
    file.write_text(source[:left] + section + source[right:], encoding="utf-8")


def steps(stage, expr, result="err", trace="checkpointTiming"):
    action = expr if re.fullmatch(r"[a-z][a-zA-Z0-9.]*", expr) else f"func() error {{ return {expr} }}"
    return (
        f"if {result} := {expr if action != expr else expr + '()'}; {result} != nil",
        f'if {result} := {trace}.Step("{stage}", {action}); {result} != nil',
    )


def lock_span(stage, assignment, trace="checkpointTiming"):
    indent = assignment[:len(assignment) - len(assignment.lstrip("\t"))]
    finish = stage.lower().replace("-", "_")
    return (
        assignment,
        f'{indent}{finish} := {trace}.Span("{stage}")\n{assignment}\n{indent}{finish}()',
    )


trace_path = Path("engine/db/footprint_probe_cadence.go")
trace_source = trace_path.read_text(encoding="utf-8")
for old, new in (
    ('"sync"\n', '"sync"\n    "sync/atomic"\n'),
    ("    US int64\n", "    US int64\n    Span uint64 `json:\"Span,omitempty\"`\n"),
    ("    count int\n", "    count int\n    spanID atomic.Uint64\n"),
    ("2048)", "8192)"),
    ("        Dropped int\n", "        Dropped int\n        StartUnixUS int64\n"),
    ("    }{from, stamps}", "    }{from, t.start.UnixMicro(), stamps}"),
    (
        "    if t == nil { return }\n    t.mu.Lock()\n    t.stamps[t.count % len(t.stamps)] = qualificationMaintenanceStamp{name, end, time.Since(t.start).Microseconds()}",
        """    t.phase(name, end, 0)
}

func (t *QualificationMaintenanceTrace) Span(name string) func() {
    if t == nil {
        return func() {}
    }
    id := t.spanID.Add(1)
    t.phase(name, false, id)
    return func() { t.phase(name, true, id) }
}

func (t *QualificationMaintenanceTrace) Step(name string, run func() error) error {
    defer t.Span(name)()
    return run()
}

func (t *QualificationMaintenanceTrace) phase(name string, end bool, id uint64) {
    if t == nil { return }
    t.mu.Lock()
    t.stamps[t.count % len(t.stamps)] = qualificationMaintenanceStamp{name, end, time.Since(t.start).Microseconds(), id}""",
    ),
):
    if trace_source.count(old) != 1:
        raise ValueError(f"{trace_path}: expected one {old!r}")
    trace_source = trace_source.replace(old, new)
trace_path.write_text(trace_source, encoding="utf-8")

backend = "engine/db/db.go"
edit(
    backend,
    "func (db *DB) checkpointWithCommandWALCleanupMode(",
    "// checkpointTeardownPinned runs",
    [
        ("if db == nil {", '''checkpointTiming := db.QualificationMaintenanceTiming()
    defer checkpointTiming.Span("checkpoint-total")()
    if db == nil {'''),
        steps("checkpoint-staged-system-operations", "db.flushStagedSystemOpsDirect(true)"),
        lock_span("checkpoint-teardown-gate", "\t\tdb.teardownMu.RLock()"),
        steps("checkpoint-unlocked-barrier-drain", "drain.Drain"),
    ],
)
edit(
    backend,
    "func (db *DB) checkpointTeardownPinned(",
    "// closeCommandWALCheckpointPrefix establishes",
    [
        ("if db == nil || db.closing.Load() {", '''checkpointTiming := db.QualificationMaintenanceTiming()
    if db == nil || db.closing.Load() {'''),
        lock_span("checkpoint-quiescent-admission", "\tunlockCommandWALAdmission := db.lockCommandWALQuiescentAdmission()"),
        lock_span("checkpoint-raw-publish-gate", "\tunlockCommandWALPublish := db.lockCommandWALRawPublish()"),
        steps("checkpoint-raw-barriers", "db.runCommandWALRawPublishBarriers"),
        lock_span("checkpoint-write-gate", "\tdb.writeMu.Lock()"),
        steps("checkpoint-visible-prefix-wait", "runtime.coordinator.WaitThrough(context.Background(), visibleCommitSeq)"),
        (
            "\t\tif err := db.syncPendingLeafLogDirIfNeeded(); err != nil {\n\t\t\treturn err\n\t\t}\n\t\tunlockCommandWALPublish =",
            '\t\tif err := checkpointTiming.Step("checkpoint-leaf-dir-sync", db.syncPendingLeafLogDirIfNeeded); err != nil {\n\t\t\treturn err\n\t\t}\n\t\tunlockCommandWALPublish =',
        ),
        lock_span("checkpoint-raw-publish-reacquire", "\t\tunlockCommandWALPublish = db.lockCommandWALRawPublish()"),
        (
            "\t\trotatedCommandWAL, commandWALPrefixAdvanced, err := db.closeCommandWALCheckpointPrefixWithDurableApplied(commitlog.SealedRotationDebt{}, visibleAppliedLSN, deferCoveredRelaxedRotationSync)",
            """\t\tfinishPrefix := checkpointTiming.Span("checkpoint-wal-prefix")
        rotatedCommandWAL, commandWALPrefixAdvanced, err := db.closeCommandWALCheckpointPrefixWithDurableApplied(commitlog.SealedRotationDebt{}, visibleAppliedLSN, deferCoveredRelaxedRotationSync)
        finishPrefix()""",
        ),
        (
            "\t\t\tif err := db.cleanupCommandWALCoveredSegmentsAtCheckpointV1(maintenanceAlreadyHeld);",
            '\t\t\tif err := checkpointTiming.Step("checkpoint-covered-wal-cleanup", func() error { return db.cleanupCommandWALCoveredSegmentsAtCheckpointV1(maintenanceAlreadyHeld) });',
        ),
        (
            "\t\tif err := db.flushDeferredLeafGenerationManifest();",
            '\t\tif err := checkpointTiming.Step("checkpoint-deferred-leaf-manifest", db.flushDeferredLeafGenerationManifest);',
        ),
        (
            "\t\tdb.persistCommandWALValueLogRIDWatermarkBestEffort()",
            """\t\tfinishRID := checkpointTiming.Span("checkpoint-ordinary-rid-watermark")
        db.persistCommandWALValueLogRIDWatermarkBestEffort()
        finishRID()""",
        ),
    ],
)
edit(
    backend,
    "func (db *DB) closeCommandWALCheckpointPrefixWithMode(",
    "// Prune reclaims pages",
    [
        ("if db == nil || !db.commandWAL || db.commandJournal == nil {", """checkpointTiming := db.QualificationMaintenanceTiming()
    if db == nil || !db.commandWAL || db.commandJournal == nil {"""),
        steps("wal-prefix-dependency-sync", "db.syncCommandWALDependenciesWithRotationMode(frontier, nil, sealed, skipCoveredRotationThroughLSN >= frontier, skipCoveredRotationThroughLSN)"),
        steps("wal-prefix-active-rotate", "db.RotateCommandWALActiveSegment(!skipActiveSync)"),
        steps("wal-prefix-active-sync", "db.flushCommandWAL(true, true)"),
    ],
)
edit(
    "engine/db/command_wal_publish.go",
    "func (db *DB) refreshDurableRootSlotsForDeletedOuterLeafFiles(",
    "func validateCommandWALPublishLocked(",
    [
        ("if db == nil || db.readOnly || !db.indexOuterLeavesInValueLog {", '''checkpointTiming := db.QualificationMaintenanceTiming()
    defer checkpointTiming.Span("leaf-deleted-slot-refresh-total")()
    if db == nil || db.readOnly || !db.indexOuterLeavesInValueLog {'''),
        lock_span("leaf-slot-refresh-raw-publish-gate", "\t\tunlockCommandWALPublish = db.lockCommandWALRawPublishWithTeardown()"),
        steps("leaf-slot-refresh-visible-prefix-wait", "runtime.coordinator.WaitThrough(context.Background(), visible.CommitSeq)"),
        lock_span("leaf-slot-refresh-durable-root-gate", "\t\tdb.durablePublishMu.Lock()"),
        lock_span("leaf-slot-refresh-visible-resource-gate", "\t\t\truntime.mu.Lock()"),
        steps("leaf-slot-refresh-exact-metadata-publish", "db.publishCurrentCommandWALRootsExactTeardownPinned(appliedLSN, nil, true, owner)"),
        steps("leaf-slot-refresh-activation-wait", "runtime.coordinator.WaitThrough(context.Background(), after.CommitSeq)"),
    ],
)

for name, end in (
    ('''"checkpoint-after-leaf-generation-gc", func() error {''', '''if err := db.runCompactStorageReclamationPhase(ctx, &stats, "system-metadata-gc"'''),
    ('''fmt.Sprintf("checkpoint-after-%s", phaseName), func() error {
                if err := db.checkpoint(!lockMaintenance);'''.replace("                ", "\t\t\t\t"), "func compactStorageSettlePassAllDeferred"),
):
    edit(
        "engine/db/compact_storage.go",
        name,
        end,
        [
            ("if refreshed {", '''if refreshed {
                finishRepeatedLeafGC := QualificationMaintenanceTimingFrom(ctx).Span("leaf-slot-refresh-repeated-gc")
                defer finishRepeatedLeafGC()'''),
        ],
    )

edit(
    "engine/kv/public.go",
    "func (db *DB) checkpointCachedForPublicCommandWALContextWithOptions(",
    "\nconst (",
    [
        ("if ctx == nil {", '''checkpointTiming := db.backend.QualificationMaintenanceTiming()
    defer checkpointTiming.Span("kv-cached-checkpoint-total")()
    if ctx == nil {'''),
        (
            "\t\tif skipAutoVacuum {\n\t\t\tcheckpointErr = db.cached.CheckpointDeferringCommandWALCleanupNoAutoVacuum()",
            '''\t\tif skipAutoVacuum {
            checkpointErr = checkpointTiming.Step("kv-cache-boundary", db.cached.CheckpointDeferringCommandWALCleanupNoAutoVacuum)''',
        ),
        lock_span("kv-cache-fallback-root-refresh", "\t\trefreshErr := db.refreshPublicCommandWALCheckpointFallback()"),
        steps("kv-cache-covered-wal-cleanup", "db.backend.CleanupCommandWALCoveredSegmentsAtCheckpointWithPreScan(true, preScan)"),
    ],
)

root_file = "engine/db/root_publication_activation.go"
edit(
    root_file, "func (runtime *rootPublicationRuntimeV1) materializeSeal(", "func (runtime *rootPublicationRuntimeV1) preparedSealFor(",
    [
        ("if seal != nil && seal.primary != nil {", '''checkpointTiming := runtime.db.QualificationMaintenanceTiming()
    defer checkpointTiming.Span("seal-materialize-total")()
    if seal != nil && seal.primary != nil {'''),
        steps("seal-index-mapping-growth", "seal.idx.pager.GrowTo(generation.HighWater())"),
    ],
)
edit(
    root_file,
    "func (runtime *rootPublicationRuntimeV1) Publish(",
    '\nfunc (runtime *rootPublicationRuntimeV1) ',
    [
        ("db := runtime.db", '''db := runtime.db
    checkpointTiming := db.QualificationMaintenanceTiming()
    defer checkpointTiming.Span("seal-publish-total")()'''),
        ("durableRootStorageTransactionV1{", "durableRootStorageTransactionV1{\n\t\tqualificationTiming: checkpointTiming,"),
    ],
)

storage = "engine/db/durable_root_runtime.go"
edit(
    storage,
    "type durableRootStorageTransactionV1 struct {",
    "type stableResourceDependencySyncPhaseV1",
    [("struct {", "struct {\n\tqualificationTiming *QualificationMaintenanceTrace")],
)

def step_many(path, start, end, old_expr, label, count):
    f = Path(path)
    source = f.read_text(encoding="utf-8")
    left = source.index(start)
    right = source.index(end, left + len(start))
    section = source[left:right]
    if section.count(old_expr) != count:
        raise ValueError(f"{path}: expected {count} occurrences of {old_expr!r}")
    section = section.replace(old_expr, f'tx.qualificationTiming.Step("{label}", {old_expr[:-2]})')
    f.write_text(source[:left] + section + source[right:], encoding="utf-8")


storage_start = "func executeDurableRootStorageTransactionV1("
storage_end = "// stableResourceDependencyObservationPathsV1"
for operand, stage, count in [
    ("tx.resources.FlushThrough()", "seal-external-dependency-flush", 1),
    ("tx.syncPendingLeafLogDir()", "seal-leaf-directory-sync", 3),
    ("tx.syncIndex()", "seal-index-data-sync", 3),
    ("tx.syncMeta()", "seal-index-meta-sync", 1),
]:
    step_many(storage, storage_start, storage_end, operand, stage, count)
edit(
    storage,
    storage_start,
    storage_end,
    [
        lock_span("seal-external-dependency-sync", "\t\t\tphase, err := syncStableResourceDependenciesV1(tx.resources, tx.dir, tx.resources.SyncThrough, nil)", "tx.qualificationTiming"),
    ],
)
