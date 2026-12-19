"""Record worker gates and compaction stage times in the diagnostic checkout."""
from pathlib import Path


def edit(path, begin, end, insertions):
    file = Path(path)
    source = file.read_text(encoding="utf-8")
    left = source.index(begin)
    right = source.index(end, left)
    part = source[left:right]
    for anchor, replacement in insertions:
        if part.count(anchor) != 1:
            raise ValueError(f"{path}: expected one occurrence of {anchor!r}")
        part = part.replace(anchor, replacement)
    file.write_text(source[:left] + part + source[right:], encoding="utf-8")


def mark(trace, *stages):
    return [
        (anchor, f'{trace}.Mark("{stage}")\n\t' + anchor)
        for anchor, stage in stages
    ]


worker = "engine/kv/bg_storage_maintain.go"
edit(
    worker,
    "func (w *bgStorageMaintainWorker) Start(",
    "func (w *bgStorageMaintainWorker) noteWriteActivity(",
    [
        (
            "_, _ = w.runOnceMode(ctx, db, true)",
            """timing := backend.QualificationMaintenanceTiming()
            timing.Mark("worker-wake")
            _, _ = w.runOnceMode(timing.Context(ctx), db, true)
            timing.Mark("worker-return")""",
        ),
    ],
)
edit(
    worker,
    "func (w *bgStorageMaintainWorker) runOnceMode(",
    "func (w *bgStorageMaintainWorker) runFallbackFullCompactionOnStalePlan(",
    [
        ("runCtx := ctx", "qualificationTiming := treedbdb.QualificationMaintenanceTimingFrom(ctx)\n\trunCtx := ctx"),
    ]
    + mark(
        "qualificationTiming",
        ("if err := w.acquireRunLock(runCtx);", "run-gate"),
        ("now := w.now()", "policy"),
        ("w.bulkIngestDeferred.Store(true)", "bulk-ingest-deferred"),
    )
    + [
        (
            "if db.bgVac.deferredVectorBuildEpoch.Load() != nil {",
            """if db.bgVac.deferredVectorBuildEpoch.Load() != nil {
                qualificationTiming.Mark("deferred-vector-gate")""",
        ),
        (
            'if !w.backoffUntil.IsZero() && now.Before(w.backoffUntil) {',
            """if !w.backoffUntil.IsZero() && now.Before(w.backoffUntil) {
                qualificationTiming.Mark("check-backoff")""",
        ),
        (
            'if cleanLatched && !leafSettleReady && !db.backend.HasDirtyStorageMaintenanceCoordinatorHooks() {',
            """if cleanLatched && !leafSettleReady && !db.backend.HasDirtyStorageMaintenanceCoordinatorHooks() {
                qualificationTiming.Mark("clean-latched")""",
        ),
        (
            "if !bypassAllowed {",
            """if !bypassAllowed {
                qualificationTiming.Mark("backlog-deferred")""",
        ),
        (
            "case bgStaleAuditFallbackFull:",
            """case bgStaleAuditFallbackFull:
                qualificationTiming.Mark("stale-plan-fallback")""",
        ),
        (
            "if assessment.band == bgStorageBandConverged && !settleOnly {",
            """if assessment.band == bgStorageBandConverged && !settleOnly {
                qualificationTiming.Mark("converged-plan")""",
        ),
        (
            "if assessment.band == bgStorageBandModerate && backlog > 0 {",
            """if assessment.band == bgStorageBandModerate && backlog > 0 {
                qualificationTiming.Mark("moderate-backlog-deferred")""",
        ),
    ]
    + mark(
        "qualificationTiming",
        ("hookCompacted, hookErr :=", "legacy-hooks"),
        ("hookPlan, hookPlanErr :=", "collection-plan"),
        ("corePlan, err = w.planCore(", "core-plan"),
        ("assessment := assessBgStorageDebt", "assess-plan"),
        ("hookDidWork, err = func()", "collection-execute"),
        ("gc, err = db.leafGenerationGC(", "leaf-settle"),
        ("coreStats, err = w.compactCore(", "core-execute"),
        ("didWork := hookDidWork || coreDidWork", "post-maintenance"),
    ),
)
edit(
    "engine/kv/compact_storage.go",
    "func (db *DB) CompactStorage(",
    "func (db *DB) CompactStorageLeafPageLogOwnerClassification(",
    [
        (
            "if err := lockFullScanMaintenanceContext(ctx, &db.bgVac.runMu);",
            "qualificationTiming := treedbdb.QualificationMaintenanceTimingFrom(ctx)\n\tif err := lockFullScanMaintenanceContext(ctx, &db.bgVac.runMu);",
        ),
    ]
    + mark(
        "qualificationTiming",
        ("if err := lockFullScanMaintenanceContext(ctx, &db.bgVac.runMu);", "full-scan-lock"),
        ("_, finishMaintenance, err :=", "full-scan-fence"),
        ("if err := db.applyCachedCompactStorageOptions", "cached-options-checkpoint"),
        ("finishValueLogFence, err = db.cached.BeginValueLogMaintenanceFence", "value-writer-fence"),
        ("pruned, err :=", "cached-value-prune"),
        ("var stats treedbdb.CompactStorageStats", "backend-compact"),
        ("reclaimStats, err :=", "cached-reclaim-observed-value-sources"),
    ),
)
edit(
    "engine/db/compact_storage.go",
    "func (db *DB) compactStorageWithOwner(",
    "func (db *DB) compactStorageIndexVacuumPlanPhase(",
    [
        (
            "opts = normalizeCompactStorageOptions(opts)",
            "qualificationTiming := QualificationMaintenanceTimingFrom(ctx)\n\topts = normalizeCompactStorageOptions(opts)",
        ),
    ]
    + mark(
        "qualificationTiming",
        ("if err := db.lockMaintenanceContext(ctx);", "backend-maintenance-lock"),
        ("if err := db.CheckStorageMaintenanceReady();", "backend-maintenance-ready"),
        ("before, err := db.compactStorageUsage()", "backend-initial-usage"),
        ("if _, err := db.reconcileLeafGenerationManifestWithDirInPlace", "backend-reconcile-leaf-manifest"),
        ("initialDebt, err := db.populateCompactStorageAudit", "backend-initial-debt-audit"),
        ("initialIndexDebt, err := db.compactStorageIndexVacuumDebt", "backend-index-debt-audit"),
        ("if err := db.prepareCompactStorageRIDAllocatorContext", "backend-rid-prepare"),
        ("compactLeafLog, leafLogHandoff, err := db.installCompactStorageLeafPageLogContext", "backend-leaf-writer-install"),
    ),
)
edit(
    "engine/db/compact_storage.go",
    "func (db *DB) runCompactStoragePhase(",
    "const defaultCompactStoragePrePackIndexVacuumMinBytes",
    [
        (
            "started := time.Now()",
            """qualificationTiming := QualificationMaintenanceTimingFrom(ctx)
            qualificationTiming.Phase(name, false)
            started := time.Now()""",
        ),
        ("err := fn()", "err := fn()\n\tqualificationTiming.Phase(name, true)"),
    ],
)
edit(
    "internal/compactioncert/scenarios.go",
    "func runCollectionsScenario(",
    "func observeAndConverge(",
    [
        (
            "mgr := collections.NewCollectionManager(backend)",
            """backend.QualificationStartMaintenanceTiming()
            defer func() {
                timing := backend.QualificationFinishMaintenanceTiming()
                fmt.Printf("footprint cadence %s %s\\n", res.ID, timing)
            }()
            mgr := collections.NewCollectionManager(backend)""",
        ),
    ],
)
Path("engine/db/footprint_probe_cadence.go").write_text(
    """package db

import (
    "context"
    "encoding/json"
    "sync"
    "time"
)

type qualificationTimingContextKey struct{}

type qualificationMaintenanceStamp struct {
    Name string
    End bool
    US int64
}

// QualificationMaintenanceTrace belongs to one diagnostic database open.
type QualificationMaintenanceTrace struct {
    mu sync.Mutex
    start time.Time
    stamps []qualificationMaintenanceStamp
    count int
}

var qualificationMaintenanceTraces sync.Map

func (db *DB) QualificationStartMaintenanceTiming() {
    qualificationMaintenanceTraces.Store(db, &QualificationMaintenanceTrace{
        start: time.Now(),
        stamps: make([]qualificationMaintenanceStamp, 2048),
    })
}

func (db *DB) QualificationMaintenanceTiming() *QualificationMaintenanceTrace {
    if db != nil {
        if trace, ok := qualificationMaintenanceTraces.Load(db); ok {
            return trace.(*QualificationMaintenanceTrace)
        }
    }
    return nil
}

func (t *QualificationMaintenanceTrace) Context(ctx context.Context) context.Context {
    if t == nil { return ctx }
    return context.WithValue(ctx, qualificationTimingContextKey{}, t)
}

func QualificationMaintenanceTimingFrom(ctx context.Context) *QualificationMaintenanceTrace {
    if ctx == nil { return nil }
    t, _ := ctx.Value(qualificationTimingContextKey{}).(*QualificationMaintenanceTrace)
    return t
}

func (t *QualificationMaintenanceTrace) Mark(name string) {
    t.Phase(name, false)
}

func (t *QualificationMaintenanceTrace) Phase(name string, end bool) {
    if t == nil { return }
    t.mu.Lock()
    t.stamps[t.count % len(t.stamps)] = qualificationMaintenanceStamp{name, end, time.Since(t.start).Microseconds()}
    t.count++
    t.mu.Unlock()
}

func (db *DB) QualificationFinishMaintenanceTiming() string {
    trace, ok := qualificationMaintenanceTraces.LoadAndDelete(db)
    if !ok { return "" }
    t := trace.(*QualificationMaintenanceTrace)
    t.mu.Lock()
    defer t.mu.Unlock()
    from := max(0, t.count - len(t.stamps))
    stamps := make([]qualificationMaintenanceStamp, 0, t.count - from)
    for i := from; i < t.count; i++ {
        stamps = append(stamps, t.stamps[i % len(t.stamps)])
    }
    result := struct {
        Dropped int
        Stamps []qualificationMaintenanceStamp
    }{from, stamps}
    encoded, _ := json.Marshal(result)
    return string(encoded)
}
""",
    encoding="utf-8",
)
