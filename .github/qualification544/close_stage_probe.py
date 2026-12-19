"""Add close-stage timing to the certificate binary's diagnostic checkout."""
from pathlib import Path


def within(path, start, end, inserts):
    file = Path(path)
    source = file.read_text(encoding="utf-8")
    start_at = source.index(start)
    end_at = source.index(end, start_at)
    old = source[start_at:end_at]
    new = old
    for anchor, replacement in inserts:
        if new.count(anchor) != 1:
            raise ValueError(f"{path}: expected one occurrence of {anchor!r}")
        new = new.replace(anchor, replacement)
    file.write_text(source[:start_at] + new + source[end_at:], encoding="utf-8")


def before(prefix, pairs):
    return [(anchor, f'{prefix}.QualificationCloseStage("{stage}")\n\t' + anchor) for anchor, stage in pairs]


within(
    "engine/kv/public.go",
    "func (db *DB) Close() error {",
    "func (db *DB) reportError(",
    [("\tdb.bgVac.deferredVectorBuildClosed.Store(true)", "\tqualificationBackend := db.backend\n\tdb.bgVac.deferredVectorBuildClosed.Store(true)")]
    + before(
        "qualificationBackend",
        [
            ("db.bgStorageMaintain.Stop()", "kv-bg-storage-stop"),
            ("db.bgVac.Stop()", "kv-index-vacuum-stop"),
            ("db.bgVac.runMu.Lock()", "kv-deferred-vector-stop"),
            ("var err error", "kv-close-maintenance"),
            ("db.lifecycleMu.Lock()", "kv-lifecycle-and-unhook"),
            ("// Close cached layer first", "kv-cache-close"),
            ("db.closePublicCommandWALGroupCommit()", "kv-wal-group-close"),
            ("// Always close backend", "kv-backend-close"),
            ("return errors.Join(err, db.backgroundError())", "kv-complete"),
        ],
    ),
)
within(
    "engine/db/db.go",
    "func (db *DB) closeWithCleanupOutcome()",
    "func (db *DB) closeAfterHooksOnce()",
    before("db", [("if err := db.ownedFinishGuardV6.CheckClose()", "backend-user-hooks")]),
)
within(
    "engine/db/db.go",
    "func (db *DB) closeAfterHooks()",
    "func currentGoroutineID()",
    before(
        "db",
        [
            ("// User callbacks", "backend-admitted-maintenance"),
            ("db.stopCommitCombiner()\n\t// Wait", "backend-admitted-writers"),
            ("db.teardownMu.Lock()\n\tdb.teardownMu.Unlock()", "backend-teardown-gate"),
            ("if rootRuntime = db.rootPublication;", "backend-root-drain"),
            ("// Writers and durable-root publication", "backend-wal-cleanup"),
            ("// No stable root I/O", "backend-teardown-and-manifests"),
            ("if db.valueLogRefTracker != nil", "backend-vlog-tracker"),
            ("drainDeadline := time.Now()", "backend-snapshot-drain"),
            ("if err := db.releaseDurableRootResourcesV1()", "backend-durable-resources-and-index"),
            ("db.commandWALDebt.releaseAll()", "backend-manager-close"),
            ("if commandJournalPool != nil", "backend-journal-close"),
            ("// Pending candidate handles", "backend-pins-and-lock"),
            ("return errors.Join(errs...), errors.Join(cleanupErrs...)", "backend-complete"),
        ],
    ),
)
within(
    "internal/compactioncert/scenarios.go",
    "func runKVBackendScenario(",
    "type backendBatchAdapter struct",
    [
        ("\tcloseStart := time.Now()", "\tbackend.QualificationStartCloseTrace()\n\tcloseStart := time.Now()"),
        ("\tres.CloseDurationMS = time.Since(closeStart).Milliseconds()", """\tres.CloseDurationMS = time.Since(closeStart).Milliseconds()
\ttrace := backend.QualificationFinishCloseTrace()
\tfmt.Printf("footprint close %s %d %s\\n", res.ID, res.CloseDurationMS, trace)"""),
    ],
)
Path("engine/db/footprint_probe_close.go").write_text(
    """package db

import (
    "encoding/json"
    "sync"
    "time"
)

var qualificationCloseTraces sync.Map

type qualificationCloseEvent struct {
    Stage string
    US int64
}

type qualificationCloseTrace struct {
    mu sync.Mutex
    start time.Time
    events []qualificationCloseEvent
}

func (db *DB) QualificationStartCloseTrace() {
    qualificationCloseTraces.Store(db, &qualificationCloseTrace{
        start: time.Now(),
        events: make([]qualificationCloseEvent, 0, 26),
    })
}

func (db *DB) QualificationCloseStage(stage string) {
    if db == nil { return }
    if value, ok := qualificationCloseTraces.Load(db); ok {
        trace := value.(*qualificationCloseTrace)
        trace.mu.Lock()
        trace.events = append(trace.events, qualificationCloseEvent{stage, time.Since(trace.start).Microseconds()})
        trace.mu.Unlock()
    }
}

func (db *DB) QualificationFinishCloseTrace() string {
    value, ok := qualificationCloseTraces.LoadAndDelete(db)
    if !ok { return "" }
    trace := value.(*qualificationCloseTrace)
    trace.mu.Lock()
    defer trace.mu.Unlock()
    encoded, _ := json.Marshal(trace.events)
    return string(encoded)
}
""",
    encoding="utf-8",
)
