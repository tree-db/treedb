package kv

import (
	"context"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
)

func TestBackgroundIndexVacuumPriorityDebtPending(t *testing.T) {
	w := &bgIndexVacuumWorker{freelistReclaimablePages: 64}
	w.enabled.Store(true)
	db := &DB{}

	snap := backenddb.IndexVacuumFreelistDebtSnapshot{
		FreelistReclaimableValid: true,
		FreelistReclaimable:      128,
		FreelistReclaimablePPM:   499_999,
	}
	restore := setBackgroundIndexVacuumFreelistDebtSnapshotHookForTest(func(*DB) (backenddb.IndexVacuumFreelistDebtSnapshot, bool) {
		return snap, true
	})
	defer restore()

	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false below 500_000 PPM")
	}

	snap.FreelistReclaimablePPM = 500_000
	if !w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=true at 500_000 PPM with >=64 reclaimable pages")
	}

	// Bulk ingest suppresses background vacuum, so it must not reserve priority.
	backend, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer func() { _ = backend.Close() }()
	db.backend = backend
	endBulk := backend.BeginBulkIngest()
	if w.priorityDebtPending(db) {
		endBulk()
		t.Fatal("expected priorityDebtPending=false during active bulk ingest")
	}
	endBulk()
	if !w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=true after bulk ingest ends")
	}

	// Configured ratio threshold above 500_000 PPM must govern the priority cutoff.
	w.freelistReclaimableRatioPPM = 750_000
	snap.FreelistReclaimablePPM = 600_000
	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false below configured 750_000 PPM threshold")
	}
	snap.FreelistReclaimablePPM = 750_000
	if !w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=true at configured 750_000 PPM threshold")
	}
	w.freelistReclaimableRatioPPM = 0

	snap.FreelistReclaimable = 63
	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false below reclaimable page threshold")
	}
	snap.FreelistReclaimable = 128

	// Repeated retryable vacuum failures bound priority deferral so leaf
	// packing cannot starve behind non-progressing vacuum retries.
	for i := uint32(1); i < backgroundIndexVacuumMaxPriorityRetries; i++ {
		w.recordVacuumError(backenddb.ErrVacuumConcurrentMutation)
		if !w.priorityDebtPending(db) {
			t.Fatalf("expected priorityDebtPending=true after %d retryable failure(s)", i)
		}
	}
	w.recordVacuumError(backenddb.ErrVacuumConcurrentMutation)
	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false after reaching max consecutive retryable failures")
	}
	w.consecutiveRetryFailures.Store(0)

	// A caller-canceled vacuum leaves retryProbe set so an unchanged periodic
	// pass re-probes with the worker's live context instead of stalling.
	w.retryProbe = false
	w.recordVacuumError(context.Canceled)
	if !w.retryProbe {
		t.Fatal("expected retryProbe=true after canceled vacuum pass")
	}
	w.retryProbe = false

	// Unresolved permanent failure must stay suppressed even if lastOutcome
	// later becomes "unchanged".
	w.permanentFailureActive.Store(true)
	w.lastOutcome.Store(backgroundIndexVacuumOutcomeUnchanged)
	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false while permanentFailureActive=true even when lastOutcome=unchanged")
	}
	w.permanentFailureActive.Store(false)

	w.unsupported.Store(true)
	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false when unsupported=true")
	}
	w.unsupported.Store(false)

	w.enabled.Store(false)
	if w.priorityDebtPending(db) {
		t.Fatal("expected priorityDebtPending=false when background vacuum is disabled")
	}
}

func TestBgIndexVacuum_HighDebtBypassesForegroundSkipAndPrioritizesGate(t *testing.T) {
	highBackend, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open high backend: %v", err)
	}
	defer func() { _ = highBackend.Close() }()
	lowBackend, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open low backend: %v", err)
	}
	defer func() { _ = lowBackend.Close() }()

	highDB := &DB{backend: highBackend}
	lowDB := &DB{backend: lowBackend}
	highW := &bgIndexVacuumWorker{
		freelistReclaimablePages:    64,
		freelistReclaimableRatioPPM: 250_000,
		maxBacklogSkips:             3,
	}
	highW.enabled.Store(true)
	defer clearBgIndexVacuumHighDebtReservation(highW)
	lowW := &bgIndexVacuumWorker{
		freelistReclaimablePages:    64,
		freelistReclaimableRatioPPM: 250_000,
		maxBacklogSkips:             3,
	}
	lowW.enabled.Store(true)

	restoreQuiet := setBackgroundIndexVacuumForegroundWriteQuietHookForTest(func(db *DB) bool { return db != highDB })
	defer restoreQuiet()
	restoreSnap := setBackgroundIndexVacuumFreelistDebtSnapshotHookForTest(func(db *DB) (backenddb.IndexVacuumFreelistDebtSnapshot, bool) {
		if db == highDB {
			return backenddb.IndexVacuumFreelistDebtSnapshot{
				TotalPages:               32768,
				FreelistReclaimable:      16384, // 64 MiB
				FreelistReclaimablePPM:   500_000,
				FreelistReclaimableValid: true,
			}, true
		}
		return backenddb.IndexVacuumFreelistDebtSnapshot{
			TotalPages:               1024,
			FreelistReclaimable:      128,
			FreelistReclaimablePPM:   125_000,
			FreelistReclaimableValid: true,
		}, true
	})
	defer restoreSnap()

	var highProbes, lowProbes, highVacuums int
	restoreProbe := setBackgroundIndexVacuumTriggerReportHookForTest(func(db *DB, _ context.Context) (backenddb.IndexVacuumTriggerReport, error) {
		if db == highDB {
			highProbes++
			return backenddb.IndexVacuumTriggerReport{
				CommitSeq:                   1,
				FreelistReclaimablePages:    16384,
				FreelistReclaimableRatioPPM: 500_000,
				FreelistReclaimableValid:    true,
			}, nil
		}
		lowProbes++
		return backenddb.IndexVacuumTriggerReport{CommitSeq: 1}, nil
	})
	defer restoreProbe()
	restoreRun := setBackgroundIndexVacuumRunHookForTest(func(db *DB, _ context.Context) (backenddb.VacuumOnlineStats, error) {
		if db == highDB {
			highVacuums++
		}
		return backenddb.VacuumOnlineStats{AttemptID: 1, WorkCompleted: true}, nil
	})
	defer restoreRun()

	// 1. High-debt DB must bypass foreground-quiet skip immediately on first attempt.
	highW.runOnceContext(context.Background(), highDB)
	if highProbes != 1 || highVacuums != 1 {
		t.Fatalf("expected high-debt DB to bypass foreground-quiet skip on attempt 1, got probes=%d vacuums=%d outcome=%s",
			highProbes, highVacuums, highW.lastOutcome.Load())
	}

	// 2. While gate is busy, high-debt DB records priority so a low-debt DB yields on release.
	if !tryAcquireBgIndexVacuumGate() {
		t.Fatal("expected gate available")
	}
	highW.lastProbeValid = false
	highW.runOnceContext(context.Background(), highDB)
	if got := highW.lastOutcome.Load(); got != backgroundIndexVacuumOutcomeGateSkip {
		releaseBgIndexVacuumGate()
		t.Fatalf("expected high-debt outcome=%q while gate busy, got %q", backgroundIndexVacuumOutcomeGateSkip, got)
	}
	releaseBgIndexVacuumGate()

	lowW.runOnceContext(context.Background(), lowDB)
	if lowProbes != 0 || lowW.lastOutcome.Load() != backgroundIndexVacuumOutcomeGateSkip {
		t.Fatalf("expected low-debt DB to yield gate to waiting high-debt DB, got lowProbes=%d outcome=%s",
			lowProbes, lowW.lastOutcome.Load())
	}

	highW.runOnceContext(context.Background(), highDB)
	if highProbes != 2 || highVacuums != 2 {
		t.Fatalf("expected high-debt DB to claim prioritized gate, got probes=%d vacuums=%d outcome=%s",
			highProbes, highVacuums, highW.lastOutcome.Load())
	}

	// 3. >=64 MiB free but below freelistReclaimableRatioThreshold() must NOT be
	// treated as high-debt (no foreground bypass and no gate reservation).
	belowRatioSnap := backenddb.IndexVacuumFreelistDebtSnapshot{
		TotalPages:               100_000,
		FreelistReclaimable:      16384,   // 64 MiB
		FreelistReclaimablePPM:   163_840, // < 250_000 threshold
		FreelistReclaimableValid: true,
	}
	if highW.highFreelistDebtFromSnapshot(belowRatioSnap, true) {
		t.Fatal("expected highFreelistDebtFromSnapshot=false when ratio PPM is below threshold")
	}

	// 4. Early skip exits must clear any stale reservation held by the worker.
	bgIndexVacuumHighDebtMu.Lock()
	bgIndexVacuumHighDebtOwner = highW
	bgIndexVacuumHighDebtUntil = time.Now().Add(time.Minute).UnixNano()
	bgIndexVacuumHighDebtMu.Unlock()
	highW.unsupported.Store(true)
	highW.runOnceContext(context.Background(), highDB)
	highW.unsupported.Store(false)
	bgIndexVacuumHighDebtMu.Lock()
	ownerAfterSkip := bgIndexVacuumHighDebtOwner
	bgIndexVacuumHighDebtMu.Unlock()
	if ownerAfterSkip == highW {
		t.Fatal("expected early skip exit to clear high-debt reservation")
	}
}
