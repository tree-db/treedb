package kv

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
)

func bloatedBgPlan() CompactStorageStats {
	return CompactStorageStats{
		Before: []CompactStorageUsage{{Name: "index", Bytes: 256 << 20}},
		RemainingDebt: CompactStorageDebt{
			ValueLogGCSegments: 2,
			ValueLogGCBytes:    128 << 20,
		},
	}
}

func workedBgStats() CompactStorageStats {
	return CompactStorageStats{
		Before: []CompactStorageUsage{{Name: "index", Bytes: 256 << 20}},
		After:  []CompactStorageUsage{{Name: "index", Bytes: 128 << 20}},
		ValueLogGC: backenddb.ValueLogGCStats{
			SegmentsEligible: 2,
			SegmentsDeleted:  2,
			BytesDeleted:     128 << 20,
		},
	}
}

func TestBgStorageMaintain_ProcessGateYieldsWithoutBackoffOrBlockingManual(t *testing.T) {
	db, err := Open(Options{
		Dir:                                 t.TempDir(),
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	w := &db.bgStorageMaintain
	var planCalls, compactCalls atomic.Int32
	w.stateMu.Lock()
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		planCalls.Add(1)
		return bloatedBgPlan(), nil
	}
	w.compactCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		compactCalls.Add(1)
		return workedBgStats(), nil
	}
	w.stateMu.Unlock()

	if !tryAcquireBgStorageMaintainGate() {
		t.Fatal("expected bgStorageMaintainGate initially available")
	}
	gateHeld := true
	defer func() {
		if gateHeld {
			releaseBgStorageMaintainGate()
		}
	}()

	// Automatic background ticks yield cleanly without error, planning, or backoff.
	for i := 0; i < 2; i++ {
		didWork, err := w.runOnceMode(context.Background(), db, true)
		if err != nil {
			t.Fatalf("autonomous run %d unexpected error: %v", i, err)
		}
		if didWork {
			t.Fatalf("autonomous run %d should have yielded while process gate was busy", i)
		}
	}
	if planCalls.Load() != 0 || compactCalls.Load() != 0 {
		t.Fatalf("expected 0 plan/compact calls while gate busy, got plan=%d compact=%d", planCalls.Load(), compactCalls.Load())
	}
	if got := w.gateSkips.Load(); got != 2 {
		t.Fatalf("expected gateSkips=2, got %d", got)
	}
	if got := w.noProgressStreakAtomic.Load(); got != 0 {
		t.Fatalf("expected noProgressStreak=0 on gate skip, got %d", got)
	}
	if got := w.backoffUntilUnix.Load(); got != 0 {
		t.Fatalf("expected backoffUntil=0 on gate skip, got %d", got)
	}
	if stats := db.Stats(); stats["treedb.bg_storage_compact.gate_skips_total"] != "2" {
		t.Fatalf("expected gate_skips_total=2 in Stats(), got %q", stats["treedb.bg_storage_compact.gate_skips_total"])
	}

	// Explicit/manual CompactStorage is unaffected by the background gate.
	if _, err := db.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageQuick}); err != nil {
		t.Fatalf("manual CompactStorage failed while background gate held: %v", err)
	}

	// Explicit/manual RunBackgroundStorageCompactionOnce (autonomous == false) bypasses the background gate.
	didManual, err := db.RunBackgroundStorageCompactionOnce(context.Background())
	if err != nil {
		t.Fatalf("manual RunBackgroundStorageCompactionOnce failed while gate held: %v", err)
	}
	if !didManual {
		t.Fatal("expected manual RunBackgroundStorageCompactionOnce to proceed while background gate held")
	}
	if planCalls.Load() != 1 || compactCalls.Load() != 1 {
		t.Fatalf("expected manual run to invoke plan/compact once, got plan=%d compact=%d", planCalls.Load(), compactCalls.Load())
	}

	// Releasing the gate allows the very next automatic tick to proceed immediately.
	releaseBgStorageMaintainGate()
	gateHeld = false

	didAuto, err := w.runOnceMode(context.Background(), db, true)
	if err != nil {
		t.Fatalf("autonomous run after release unexpected error: %v", err)
	}
	if !didAuto {
		t.Fatal("expected autonomous run to proceed immediately after gate release")
	}
	if planCalls.Load() != 2 || compactCalls.Load() != 2 {
		t.Fatalf("expected plan=2 compact=2 after release, got plan=%d compact=%d", planCalls.Load(), compactCalls.Load())
	}
}

func TestBgStorageMaintain_ProcessGateBoundsConcurrentWorkers(t *testing.T) {
	openDB := func() *DB {
		t.Helper()
		db, err := Open(Options{
			Dir:                                 t.TempDir(),
			BackgroundIndexVacuumInterval:       -1,
			BackgroundStorageCompactionInterval: -1,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db
	}

	db1 := openDB()
	db2 := openDB()

	entered := make(chan struct{})
	release := make(chan struct{})
	var db1Compacts, db2Compacts atomic.Int32

	db1.bgStorageMaintain.stateMu.Lock()
	db1.bgStorageMaintain.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		return bloatedBgPlan(), nil
	}
	db1.bgStorageMaintain.compactCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		db1Compacts.Add(1)
		close(entered)
		<-release
		return workedBgStats(), nil
	}
	db1.bgStorageMaintain.stateMu.Unlock()

	db2.bgStorageMaintain.stateMu.Lock()
	db2.bgStorageMaintain.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		return bloatedBgPlan(), nil
	}
	db2.bgStorageMaintain.compactCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		db2Compacts.Add(1)
		return workedBgStats(), nil
	}
	db2.bgStorageMaintain.stateMu.Unlock()

	done1 := make(chan error, 1)
	go func() {
		_, err := db1.bgStorageMaintain.runOnceMode(context.Background(), db1, true)
		done1 <- err
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("db1 did not enter compactCoreFn")
	}

	did2, err := db2.bgStorageMaintain.runOnceMode(context.Background(), db2, true)
	if err != nil {
		t.Fatalf("db2 autonomous run unexpected error: %v", err)
	}
	if did2 || db2Compacts.Load() != 0 {
		t.Fatalf("expected db2 to yield while db1 held process gate (did2=%v compacts=%d)", did2, db2Compacts.Load())
	}
	if got := db2.bgStorageMaintain.gateSkips.Load(); got != 1 {
		t.Fatalf("expected db2 gateSkips=1, got %d", got)
	}
	if got := db2.bgStorageMaintain.noProgressStreakAtomic.Load(); got != 0 {
		t.Fatalf("expected db2 noProgressStreak=0, got %d", got)
	}

	close(release)
	if err := <-done1; err != nil {
		t.Fatalf("db1 autonomous run failed: %v", err)
	}
	if db1Compacts.Load() != 1 {
		t.Fatalf("expected db1 compacts=1, got %d", db1Compacts.Load())
	}

	did2After, err := db2.bgStorageMaintain.runOnceMode(context.Background(), db2, true)
	if err != nil {
		t.Fatalf("db2 autonomous run after release failed: %v", err)
	}
	if !did2After || db2Compacts.Load() != 1 {
		t.Fatalf("expected db2 to proceed after db1 released gate (did2=%v compacts=%d)", did2After, db2Compacts.Load())
	}
}

func TestBgStorageMaintain_ProcessGatePreservesPendingKick(t *testing.T) {
	db, err := Open(Options{
		Dir:                                 t.TempDir(),
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	w := &db.bgStorageMaintain
	compacted := make(chan struct{}, 1)
	var compactCalls atomic.Int32
	w.stateMu.Lock()
	w.gateRetryInterval = 25 * time.Millisecond
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		return bloatedBgPlan(), nil
	}
	w.compactCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		compactCalls.Add(1)
		select {
		case compacted <- struct{}{}:
		default:
		}
		return workedBgStats(), nil
	}
	w.stateMu.Unlock()

	if !tryAcquireBgStorageMaintainGate() {
		t.Fatal("expected bgStorageMaintainGate initially available")
	}
	gateHeld := true
	defer func() {
		if gateHeld {
			releaseBgStorageMaintainGate()
		}
	}()

	db.KickBackgroundStorageCompaction()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if w.gateSkips.Load() >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if w.gateSkips.Load() == 0 {
		t.Fatal("expected kicked worker to yield on busy gate and record gate skip")
	}
	if compactCalls.Load() != 0 {
		t.Fatalf("expected 0 compactions while gate held, got %d", compactCalls.Load())
	}
	if w.noProgressStreakAtomic.Load() != 0 {
		t.Fatalf("expected noProgressStreak=0 while gate held, got %d", w.noProgressStreakAtomic.Load())
	}

	releaseBgStorageMaintainGate()
	gateHeld = false

	select {
	case <-compacted:
	case <-time.After(5 * time.Second):
		t.Fatal("pending kick was lost after process gate release")
	}
	if compactCalls.Load() != 1 {
		t.Fatalf("expected compactCalls=1 after retry, got %d", compactCalls.Load())
	}
}

func TestBgIndexVacuum_ProcessGateYieldsAndBypassesForce(t *testing.T) {
	db, err := Open(Options{
		Dir:                                 t.TempDir(),
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	var probeCalls, vacuumCalls atomic.Int32
	restoreProbe := setBackgroundIndexVacuumTriggerReportHookForTest(func(_ *DB, _ context.Context) (backenddb.IndexVacuumTriggerReport, error) {
		probeCalls.Add(1)
		return backenddb.IndexVacuumTriggerReport{
			CommitSeq:        1,
			UserPages:        100,
			UserSpanRatioPPM: 2_000_000,
		}, nil
	})
	defer restoreProbe()
	restoreRun := setBackgroundIndexVacuumRunHookForTest(func(_ *DB, _ context.Context) (backenddb.VacuumOnlineStats, error) {
		vacuumCalls.Add(1)
		return backenddb.VacuumOnlineStats{AttemptID: 1, WorkCompleted: true}, nil
	})
	defer restoreRun()

	if !tryAcquireBgIndexVacuumGate() {
		t.Fatal("expected bgIndexVacuumGate initially available")
	}
	gateHeld := true
	defer func() {
		if gateHeld {
			releaseBgIndexVacuumGate()
		}
	}()

	db.bgVac.runOnceContext(context.Background(), db)
	if probeCalls.Load() != 0 || vacuumCalls.Load() != 0 {
		t.Fatalf("expected 0 probe/vacuum calls while gate busy, got probe=%d vacuum=%d", probeCalls.Load(), vacuumCalls.Load())
	}
	if db.bgVac.lastProbeValid {
		t.Fatal("gate skip must not update lastProbeValid")
	}
	stats := db.bgVac.Stats()
	if stats.GateSkips != 1 {
		t.Fatalf("expected GateSkips=1, got %d", stats.GateSkips)
	}
	if stats.LastOutcome != backgroundIndexVacuumOutcomeGateSkip {
		t.Fatalf("expected LastOutcome=%q, got %q", backgroundIndexVacuumOutcomeGateSkip, stats.LastOutcome)
	}
	if dbStats := db.Stats(); dbStats["treedb.bg_vacuum.gate_skips_total"] != "1" {
		t.Fatalf("expected treedb.bg_vacuum.gate_skips_total=1, got %q", dbStats["treedb.bg_vacuum.gate_skips_total"])
	}

	// Explicit/forced run (DeferredVectorBuildMaintenance.Finalize path) bypasses the gate.
	db.bgVac.runMu.Lock()
	forceErr := db.bgVac.runOnceContextLocked(context.Background(), db, true)
	db.bgVac.runMu.Unlock()
	if forceErr != nil {
		t.Fatalf("forced run failed while gate held: %v", forceErr)
	}
	if probeCalls.Load() != 1 || vacuumCalls.Load() != 1 {
		t.Fatalf("expected forced run to bypass gate, got probe=%d vacuum=%d", probeCalls.Load(), vacuumCalls.Load())
	}

	// Releasing the gate lets the next automatic background pass proceed immediately.
	releaseBgIndexVacuumGate()
	gateHeld = false

	db.bgVac.lastProbeValid = false
	db.bgVac.runOnceContext(context.Background(), db)
	if probeCalls.Load() != 2 || vacuumCalls.Load() != 2 {
		t.Fatalf("expected automatic run to proceed after gate release, got probe=%d vacuum=%d", probeCalls.Load(), vacuumCalls.Load())
	}
}
