package kv

import (
	"bytes"
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/valuelog"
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

	holder := bgStorageMaintainSched.TryAcquire(maintBandBloated)
	if holder == nil {
		t.Fatal("expected bgStorageMaintainSched initially available")
	}
	gateHeld := true
	defer func() {
		if gateHeld {
			holder.Release()
		}
	}()

	// Canceled autonomous waits increment gate_skips without incrementing runs or arming backoff.
	cancelCtx, cancel := context.WithCancel(context.Background())
	waitDone := make(chan error, 1)
	go func() {
		_, runErr := w.runOnceMode(cancelCtx, db, true)
		waitDone <- runErr
	}()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && bgStorageMaintainSched.WaitingPasses() == 0 {
		time.Sleep(2 * time.Millisecond)
	}
	if w.runs.Load() != 0 {
		t.Fatalf("expected runs=0 while waiting in maintsched queue, got %d", w.runs.Load())
	}
	cancel()
	if err := <-waitDone; err == nil {
		t.Fatal("expected canceled wait error")
	}
	if planCalls.Load() != 0 || compactCalls.Load() != 0 {
		t.Fatalf("expected 0 plan/compact calls while gate busy, got plan=%d compact=%d", planCalls.Load(), compactCalls.Load())
	}
	if got := w.runs.Load(); got != 0 {
		t.Fatalf("expected runs=0 after canceled gate wait, got %d", got)
	}
	if got := w.gateSkips.Load(); got != 1 {
		t.Fatalf("expected gateSkips=1, got %d", got)
	}
	if got := w.noProgressStreakAtomic.Load(); got != 0 {
		t.Fatalf("expected noProgressStreak=0 on gate skip, got %d", got)
	}
	if got := w.backoffUntilUnix.Load(); got != 0 {
		t.Fatalf("expected backoffUntil=0 on gate skip, got %d", got)
	}
	if stats := db.Stats(); stats["treedb.bg_storage_compact.gate_skips_total"] != "1" || stats["treedb.bg_storage_compact.gate_skips"] != "1" {
		t.Fatalf("expected gate_skips=1 in Stats(), got %v", stats)
	}

	// Start another autonomous waiter and verify explicit/manual calls are NOT
	// blocked while the autonomous waiter sits queued on maintsched.
	queuedDone := make(chan bool, 1)
	go func() {
		did, _ := w.runOnceMode(context.Background(), db, true)
		queuedDone <- did
	}()
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && bgStorageMaintainSched.WaitingPasses() == 0 {
		time.Sleep(2 * time.Millisecond)
	}

	// Explicit/manual CompactStorage is unaffected by the background scheduler.
	if _, err := db.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageQuick}); err != nil {
		t.Fatalf("manual CompactStorage failed while background gate held: %v", err)
	}

	// Explicit/manual RunBackgroundStorageCompactionOnce (autonomous == false) bypasses the background scheduler.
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

	// Releasing the holder reactively admits the queued autonomous waiter with 0 polling delay.
	holder.Release()
	gateHeld = false

	select {
	case didAuto := <-queuedDone:
		if !didAuto {
			t.Fatal("expected queued autonomous run to proceed immediately on ticket grant")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("queued autonomous run did not wake after holder release")
	}
	if planCalls.Load() != 2 || compactCalls.Load() != 2 {
		t.Fatalf("expected plan=2 compact=2 after release, got plan=%d compact=%d", planCalls.Load(), compactCalls.Load())
	}
	if got := w.gateWaits.Load(); got != 1 {
		t.Fatalf("expected gateWaits=1, got %d", got)
	}
	if stats := db.Stats(); stats["treedb.bg_storage_compact.gate_waits_total"] != "1" || stats["treedb.bg_storage_compact.gate_waits"] != "1" {
		t.Fatalf("expected gate_waits=1 in Stats(), got %v", stats)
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

	done2 := make(chan bool, 1)
	go func() {
		did2, _ := db2.bgStorageMaintain.runOnceMode(context.Background(), db2, true)
		done2 <- did2
	}()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && bgStorageMaintainSched.WaitingPasses() == 0 {
		time.Sleep(2 * time.Millisecond)
	}
	if db2Compacts.Load() != 0 || db2.bgStorageMaintain.runs.Load() != 0 {
		t.Fatalf("expected db2 queued with 0 runs/compacts while db1 holds slot (runs=%d compacts=%d)", db2.bgStorageMaintain.runs.Load(), db2Compacts.Load())
	}

	close(release)
	if err := <-done1; err != nil {
		t.Fatalf("db1 autonomous run failed: %v", err)
	}
	if db1Compacts.Load() != 1 {
		t.Fatalf("expected db1 compacts=1, got %d", db1Compacts.Load())
	}

	select {
	case did2After := <-done2:
		if !did2After || db2Compacts.Load() != 1 {
			t.Fatalf("expected db2 to proceed reactively after db1 released slot (did2=%v compacts=%d)", did2After, db2Compacts.Load())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("db2 did not run after db1 released slot")
	}
	if got := db2.bgStorageMaintain.gateWaits.Load(); got != 1 {
		t.Fatalf("expected db2 gateWaits=1, got %d", got)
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

	holder := bgStorageMaintainSched.TryAcquire(maintBandBloated)
	if holder == nil {
		t.Fatal("expected bgStorageMaintainSched initially available")
	}
	gateHeld := true
	defer func() {
		if gateHeld {
			holder.Release()
		}
	}()

	db.KickBackgroundStorageCompaction()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if bgStorageMaintainSched.WaitingPasses() >= 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if bgStorageMaintainSched.WaitingPasses() == 0 {
		t.Fatal("expected kicked worker to enqueue reactively on busy maintsched")
	}
	if w.runs.Load() != 0 {
		t.Fatalf("expected 0 runs increments while queued on maintsched, got %d", w.runs.Load())
	}
	if compactCalls.Load() != 0 {
		t.Fatalf("expected 0 compactions while gate held, got %d", compactCalls.Load())
	}
	if w.noProgressStreakAtomic.Load() != 0 {
		t.Fatalf("expected noProgressStreak=0 while gate held, got %d", w.noProgressStreakAtomic.Load())
	}

	holder.Release()
	gateHeld = false

	select {
	case <-compacted:
	case <-time.After(5 * time.Second):
		t.Fatal("pending kick was lost after process gate release")
	}
	finishDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(finishDeadline) {
		if !w.inFlight.Load() && w.runs.Load() >= 1 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if compactCalls.Load() != 1 || w.runs.Load() != 1 || w.gateWaits.Load() != 1 {
		t.Fatalf("expected compactCalls=1 runs=1 gateWaits=1 after grant, got compacts=%d runs=%d waits=%d",
			compactCalls.Load(), w.runs.Load(), w.gateWaits.Load())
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

func e3OpenMultiDB(t *testing.T, count int, interval time.Duration) []*DB {
	t.Helper()
	dbs := make([]*DB, count)
	tmpVal := bytes.Repeat([]byte("e3-active-lane-"), 64) // 960 B > 128 B PointerThreshold
	for i := 0; i < count; i++ {
		dir := t.TempDir()
		opts := OptionsForEmbedded(ProfileFast, dir)
		opts.IndexOuterLeavesInValueLog = true
		opts.JournalLanes = 2
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.BackgroundIndexVacuumInterval = -1
		opts.BackgroundStorageCompactionInterval = interval
		opts.ValueLog.PointerThreshold = 128
		opts.ValueLog.ForcePointers = true
		opts.ValueLog.Compression = ValueLogCompressionOff
		opts.ValueLog.Generational.Policy = ValueLogGenerationOff

		db, err := openBackendWithCachedServices(opts)
		if err != nil {
			for j := 0; j < i; j++ {
				_ = dbs[j].Close()
			}
			t.Fatalf("Open db[%d]: %v", i, err)
		}
		if i > 0 {
			// Ensure lane 1 opens an active writer segment (value-l1-000001.log)
			// in ValueLogInUsePaths() with 0 live references, while a live
			// compacted/rewritten segment value-l1-000004.log (maxSeq=4,
			// maxSeq-seq >= 2 on non-zero lane 1) holds 1 live record (Band 0
			// converged). Unfixed CompactStoragePlan classifies the open active
			// writer value-l1-000001.log as SegmentsProtectedOther == 1.
			for sub := 0; sub < 8; sub++ {
				k := []byte{byte('e'), byte('0' + sub)}
				if err := db.Set(k, tmpVal); err != nil {
					_ = db.Close()
					for j := 0; j < i; j++ {
						_ = dbs[j].Close()
					}
					t.Fatalf("Set sub %d db[%d]: %v", sub, i, err)
				}
			}
			if err := db.Checkpoint(); err != nil {
				_ = db.Close()
				for j := 0; j < i; j++ {
					_ = dbs[j].Close()
				}
				t.Fatalf("Checkpoint set db[%d]: %v", i, err)
			}
			for sub := 0; sub < 8; sub++ {
				k := []byte{byte('e'), byte('0' + sub)}
				if err := db.Delete(k); err != nil {
					_ = db.Close()
					for j := 0; j < i; j++ {
						_ = dbs[j].Close()
					}
					t.Fatalf("Delete sub %d db[%d]: %v", sub, i, err)
				}
			}
			if err := db.Checkpoint(); err != nil {
				_ = db.Close()
				for j := 0; j < i; j++ {
					_ = dbs[j].Close()
				}
				t.Fatalf("Checkpoint del db[%d]: %v", i, err)
			}

			inUse := db.cached.ValueLogInUsePaths()
			if len(inUse) < 2 {
				_ = db.Close()
				for j := 0; j < i; j++ {
					_ = dbs[j].Close()
				}
				t.Fatalf("db[%d]: expected >=2 open ValueLogInUsePaths(), got %v", i, inUse)
			}
			fid14, err := valuelog.EncodeFileID(1, 4)
			if err != nil {
				_ = db.Close()
				for j := 0; j < i; j++ {
					_ = dbs[j].Close()
				}
				t.Fatalf("EncodeFileID(1,4): %v", err)
			}
			segPath := filepath.Join(filepath.Dir(inUse[0]), "value-l1-000004.log")
			w14, err := valuelog.NewWriter(segPath, fid14)
			if err != nil {
				_ = db.Close()
				for j := 0; j < i; j++ {
					_ = dbs[j].Close()
				}
				t.Fatalf("NewWriter(%s): %v", segPath, err)
			}
			ptr14, err := w14.Append(0, nil, 1000, tmpVal)
			if closeErr := w14.Close(); err == nil {
				err = closeErr
			}
			if err != nil {
				_ = db.Close()
				for j := 0; j < i; j++ {
					_ = dbs[j].Close()
				}
				t.Fatalf("Append/Close(%s): %v", segPath, err)
			}
			if err := db.backend.RefreshValueLogSet(); err != nil {
				_ = db.Close()
				for j := 0; j < i; j++ {
					_ = dbs[j].Close()
				}
				t.Fatalf("RefreshValueLogSet db[%d]: %v", i, err)
			}
			bLive := db.backend.NewBatch().(*backenddb.Batch)
			if err := bLive.SetPointer([]byte("live-converged"), ptr14); err != nil {
				_ = bLive.Close()
				_ = db.Close()
				for j := 0; j < i; j++ {
					_ = dbs[j].Close()
				}
				t.Fatalf("SetPointer live db[%d]: %v", i, err)
			}
			if err := bLive.Write(); err != nil {
				_ = bLive.Close()
				_ = db.Close()
				for j := 0; j < i; j++ {
					_ = dbs[j].Close()
				}
				t.Fatalf("bLive.Write db[%d]: %v", i, err)
			}
			_ = bLive.Close()
		}
		dbs[i] = db
	}
	t.Cleanup(func() {
		for _, db := range dbs {
			if db != nil {
				_ = db.Close()
			}
		}
	})
	return dbs
}

func TestBgStorageMaintain_MultiDBGateContentionZeroRetrySpinAndZeroIdleWakeups(t *testing.T) {
	const numDBs = 20
	const interval = 60 * time.Millisecond

	// Open with compaction temporarily off so hooks are installed deterministically
	// before starting all 20 workers simultaneously under DB-0's 2s pass.
	dbs := e3OpenMultiDB(t, numDBs, -1)

	planCheck, err := dbs[1].CompactStoragePlan(context.Background(), CompactStorageOptions{
		Mode:                    CompactStorageDefault,
		AllowStaleAuditSnapshot: true,
	})
	if err != nil {
		t.Fatalf("CompactStoragePlan sanity check: %v", err)
	}
	if planCheck.ValueLogGC.SegmentsProtectedOther == 0 {
		t.Fatalf("expected active writer ValueLogInUsePaths() to produce SegmentsProtectedOther > 0, got %+v", planCheck.ValueLogGC)
	}

	db0Entered := make(chan struct{})
	var db0Ran atomic.Bool
	dbs[0].bgStorageMaintain.stateMu.Lock()
	dbs[0].bgStorageMaintain.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		if !db0Ran.Load() {
			return bloatedBgPlan(), nil
		}
		return CompactStorageStats{}, nil
	}
	dbs[0].bgStorageMaintain.compactCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		db0Ran.Store(true)
		close(db0Entered)
		time.Sleep(2 * time.Second)
		return workedBgStats(), nil
	}
	dbs[0].bgStorageMaintain.stateMu.Unlock()

	planCalls := make([]atomic.Uint64, numDBs)
	for i := 1; i < numDBs; i++ {
		idx := i
		d := dbs[i]
		d.bgStorageMaintain.stateMu.Lock()
		d.bgStorageMaintain.planCoreFn = func(ctx context.Context, target *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
			planCalls[idx].Add(1)
			return target.CompactStoragePlan(ctx, opts)
		}
		d.bgStorageMaintain.stateMu.Unlock()
	}

	// Start DB-0 first and kick it immediately so it holds the 2s maintenance slot.
	dbs[0].bgStorageMaintain.Start(dbs[0], interval)
	dbs[0].KickBackgroundStorageCompaction()
	select {
	case <-db0Entered:
	case <-time.After(5 * time.Second):
		t.Fatal("DB-0 did not enter 2s maintenance pass")
	}

	// Start DB-1..19 while DB-0 holds the 2s maintenance slot.
	for i := 1; i < numDBs; i++ {
		dbs[i].bgStorageMaintain.Start(dbs[i], interval)
	}

	// Wait for DB-0..19 to finish their initial audit, latch clean, and park their
	// 0-Hz idle timers (so runOnceMode has completed runs.Add(1) before assertions).
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		allLatched := true
		for i := 0; i < numDBs; i++ {
			w := &dbs[i].bgStorageMaintain
			w.stateMu.Lock()
			latched := w.hasCleanLatch && w.timerParked
			w.stateMu.Unlock()
			if !latched {
				allLatched = false
				break
			}
		}
		if allLatched {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	for i := 1; i < numDBs; i++ {
		w := &dbs[i].bgStorageMaintain
		w.stateMu.Lock()
		latched := w.hasCleanLatch
		w.stateMu.Unlock()
		runs := w.runs.Load()
		plans := planCalls[i].Load()
		if !latched {
			t.Fatalf("db[%d]: expected hasCleanLatch=true despite active ValueLogInUsePaths(), got false (runs=%d plans=%d)", i, runs, plans)
		}
		// Zero retry-spin runs while waiting behind DB-0's 2s pass: each converged
		// DB executes at most 1 initial audit pass before latching clean.
		if runs != 1 || plans != 1 {
			t.Fatalf("db[%d]: expected 0 retry-spin runs (runs=1 plans=1), got runs=%d plans=%d", i, runs, plans)
		}
	}

	// Across 6 subsequent idle intervals (360ms), clean-latched DBs must stay
	// parked at 0 Hz with 0 wakeups (runs increments) and 0 planCore calls.
	time.Sleep(6 * interval)
	for i := 1; i < numDBs; i++ {
		runs := dbs[i].bgStorageMaintain.runs.Load()
		plans := planCalls[i].Load()
		if runs != 1 || plans != 1 {
			t.Fatalf("db[%d]: expected 0 idle wakeups/planCore calls while clean-latched, got runs=%d plans=%d", i, runs, plans)
		}
	}

	// Landing a write on db[1] must break its 0-Hz clean latch, wake its worker
	// for one audit after interval, and leave db[2..19] parked at 0 Hz.
	if err := dbs[1].Set([]byte("k-wake"), bytes.Repeat([]byte("w"), 512)); err != nil {
		t.Fatalf("Set k-wake: %v", err)
	}
	if err := dbs[1].Checkpoint(); err != nil {
		t.Fatalf("Checkpoint k-wake: %v", err)
	}
	reLatched := false
	wakeDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(wakeDeadline) {
		if planCalls[1].Load() >= 2 {
			w1 := &dbs[1].bgStorageMaintain
			w1.stateMu.Lock()
			// Wait for timerParked as well as hasCleanLatch so runOnceMode has
			// finished incrementing w1.runs and parked the 0-Hz idle timer before
			// snapshotting runsAfterWake for the post-relatch idle window.
			reLatched = w1.hasCleanLatch && w1.timerParked
			w1.stateMu.Unlock()
			if reLatched {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !reLatched {
		t.Fatalf("db[1]: did not re-latch clean after wake write (runs=%d plans=%d)",
			dbs[1].bgStorageMaintain.runs.Load(), planCalls[1].Load())
	}
	runsAfterWake := dbs[1].bgStorageMaintain.runs.Load()
	plansAfterWake := planCalls[1].Load()
	// Set() clears the 0-Hz latch before Checkpoint() finishes flushing; under
	// slower disk I/O (e.g. macOS APFS F_FULLFSYNC), multiple 60ms ticks can
	// overlap Checkpoint (deferring on queue backlog or running a pre-Checkpoint
	// audit followed by the post-Checkpoint audit). Assert that db[1] did wake
	// and run a post-write audit, re-latched clean with its 0-Hz timer parked,
	// and stays completely flat across a 6*interval post-relatch idle window.
	if plansAfterWake < 2 || runsAfterWake < plansAfterWake {
		t.Fatalf("db[1]: expected write to wake 0-Hz worker for audit and re-latch (plans>=2, runs>=plans), got runs=%d plans=%d",
			runsAfterWake, plansAfterWake)
	}
	time.Sleep(6 * interval)
	if dbs[1].bgStorageMaintain.runs.Load() != runsAfterWake || planCalls[1].Load() != plansAfterWake {
		t.Fatalf("db[1]: expected 0 idle wakeups after re-latching clean (runs=%d plans=%d), got runs=%d plans=%d",
			runsAfterWake, plansAfterWake, dbs[1].bgStorageMaintain.runs.Load(), planCalls[1].Load())
	}
	for i := 2; i < numDBs; i++ {
		if dbs[i].bgStorageMaintain.runs.Load() != 1 || planCalls[i].Load() != 1 {
			t.Fatalf("db[%d]: expected untouched peers to remain at 0 wakeups (runs=1 plans=1), got runs=%d plans=%d",
				i, dbs[i].bgStorageMaintain.runs.Load(), planCalls[i].Load())
		}
	}
}
