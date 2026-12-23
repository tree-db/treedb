package caching

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/valuelog"
)

func TestVlogGenerationRewriteDeadline_BackoffDurationAndSegmentCap(t *testing.T) {
	cases := []struct {
		streak uint64
		want   time.Duration
	}{
		{0, 30 * time.Second},
		{1, 30 * time.Second},
		{2, 60 * time.Second},
		{3, 2 * time.Minute},
		{4, 4 * time.Minute},
		{5, 5 * time.Minute},
		{10, 5 * time.Minute},
	}
	for _, tc := range cases {
		if got := vlogGenerationRewriteDeadlineBackoffDuration(tc.streak); got != tc.want {
			t.Fatalf("streak=%d backoff=%s want=%s", tc.streak, got, tc.want)
		}
	}

	db := &DB{}
	if got := db.applyVlogGenerationRewriteDeadlineSegmentCap(8); got != 8 {
		t.Fatalf("streak=0 cap=%d want=8", got)
	}
	db.vlogGenerationRewriteDeadlineStreak.Store(1)
	if got := db.applyVlogGenerationRewriteDeadlineSegmentCap(8); got != 4 {
		t.Fatalf("streak=1 cap=%d want=4", got)
	}
	db.vlogGenerationRewriteDeadlineStreak.Store(2)
	if got := db.applyVlogGenerationRewriteDeadlineSegmentCap(8); got != 2 {
		t.Fatalf("streak=2 cap=%d want=2", got)
	}
	db.vlogGenerationRewriteDeadlineStreak.Store(3)
	if got := db.applyVlogGenerationRewriteDeadlineSegmentCap(8); got != 1 {
		t.Fatalf("streak=3 cap=%d want=1", got)
	}
	db.vlogGenerationRewriteDeadlineStreak.Store(9)
	if got := db.applyVlogGenerationRewriteDeadlineSegmentCap(8); got != 1 {
		t.Fatalf("streak=9 cap=%d want=1", got)
	}

	// Verify budget-disabled RunWithHint also honors the deadline segment cap.
	db.vlogGenerationRewriteDeadlineStreak.Store(1)
	opts := vlogGenerationMaintenanceOptions{rewriteDebtDrain: true, skipCheckpoint: true}
	dec := db.vlogGenerationRewriteSegmentCapForRunWithHint(8, 0, 0, false, opts)
	if dec.maxSegments != 4 {
		t.Fatalf("RunWithHint budget-disabled streak=1 maxSegments=%d want=4", dec.maxSegments)
	}

	db.resetVlogGenerationRewriteDeadlineBackoff()
	if db.vlogGenerationRewriteDeadlineStreak.Load() != 0 {
		t.Fatalf("expected streak reset to 0")
	}
	if db.vlogGenerationRewriteDeadlineBackoffUntilNS.Load() != 0 {
		t.Fatalf("expected backoffUntil reset to 0")
	}
	if db.vlogGenerationRewriteDeadlineBackoffActive(time.Now()) {
		t.Fatal("expected deadline backoff inactive after reset")
	}
}

func TestVlogGenerationRewriteDeadline_SkipsImmediateRetryAndResetsOnSuccess(t *testing.T) {
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	recorder := &rewriteBudgetRecordingBackend{
		DB: backend,
		planResponse: backenddb.ValueLogRewritePlan{
			SourceFileIDs:     []uint32{11, 12, 13, 14},
			SelectedBytesLive: 256,
		},
		rewriteErr: context.DeadlineExceeded,
	}

	db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)

	// First attempt hits context.DeadlineExceeded.
	db.maybeRunVlogGenerationMaintenance(false)

	_, callsAfterFirst := recorder.recordedRewrite()
	if callsAfterFirst != 1 {
		t.Fatalf("rewrite calls after first deadline=%d want=1", callsAfterFirst)
	}
	if got := db.vlogGenerationRewriteDeadlineRuns.Load(); got != 1 {
		t.Fatalf("deadline_runs=%d want=1", got)
	}
	if got := db.vlogGenerationRewriteDeadlineStreak.Load(); got != 1 {
		t.Fatalf("deadline_streak=%d want=1", got)
	}
	if !db.vlogGenerationRewriteDeadlineBackoffActive(time.Now()) {
		t.Fatal("expected deadline backoff active immediately after DeadlineExceeded")
	}
	if db.vlogGenerationRewriteQueuePending.Load() {
		t.Fatal("expected DeadlineExceeded not to immediately re-queue rewrite queue worker")
	}

	stats := db.Stats()
	if got := stats["treedb.cache.vlog_generation.rewrite.deadline_streak"]; got != "1" {
		t.Fatalf("stat deadline_streak=%q want=1", got)
	}
	if got := stats["treedb.cache.vlog_generation.rewrite.deadline_backoff_until_unix_nano"]; got == "0" {
		t.Fatalf("stat deadline_backoff_until_unix_nano=%q want non-zero", got)
	}

	// Isolate deadline backoff from min-interval throttling.
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	db.vlogGenerationLastRewritePlanUnixNano.Store(0)
	_, planBefore := recorder.recordedPlan()

	// Immediate periodic, queue-source, and bypassQuiet retries must all be suppressed.
	db.maybeRunVlogGenerationMaintenance(false)
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
	})
	if db.vlogGenerationRewriteQueuePending.Load() {
		t.Fatal("expected periodic pass during deadline backoff not to re-queue priority worker")
	}
	_, callsAfterSuppressed := recorder.recordedRewrite()
	if callsAfterSuppressed != callsAfterFirst {
		t.Fatalf("rewrite retried during active deadline backoff: got=%d want=%d", callsAfterSuppressed, callsAfterFirst)
	}
	if _, got := recorder.recordedPlan(); got != planBefore {
		t.Fatalf("fresh planner ran during active deadline backoff: got=%d want=%d", got, planBefore)
	}

	// Expire backoff and let the next rewrite succeed -> streak and backoff clear.
	db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(time.Now().Add(-time.Second).UnixNano())
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	recorder.mu.Lock()
	recorder.rewriteErr = nil
	recorder.mu.Unlock()

	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})

	_, callsAfterRecovery := recorder.recordedRewrite()
	if callsAfterRecovery != callsAfterFirst+1 {
		t.Fatalf("rewrite did not retry after deadline backoff expired: got=%d want=%d", callsAfterRecovery, callsAfterFirst+1)
	}
	if got := db.vlogGenerationRewriteDeadlineStreak.Load(); got != 0 {
		t.Fatalf("deadline_streak after success=%d want=0", got)
	}
	if got := db.vlogGenerationRewriteDeadlineBackoffUntilNS.Load(); got != 0 {
		t.Fatalf("deadline_backoff_until_unix_nano after success=%d want=0", got)
	}
}

func TestVlogGenerationRewriteDeadline_SecondConsecutiveDeadlineDoublesBackoff(t *testing.T) {
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	recorder := &rewriteBudgetRecordingBackend{
		DB: backend,
		planResponse: backenddb.ValueLogRewritePlan{
			SourceFileIDs:     []uint32{21, 22},
			SelectedBytesLive: 128,
		},
		rewriteErr: context.DeadlineExceeded,
	}

	db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)

	db.maybeRunVlogGenerationMaintenance(false)
	firstUntil := time.Unix(0, db.vlogGenerationRewriteDeadlineBackoffUntilNS.Load())

	db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(time.Now().Add(-time.Second).UnixNano())
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	beforeSecond := time.Now()
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	secondUntil := time.Unix(0, db.vlogGenerationRewriteDeadlineBackoffUntilNS.Load())

	if got := db.vlogGenerationRewriteDeadlineStreak.Load(); got != 2 {
		t.Fatalf("deadline_streak=%d want=2", got)
	}
	if got := secondUntil.Sub(beforeSecond); got < 50*time.Second || got > 70*time.Second {
		t.Fatalf("second backoff window=%s want ~60s (firstUntil=%s)", got, firstUntil)
	}
}

func TestVlogGenerationRewriteDeadline_NonDebtDrainAndFreshPlanShrinkWithOverride(t *testing.T) {
	prevResume := vlogGenerationRewriteResumeMaxSegmentsLimit
	vlogGenerationRewriteResumeMaxSegmentsLimit = 4
	t.Cleanup(func() { vlogGenerationRewriteResumeMaxSegmentsLimit = prevResume })

	db := &DB{}
	db.vlogGenerationRewriteDeadlineStreak.Store(1)

	nonDebt := db.vlogGenerationRewriteSegmentCapForRunWithHint(4, 0, 0, false, vlogGenerationMaintenanceOptions{})
	if nonDebt.maxSegments != 2 {
		t.Fatalf("non-debt-drain RunWithHint streak=1 maxSegments=%d want=2", nonDebt.maxSegments)
	}
	freshNonDebt := db.vlogGenerationRewriteSegmentCapForFreshPlanWithHint(4, 0, 0, false, vlogGenerationMaintenanceOptions{})
	if freshNonDebt.maxSegments != 2 {
		t.Fatalf("non-debt-drain FreshPlanWithHint streak=1 maxSegments=%d want=2", freshNonDebt.maxSegments)
	}
	freshBelowMin := db.vlogGenerationRewriteSegmentCapForFreshPlanWithHint(2, 0, 0, false, vlogGenerationMaintenanceOptions{rewriteDebtDrain: true})
	if freshBelowMin.maxSegments != 2 {
		t.Fatalf("below-freshPlanMin FreshPlanWithHint streak=1 maxSegments=%d want=2", freshBelowMin.maxSegments)
	}
	// Fresh-plan burst path must clamp to freshPlanMax (4) before halving once (4 -> 2).
	freshBurst := db.vlogGenerationRewriteSegmentCapForFreshPlanWithHint(8, 0, 0, false, vlogGenerationMaintenanceOptions{rewriteDebtDrain: true, skipCheckpoint: true})
	if freshBurst.maxSegments != 2 {
		t.Fatalf("fresh-plan burst streak=1 maxSegments=%d want=2", freshBurst.maxSegments)
	}
}

func TestVlogGenerationRewriteDeadline_WakeFiresAfterBackoffWithLoopDisabled(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	recorder := &rewriteBudgetRecordingBackend{
		DB: backend,
		planResponse: backenddb.ValueLogRewritePlan{
			SourceFileIDs:     []uint32{31, 32},
			SelectedBytesLive: 128,
		},
		rewriteErr: context.DeadlineExceeded,
	}

	db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)

	db.maybeRunVlogGenerationMaintenance(false)
	_, callsAfterFirst := recorder.recordedRewrite()
	if callsAfterFirst != 1 {
		t.Fatalf("calls after first deadline=%d want=1", callsAfterFirst)
	}
	if db.vlogGenerationRewriteDeadlineWakeUntilNS.Load() == 0 {
		t.Fatal("expected deadline timeout to arm wake timer automatically")
	}

	// Shorten the active backoff deadline and re-arm the wake so the test verifies
	// automatic resumption with the periodic loop disabled.
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	recorder.mu.Lock()
	recorder.rewriteErr = nil
	recorder.mu.Unlock()
	wakeAt := time.Now().Add(40 * time.Millisecond).UnixNano()
	db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(wakeAt)
	db.scheduleVlogGenerationRewriteDeadlineWake(wakeAt, true)

	deadline := time.Now().Add(schedulerTestWait(t))
	for {
		_, calls := recorder.recordedRewrite()
		if calls >= 2 && db.vlogGenerationRewriteDeadlineStreak.Load() == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("wake did not retry and clear streak: calls=%d streak=%d until=%d",
				calls, db.vlogGenerationRewriteDeadlineStreak.Load(), db.vlogGenerationRewriteDeadlineBackoffUntilNS.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type followUpCoalesceAlwaysHasCandidatesBackend struct {
	*rewriteBudgetRecordingBackend
}

func (followUpCoalesceAlwaysHasCandidatesBackend) HasSmallRewriteLaneCoalesceCandidates(backenddb.ValueLogRewriteOnlineOptions) bool {
	return true
}

func TestVlogGenerationRewriteDeadline_FollowUpCoalesceResetsBackoff(t *testing.T) {
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	planSegs := []backenddb.ValueLogRewritePlanSegment{
		{FileID: 41, BytesTotal: 128, BytesLive: 128, BytesStale: 0, StaleRatio: 0, CoalesceOnly: true},
		{FileID: 42, BytesTotal: 128, BytesLive: 128, BytesStale: 0, StaleRatio: 0, CoalesceOnly: true},
	}
	recorder := &rewriteBudgetRecordingBackend{
		DB: backend,
		planResponse: backenddb.ValueLogRewritePlan{
			SourceFileIDs:     []uint32{41, 42},
			SelectedSegments:  planSegs,
			SelectedBytesLive: 256,
		},
		rewriteResponse: backenddb.ValueLogRewriteStats{
			RecordsCopied: 2,
		},
	}
	spy := followUpCoalesceAlwaysHasCandidatesBackend{rewriteBudgetRecordingBackend: recorder}

	db, cleanup := openRewriteQueueTestDB(t, dir, spy)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)
	db.valueLogRewriteMinSegmentAge = 0
	db.vlogGenerationRewriteDeadlineStreak.Store(2)
	db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(time.Now().Add(time.Minute).UnixNano())

	opts := vlogGenerationMaintenanceOptions{bypassQuiet: true, skipCheckpoint: true}
	// First call confirms the peer pair without executing a rewrite.
	if err := db.runVlogGenerationFollowUpCoalesce(spy, spy, opts, 0, 1024, 0, nil); err != nil {
		t.Fatalf("confirm pass: %v", err)
	}
	if db.vlogGenerationRewriteDeadlineStreak.Load() != 2 {
		t.Fatalf("confirmation-only pass should not reset deadline streak, got=%d", db.vlogGenerationRewriteDeadlineStreak.Load())
	}
	// Second call executes coalescing and resets the deadline streak.
	if err := db.runVlogGenerationFollowUpCoalesce(spy, spy, opts, 0, 1024, 0, nil); err != nil {
		t.Fatalf("exec pass: %v", err)
	}
	if _, got := recorder.recordedRewrite(); got != 1 {
		t.Fatalf("expected follow-up coalesce rewrite to execute once, got=%d", got)
	}
	if got := db.vlogGenerationRewriteDeadlineStreak.Load(); got != 0 {
		t.Fatalf("deadline_streak after successful follow-up coalesce=%d want=0", got)
	}
	if got := db.vlogGenerationRewriteDeadlineBackoffUntilNS.Load(); got != 0 {
		t.Fatalf("deadline_backoff_until_unix_nano after successful follow-up coalesce=%d want=0", got)
	}
}

func TestVlogGenerationRewriteDeadline_DeferredVectorFinalizeBypassesQueueRedirect(t *testing.T) {
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	recorder := &rewriteBudgetRecordingBackend{
		DB: backend,
		planResponse: backenddb.ValueLogRewritePlan{
			SourceFileIDs:     []uint32{51, 52},
			SelectedBytesLive: 128,
		},
	}

	db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)
	if err := db.setVlogGenerationRewriteQueue([]uint32{51, 52}); err != nil {
		t.Fatalf("seed queue: %v", err)
	}
	db.vlogGenerationRewriteDeadlineStreak.Store(1)
	db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(time.Now().Add(time.Minute).UnixNano())
	db.vlogGenerationLastRewriteUnixNano.Store(0)

	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:            true,
		skipCheckpoint:         true,
		rewriteDebtDrain:       true,
		deferredVectorFinalize: true,
		callerContext:          context.Background(),
	})

	_, calls := recorder.recordedRewrite()
	if calls != 1 {
		t.Fatalf("deferredVectorFinalize rewrite calls during active deadline backoff=%d want=1", calls)
	}
	if db.vlogGenerationRewriteDeadlineStreak.Load() != 0 {
		t.Fatalf("expected deadline streak cleared after deferredVectorFinalize rewrite succeeded")
	}
}

func TestVlogGenerationRewriteDeadline_WakeResumesDueStageConfirmation(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	segs := []backenddb.ValueLogRewritePlanSegment{
		{FileID: 61, BytesTotal: 1024, BytesLive: 128, BytesStale: 896, StaleRatio: 0.875},
	}
	recorder := &rewriteBudgetRecordingBackend{
		DB: backend,
		planResponse: backenddb.ValueLogRewritePlan{
			SourceFileIDs:     []uint32{61},
			SelectedSegments:  segs,
			SelectedBytesLive: 128,
		},
		rewriteErr: context.DeadlineExceeded,
	}

	db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)
	// Clear pre-seeded queue and install a due staged ledger.
	if err := db.setVlogGenerationRewriteQueue(nil); err != nil {
		t.Fatalf("clear queue: %v", err)
	}
	observedAt := time.Now().Add(-vlogGenerationRewriteStageConfirmDelay - time.Second).UnixNano()
	if err := db.setVlogGenerationRewriteLedgerWithStage(segs, true, observedAt); err != nil {
		t.Fatalf("seed staged ledger: %v", err)
	}

	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_stage_confirm_exit",
	})
	_, callsAfterFirst := recorder.recordedRewrite()
	if callsAfterFirst != 1 {
		t.Fatalf("calls after staged deadline=%d want=1", callsAfterFirst)
	}
	if db.vlogGenerationRewriteDeadlineWakeUntilNS.Load() == 0 {
		t.Fatal("expected staged deadline to arm wake timer automatically")
	}

	// Shorten backoff and re-arm wake; stage confirmation must resume without another checkpoint.
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	recorder.mu.Lock()
	recorder.rewriteErr = nil
	recorder.mu.Unlock()
	wakeAt := time.Now().Add(40 * time.Millisecond).UnixNano()
	db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(wakeAt)
	db.scheduleVlogGenerationRewriteDeadlineWake(wakeAt, true)

	deadline := time.Now().Add(schedulerTestWait(t))
	for {
		_, calls := recorder.recordedRewrite()
		if calls >= 2 && db.vlogGenerationRewriteDeadlineStreak.Load() == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("stage-confirm wake did not resume: calls=%d streak=%d", calls, db.vlogGenerationRewriteDeadlineStreak.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestVlogGenerationRewriteDeadline_RearmsWakeAfterVectorSuppressionEnds(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	recorder := &rewriteBudgetRecordingBackend{
		DB: backend,
		planResponse: backenddb.ValueLogRewritePlan{
			SourceFileIDs:     []uint32{71, 72},
			SelectedBytesLive: 128,
		},
		rewriteErr: context.DeadlineExceeded,
	}

	db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)
	if err := db.setVlogGenerationRewriteQueue([]uint32{71, 72}); err != nil {
		t.Fatalf("seed queue: %v", err)
	}
	if !db.BeginDeferredVectorBuildMaintenance() {
		t.Fatal("BeginDeferredVectorBuildMaintenance failed")
	}

	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:            true,
		skipCheckpoint:         true,
		rewriteDebtDrain:       true,
		deferredVectorFinalize: true,
		debugSource:            "rewrite_queue_pending",
		callerContext:          context.Background(),
	})
	if _, calls := recorder.recordedRewrite(); calls != 1 {
		t.Fatalf("calls after suppressed deadline=%d want=1", calls)
	}
	if db.vlogGenerationRewriteDeadlineWakePendingUntilNS.Load() == 0 {
		t.Fatal("expected pending wake timestamp recorded while suppressed")
	}
	if db.vlogGenerationRewriteDeadlineWakeUntilNS.Load() != 0 {
		t.Fatal("expected no active wake timer while suppressed")
	}

	// Shorten pending backoff and release suppression; wake must re-arm and resume automatically.
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	recorder.mu.Lock()
	recorder.rewriteErr = nil
	recorder.mu.Unlock()
	wakeAt := time.Now().Add(40 * time.Millisecond).UnixNano()
	db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(wakeAt)
	db.vlogGenerationRewriteDeadlineWakePendingUntilNS.Store(wakeAt)
	// Avoid racing an immediate checkpoint-kick from debt=true during release; isolate the re-armed wake.
	db.deferredVectorBuildVlogMaintenanceDebt.Store(false)
	db.EndDeferredVectorBuildMaintenance(false)

	deadline := time.Now().Add(schedulerTestWait(t))
	for {
		_, calls := recorder.recordedRewrite()
		if calls >= 2 && db.vlogGenerationRewriteDeadlineStreak.Load() == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("re-armed wake did not resume after suppression ended: calls=%d streak=%d active=%d pending=%d",
				calls, db.vlogGenerationRewriteDeadlineStreak.Load(),
				db.vlogGenerationRewriteDeadlineWakeUntilNS.Load(),
				db.vlogGenerationRewriteDeadlineWakePendingUntilNS.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestVlogGenerationRewriteDeadline_ParkAndSuppressionReleaseRaceFree(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	prepareDirectSchedulerTest(t)

	for range 100 {
		db := &DB{
			closeCh: make(chan struct{}),
		}
		until := time.Now().Add(time.Hour).UnixNano()
		db.deferredVectorBuildVlogMaintenanceState.Store(deferredVectorBuildVlogMaintenanceSuppressed)
		db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(until)
		db.vlogGenerationRewriteDeadlineWakeUntilNS.Store(until)

		start := make(chan struct{})
		parkedCh := make(chan bool, 1)
		doneEnd := make(chan struct{})

		go func() {
			<-start
			parkedCh <- db.parkVlogGenerationRewriteDeadlineWakeIfSuppressed(until, true)
		}()
		go func() {
			<-start
			db.EndDeferredVectorBuildMaintenance(false)
			close(doneEnd)
		}()
		close(start)
		parked := <-parkedCh
		<-doneEnd
		close(db.closeCh)
		db.wg.Wait()

		pending := db.vlogGenerationRewriteDeadlineWakePendingUntilNS.Load()
		active := db.vlogGenerationRewriteDeadlineWakeUntilNS.Load()
		if parked && pending != 0 {
			t.Fatalf("pending wake stranded after EndDeferredVectorBuildMaintenance: pending=%d active=%d", pending, active)
		}
		if parked && active != until {
			t.Fatalf("expected EndDeferredVectorBuildMaintenance to re-arm active wake=%d, got active=%d", until, active)
		}
		if !parked && active != until {
			t.Fatalf("expected unparked wake to remain active=%d, got active=%d", until, active)
		}
	}
}

func TestVlogGenerationRewriteDeadline_StaleWakeDoesNotOverwriteNewer(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	prepareDirectSchedulerTest(t)

	db := &DB{closeCh: make(chan struct{})}
	oldUntil := time.Now().Add(time.Minute).UnixNano()
	newUntil := time.Now().Add(2 * time.Minute).UnixNano()
	db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(newUntil)
	db.vlogGenerationRewriteDeadlineWakeUntilNS.Store(newUntil)
	db.vlogGenerationRewriteDeadlineWakeAutomatic.Store(true)

	// Attempt to re-arm a stale deadline after a newer one is installed.
	db.scheduleVlogGenerationRewriteDeadlineWake(oldUntil, false)

	if got := db.vlogGenerationRewriteDeadlineWakeUntilNS.Load(); got != newUntil {
		t.Fatalf("stale re-arm overwrote newer wake: got=%d want=%d", got, newUntil)
	}
	if !db.vlogGenerationRewriteDeadlineWakeAutomatic.Load() {
		t.Fatal("stale re-arm cleared newer automatic mode")
	}
	close(db.closeCh)
	db.wg.Wait()
}

func TestVlogGenerationRewriteDeadline_DefersAgeBlockedDueUntilBackoffExpires(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	recorder := &rewriteBudgetRecordingBackend{DB: backend}
	db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)
	if err := db.setVlogGenerationRewriteQueue(nil); err != nil {
		t.Fatalf("clear queue: %v", err)
	}

	backoffUntil := time.Now().Add(time.Minute).UnixNano()
	db.vlogGenerationRewriteDeadlineStreak.Store(1)
	db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(backoffUntil)
	db.setVlogGenerationRewriteAgeBlockedUntil(time.Now().Add(-time.Second), true)

	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:    true,
		skipCheckpoint: true,
		debugSource:    "rewrite_age_blocked_exit",
	})
	if db.vlogGenerationRewriteAgeBlockedDue(time.Now()) {
		t.Fatal("expected age-blocked retry deferred until deadline backoff expires")
	}
	if got := db.vlogGenerationRewriteAgeBlockedUntilNS.Load(); got != backoffUntil {
		t.Fatalf("ageBlockedUntil=%d want backoffUntil=%d", got, backoffUntil)
	}
}

func TestVlogGenerationRewriteDeadline_FollowUpCoalesceShrinksAndWakes(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	planSegs := []backenddb.ValueLogRewritePlanSegment{
		{FileID: 81, BytesTotal: 128, BytesLive: 128, CoalesceOnly: true},
		{FileID: 82, BytesTotal: 128, BytesLive: 128, CoalesceOnly: true},
		{FileID: 83, BytesTotal: 128, BytesLive: 128, CoalesceOnly: true},
		{FileID: 84, BytesTotal: 128, BytesLive: 128, CoalesceOnly: true},
	}
	recorder := &rewriteBudgetRecordingBackend{
		DB: backend,
		planResponse: backenddb.ValueLogRewritePlan{
			SourceFileIDs:     []uint32{81, 82, 83, 84},
			SelectedSegments:  planSegs,
			SelectedBytesLive: 512,
		},
		rewriteErr: context.DeadlineExceeded,
	}
	spy := followUpCoalesceAlwaysHasCandidatesBackend{rewriteBudgetRecordingBackend: recorder}

	db, cleanup := openRewriteQueueTestDB(t, dir, spy)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)
	if err := db.setVlogGenerationRewriteQueue(nil); err != nil {
		t.Fatalf("clear queue: %v", err)
	}
	db.valueLogRewriteMinSegmentAge = 0
	opts := vlogGenerationMaintenanceOptions{bypassQuiet: true, skipCheckpoint: true}

	// Pass 1 confirms 4 segments; pass 2 times out and shrinks coalesce cap 4 -> 2 + sets retry pending.
	if err := db.runVlogGenerationFollowUpCoalesce(spy, spy, opts, 0, 1024, 0, nil); err != nil {
		t.Fatalf("confirm pass: %v", err)
	}
	if err := db.runVlogGenerationFollowUpCoalesce(spy, spy, opts, 0, 1024, 0, nil); err == nil {
		t.Fatal("expected deadline error from follow-up coalesce")
	}
	if !db.vlogGenerationFollowUpCoalesceDeadlineShrunk.Load() {
		t.Fatal("expected coalesce deadline shrunk flag set")
	}
	if !db.vlogGenerationFollowUpCoalesceRetryPending.Load() {
		t.Fatal("expected coalesce retry pending flag set")
	}

	// Primary rewrite reset must NOT clear the coalesce-specific shrink flag.
	db.resetVlogGenerationRewriteDeadlineBackoff()
	if !db.vlogGenerationFollowUpCoalesceDeadlineShrunk.Load() {
		t.Fatal("primary rewrite reset must not clear coalesce-specific deadline cap")
	}

	// Confirm + execute again with success; selection must be capped at 2 segments and clear the flag.
	recorder.mu.Lock()
	recorder.rewriteErr = nil
	recorder.rewriteResponse = backenddb.ValueLogRewriteStats{RecordsCopied: 2}
	recorder.mu.Unlock()
	if err := db.runVlogGenerationFollowUpCoalesce(spy, spy, opts, 0, 1024, 0, nil); err != nil {
		t.Fatalf("re-confirm pass: %v", err)
	}
	if err := db.runVlogGenerationFollowUpCoalesce(spy, spy, opts, 0, 1024, 0, nil); err != nil {
		t.Fatalf("shrunk exec pass: %v", err)
	}
	rewrites := recorder.recordedRewrites()
	if len(rewrites) != 2 {
		t.Fatalf("rewrite calls=%d want=2", len(rewrites))
	}
	if got := len(rewrites[1].SourceFileIDs); got != 2 {
		t.Fatalf("shrunk follow-up coalesce SourceFileIDs=%d want=2 (%v)", got, rewrites[1].SourceFileIDs)
	}
	if db.vlogGenerationFollowUpCoalesceDeadlineShrunk.Load() {
		t.Fatal("expected coalesce deadline shrunk flag cleared after successful coalesce")
	}
}

func TestVlogGenerationRewriteDeadline_FollowUpCoalesceWakeConfirmsAndExecutesWithLoopDisabled(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	planSegs := []backenddb.ValueLogRewritePlanSegment{
		{FileID: 91, BytesTotal: 128, BytesLive: 128, CoalesceOnly: true},
		{FileID: 92, BytesTotal: 128, BytesLive: 128, CoalesceOnly: true},
	}
	recorder := &rewriteBudgetRecordingBackend{
		DB: backend,
		planResponse: backenddb.ValueLogRewritePlan{
			SourceFileIDs:     []uint32{91, 92},
			SelectedSegments:  planSegs,
			SelectedBytesLive: 256,
		},
		rewriteResponse: backenddb.ValueLogRewriteStats{RecordsCopied: 2},
	}
	spy := followUpCoalesceAlwaysHasCandidatesBackend{rewriteBudgetRecordingBackend: recorder}

	db, cleanup := openRewriteQueueTestDB(t, dir, spy)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)
	if err := db.setVlogGenerationRewriteQueue(nil); err != nil {
		t.Fatalf("clear queue: %v", err)
	}
	db.valueLogRewriteMinSegmentAge = 0
	// Ensure primary rewrite trigger is off so the wake executes the standalone
	// follow-up coalesce path across both confirmation passes.
	db.valueLogRewriteTriggerBytes = 1 << 40
	db.valueLogRewriteTriggerRatioPPM = 0

	wakeAt := time.Now().Add(40 * time.Millisecond).UnixNano()
	db.vlogGenerationRewriteDeadlineStreak.Store(1)
	db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(wakeAt)
	db.vlogGenerationFollowUpCoalesceRetryPending.Store(true)
	// Force an admission collision when the wake initially fires; it must keep
	// retrying until the active slot clears and then run both confirm passes.
	db.vlogGenerationMaintenanceActive.Store(true)
	db.scheduleVlogGenerationRewriteDeadlineWake(wakeAt, true)
	time.AfterFunc(80*time.Millisecond, func() {
		db.vlogGenerationMaintenanceActive.Store(false)
	})

	deadline := time.Now().Add(schedulerTestWait(t))
	for {
		_, calls := recorder.recordedRewrite()
		if calls >= 1 && !db.vlogGenerationFollowUpCoalesceRetryPending.Load() && db.vlogGenerationRewriteDeadlineStreak.Load() == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("follow-up coalesce wake did not confirm and execute: calls=%d pending=%v streak=%d peerLen=%d",
				calls, db.vlogGenerationFollowUpCoalesceRetryPending.Load(),
				db.vlogGenerationRewriteDeadlineStreak.Load(),
				db.vlogGenerationFollowUpCoalescePendingLen())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestVlogGenerationRewriteDeadline_FollowUpCoalesceKeepsRetryPendingWhenGated(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	recorder := &rewriteBudgetRecordingBackend{DB: backend}
	db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)
	if err := db.setVlogGenerationRewriteQueue(nil); err != nil {
		t.Fatalf("clear queue: %v", err)
	}
	// Empty rewrite budget gates off follow-up coalescing while still acquiring maintenance.
	db.vlogGenerationRewriteBudgetTokensBytes.Store(0)
	db.valueLogRewriteTriggerBytes = 1 << 40
	db.valueLogRewriteTriggerRatioPPM = 0

	wakeAt := time.Now().Add(20 * time.Millisecond).UnixNano()
	db.vlogGenerationRewriteDeadlineStreak.Store(1)
	db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(wakeAt)
	db.vlogGenerationFollowUpCoalesceRetryPending.Store(true)
	db.scheduleVlogGenerationRewriteDeadlineWake(wakeAt, true)

	// Wait for the wake goroutine to finish its gated pass; retry must remain pending.
	deadline := time.Now().Add(schedulerTestWait(t))
	for db.vlogGenerationRewriteDeadlineWakeUntilNS.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("wake timer did not fire")
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	if !db.vlogGenerationFollowUpCoalesceRetryPending.Load() {
		t.Fatal("expected coalesce retry to remain pending when maintenance pass was budget-gated")
	}
}

func TestVlogGenerationRewriteDeadline_AllowsGCAndLeafPackDuringStagedBackoff(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	recorder := &rewriteBudgetRecordingBackend{DB: backend}
	db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)

	segs := []backenddb.ValueLogRewritePlanSegment{
		{FileID: 101, BytesTotal: 1024, BytesLive: 128, BytesStale: 896, StaleRatio: 0.875},
	}
	observedAt := time.Now().Add(-vlogGenerationRewriteStageConfirmDelay - time.Second).UnixNano()
	if err := db.setVlogGenerationRewriteLedgerWithStage(segs, true, observedAt); err != nil {
		t.Fatalf("seed staged ledger: %v", err)
	}
	db.vlogGenerationRewriteDeadlineStreak.Store(1)
	db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(time.Now().Add(time.Minute).UnixNano())
	db.vlogGenerationLastGCUnixNano.Store(0)
	db.vlogGenerationLastGCNoopUnixNano.Store(0)

	db.maybeRunVlogGenerationMaintenance(true)

	if got := db.vlogGenerationMaintenanceSkipStageGate.Load(); got != 0 {
		t.Fatalf("expected staged gate bypassed during deadline backoff, got skip=%d", got)
	}
	if _, rwCalls := recorder.recordedRewrite(); rwCalls != 0 {
		t.Fatalf("expected rewrite suppressed during deadline backoff, got=%d", rwCalls)
	}
	if _, gcCalls := recorder.recordedGC(); gcCalls == 0 {
		t.Fatal("expected eligible GC to run during staged rewrite deadline backoff")
	}
	if stillStaged, _, err := db.currentVlogGenerationRewriteStage(); err != nil || !stillStaged {
		t.Fatalf("expected staged rewrite preserved untouched during backoff, staged=%v err=%v", stillStaged, err)
	}
}

func TestVlogGenerationRewriteDeadline_QueueSourceParkedDuringCheckpoint(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	recorder := &rewriteBudgetRecordingBackend{DB: backend}
	db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)
	db.vlogGenerationRewriteQueuePending.Store(false)
	db.vlogGenerationRewriteQueuePendingAutomatic.Store(false)
	db.checkpointing.Store(true)
	defer db.checkpointing.Store(false)

	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		automatic:             true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})

	if !db.vlogGenerationRewriteQueuePending.Load() {
		t.Fatal("expected checkpoint-blocked queue-source pass to re-arm rewrite queue pending")
	}
	if !db.vlogGenerationRewriteQueuePendingAutomatic.Load() {
		t.Fatal("expected checkpoint-blocked queue-source pass to preserve automatic mode")
	}
}

func TestVlogGenerationRewriteDeadline_FollowUpCoalesceBudgetDeferralPreservesRetry(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	planSegs := []backenddb.ValueLogRewritePlanSegment{
		{FileID: 111, BytesTotal: 512, BytesLive: 512, CoalesceOnly: true},
		{FileID: 112, BytesTotal: 512, BytesLive: 512, CoalesceOnly: true},
	}
	recorder := &rewriteBudgetRecordingBackend{
		DB: backend,
		planResponse: backenddb.ValueLogRewritePlan{
			SourceFileIDs:     []uint32{111, 112},
			SelectedSegments:  planSegs,
			SelectedBytesLive: 1024,
		},
	}
	spy := followUpCoalesceAlwaysHasCandidatesBackend{rewriteBudgetRecordingBackend: recorder}

	db, cleanup := openRewriteQueueTestDB(t, dir, spy)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)
	db.valueLogRewriteMinSegmentAge = 0
	db.vlogGenerationFollowUpCoalesceRetryPending.Store(true)

	// Pair requires 1024 bytes; passing 256 must defer without clearing retry intent.
	if err := db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{bypassQuiet: true, skipCheckpoint: true}, 0, 256, 0, nil); err != nil {
		t.Fatalf("budget-deferred coalesce: %v", err)
	}
	if !db.vlogGenerationFollowUpCoalesceRetryPending.Load() {
		t.Fatal("expected retry intent preserved when coalesce pair exceeds remainingBudget")
	}

	// Also verify when the planner itself omits the pair under byte caps.
	recorder.mu.Lock()
	recorder.planFn = func(opts backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewritePlan, error) {
		if opts.MaxSourceBytes > 0 || opts.MaxCopiedBytes > 0 {
			return backenddb.ValueLogRewritePlan{}, nil
		}
		return backenddb.ValueLogRewritePlan{
			SourceFileIDs:     []uint32{111, 112},
			SelectedSegments:  planSegs,
			SelectedBytesLive: 1024,
		}, nil
	}
	recorder.mu.Unlock()
	if err := db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{bypassQuiet: true, skipCheckpoint: true}, 0, 256, 0, nil); err != nil {
		t.Fatalf("budget-limited plan coalesce: %v", err)
	}
	if !db.vlogGenerationFollowUpCoalesceRetryPending.Load() {
		t.Fatal("expected retry intent preserved when planner omitted coalesce pair due to byte caps")
	}
}

func TestVlogGenerationRewriteDeadline_QueueWorkerResumesAfterCheckpoint(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	t.Setenv(envDisableVlogGenerationCheckpointKick, "1")
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	recorder := &rewriteBudgetRecordingBackend{
		DB: backend,
		planResponse: backenddb.ValueLogRewritePlan{
			SourceFileIDs:     []uint32{121, 122},
			SelectedBytesLive: 128,
		},
	}
	db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)
	if err := db.setVlogGenerationRewriteQueue([]uint32{121, 122}); err != nil {
		t.Fatalf("seed queue: %v", err)
	}
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	db.checkpointing.Store(true)

	db.startVlogGenerationRewriteQueueMaintenance(vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		automatic:             true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})
	time.Sleep(40 * time.Millisecond)
	if _, calls := recorder.recordedRewrite(); calls != 0 {
		t.Fatalf("expected rewrite blocked during checkpoint, got=%d", calls)
	}

	db.checkpointMu.Lock()
	db.checkpointing.Store(false)
	db.checkpointCond.Broadcast()
	db.checkpointMu.Unlock()

	deadline := time.Now().Add(schedulerTestWait(t))
	for {
		if _, calls := recorder.recordedRewrite(); calls >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("queue worker did not resume after checkpoint broadcast")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestVlogGenerationRewriteDeadline_QueueDrainHandsOffPendingCoalesce(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	t.Setenv(envDisableVlogGenerationCheckpointKick, "1")
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	planSegs := []backenddb.ValueLogRewritePlanSegment{
		{FileID: 131, BytesTotal: 128, BytesLive: 128, CoalesceOnly: true},
		{FileID: 132, BytesTotal: 128, BytesLive: 128, CoalesceOnly: true},
	}
	recorder := &rewriteBudgetRecordingBackend{
		DB: backend,
		planResponse: backenddb.ValueLogRewritePlan{
			SourceFileIDs:     []uint32{131, 132},
			SelectedSegments:  planSegs,
			SelectedBytesLive: 256,
		},
		rewriteResponse: backenddb.ValueLogRewriteStats{RecordsCopied: 2},
	}
	spy := followUpCoalesceAlwaysHasCandidatesBackend{rewriteBudgetRecordingBackend: recorder}
	db, cleanup := openRewriteQueueTestDB(t, dir, spy)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)
	if err := db.setVlogGenerationRewriteQueue(nil); err != nil {
		t.Fatalf("clear queue: %v", err)
	}
	db.valueLogRewriteMinSegmentAge = 0
	db.valueLogRewriteTriggerBytes = 1 << 40
	db.valueLogRewriteTriggerRatioPPM = 0
	db.vlogGenerationFollowUpCoalesceRetryPending.Store(true)

	db.startVlogGenerationRewriteQueueMaintenance(vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		automatic:             true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_queue_pending",
	})

	deadline := time.Now().Add(schedulerTestWait(t))
	for {
		_, calls := recorder.recordedRewrite()
		if calls >= 1 && !db.vlogGenerationFollowUpCoalesceRetryPending.Load() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("queue drain did not run pending coalesce retry: calls=%d pending=%v", calls, db.vlogGenerationFollowUpCoalesceRetryPending.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestVlogGenerationRewriteDeadline_ShrinksRelativeToTimedOutSubmission(t *testing.T) {
	db := &DB{}
	db.vlogGenerationRewriteDeadlineStreak.Store(1)
	db.recordVlogGenerationRewriteDeadlineSubmitted(1)

	// Even when debt-drain computes base cap 8, a timed-out 1-segment attempt
	// must retry at 1 segment, never 4.
	if got := db.applyVlogGenerationRewriteDeadlineSegmentCap(8); got != 1 {
		t.Fatalf("after 1-seg timeout, cap(8)=%d want=1", got)
	}
	db.resetVlogGenerationRewriteDeadlineBackoff()
	db.vlogGenerationRewriteDeadlineStreak.Store(1)
	db.recordVlogGenerationRewriteDeadlineSubmitted(4)
	if got := db.applyVlogGenerationRewriteDeadlineSegmentCap(8); got != 2 {
		t.Fatalf("after 4-seg timeout, cap(8)=%d want=2", got)
	}
}

type coalesceCandidateControlBackend struct {
	*rewriteBudgetRecordingBackend
	hasCandidates bool
	saturated     bool
}

func (b coalesceCandidateControlBackend) HasSmallRewriteLaneCoalesceCandidates(backenddb.ValueLogRewriteOnlineOptions) bool {
	return b.hasCandidates
}

func (b coalesceCandidateControlBackend) SmallRewriteLaneCoalesceSaturated() bool {
	return b.saturated
}

func TestVlogGenerationRewriteDeadline_ClearsStaleCoalesceRetryOnlyWhenNotSaturated(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	recorder := &rewriteBudgetRecordingBackend{DB: backend}
	ctrl := coalesceCandidateControlBackend{rewriteBudgetRecordingBackend: recorder, hasCandidates: false, saturated: true}
	db, cleanup := openRewriteQueueTestDB(t, dir, ctrl)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)
	if err := db.setVlogGenerationRewriteQueue(nil); err != nil {
		t.Fatalf("clear queue: %v", err)
	}
	db.valueLogRewriteTriggerBytes = 1 << 40
	db.valueLogRewriteTriggerRatioPPM = 0
	db.vlogGenerationFollowUpCoalesceRetryPending.Store(true)
	db.vlogGenerationFollowUpCoalescePending = []uint32{1, 2}

	// Temporary saturation must preserve retry and saved peers.
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{bypassQuiet: true, skipCheckpoint: true})
	if !db.vlogGenerationFollowUpCoalesceRetryPending.Load() || db.vlogGenerationFollowUpCoalescePendingLen() != 2 {
		t.Fatal("saturated precheck should preserve coalesce retry and saved peers")
	}

	// Confirmed absence (not saturated) must clear both retry and saved peers.
	ctrl.saturated = false
	db.backend = ctrl
	db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{bypassQuiet: true, skipCheckpoint: true})
	if db.vlogGenerationFollowUpCoalesceRetryPending.Load() || db.vlogGenerationFollowUpCoalescePendingLen() != 0 {
		t.Fatal("unsatisfied non-saturated precheck should clear stale coalesce retry and saved peers")
	}
}

func TestVlogGenerationRewriteDeadline_WakeResumesDueStageAfterCheckpoint(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	segs := []backenddb.ValueLogRewritePlanSegment{
		{FileID: 141, BytesTotal: 1024, BytesLive: 128, BytesStale: 896, StaleRatio: 0.875},
	}
	recorder := &rewriteBudgetRecordingBackend{
		DB: backend,
		planResponse: backenddb.ValueLogRewritePlan{
			SourceFileIDs:     []uint32{141},
			SelectedSegments:  segs,
			SelectedBytesLive: 128,
		},
	}
	db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)
	if err := db.setVlogGenerationRewriteQueue(nil); err != nil {
		t.Fatalf("clear queue: %v", err)
	}
	observedAt := time.Now().Add(-vlogGenerationRewriteStageConfirmDelay - time.Second).UnixNano()
	if err := db.setVlogGenerationRewriteLedgerWithStage(segs, true, observedAt); err != nil {
		t.Fatalf("seed staged ledger: %v", err)
	}
	db.vlogGenerationLastRewriteUnixNano.Store(0)
	db.checkpointing.Store(true)

	wakeAt := time.Now().Add(20 * time.Millisecond).UnixNano()
	db.vlogGenerationRewriteDeadlineStreak.Store(1)
	db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(wakeAt)
	db.scheduleVlogGenerationRewriteDeadlineWake(wakeAt, true)

	time.Sleep(60 * time.Millisecond)
	if _, calls := recorder.recordedRewrite(); calls != 0 {
		t.Fatalf("expected staged retry blocked while checkpoint active, got=%d", calls)
	}

	db.checkpointMu.Lock()
	db.checkpointing.Store(false)
	db.checkpointCond.Broadcast()
	db.checkpointMu.Unlock()

	deadline := time.Now().Add(schedulerTestWait(t))
	for {
		if _, calls := recorder.recordedRewrite(); calls >= 1 && db.vlogGenerationRewriteDeadlineStreak.Load() == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("staged deadline wake did not resume after checkpoint broadcast")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestVlogGenerationRewriteDeadline_StageConfirmPreservedWhenCheckpointStartsDuringAdmission(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	t.Setenv(envDisableVlogGenerationCheckpointKick, "1")
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	segs := []backenddb.ValueLogRewritePlanSegment{
		{FileID: 151, BytesTotal: 1024, BytesLive: 128, BytesStale: 896, StaleRatio: 0.875},
	}
	recorder := &rewriteBudgetRecordingBackend{
		DB: backend,
		planResponse: backenddb.ValueLogRewritePlan{
			SourceFileIDs:     []uint32{151},
			SelectedSegments:  segs,
			SelectedBytesLive: 128,
		},
	}
	db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
	t.Cleanup(cleanup)
	forceVlogMaintenanceIdle(db)
	if err := db.setVlogGenerationRewriteQueue(nil); err != nil {
		t.Fatalf("clear queue: %v", err)
	}
	observedAt := time.Now().Add(-vlogGenerationRewriteStageConfirmDelay - time.Second).UnixNano()
	if err := db.setVlogGenerationRewriteLedgerWithStage(segs, true, observedAt); err != nil {
		t.Fatalf("seed staged ledger: %v", err)
	}
	db.vlogGenerationLastRewriteUnixNano.Store(0)

	var injected atomic.Bool
	hookFired := make(chan struct{})
	db.testOnBeforeVlogGenerationDeferredAdmission = func() {
		if injected.CompareAndSwap(false, true) {
			// Simulate a checkpoint starting strictly after the worker's
			// precheck and before maintenance admission.
			db.checkpointing.Store(true)
			close(hookFired)
		}
	}

	db.startVlogGenerationDeferredMaintenance(vlogGenerationMaintenanceOptions{
		bypassQuiet:           true,
		skipRetainedPruneWait: true,
		skipCheckpoint:        true,
		automatic:             true,
		rewriteDebtDrain:      true,
		debugSource:           "rewrite_stage_confirm_exit",
	})

	<-hookFired
	deadline := time.Now().Add(schedulerTestWait(t))
	for db.vlogGenerationMaintenanceSkipCheckpointing.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("stage-confirm pass did not hit checkpoint gate after hook")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, calls := recorder.recordedRewrite(); calls != 0 {
		t.Fatalf("expected rewrite blocked during checkpoint, got=%d", calls)
	}
	if !db.vlogGenerationDeferredMaintenancePending.Load() {
		t.Fatal("expected checkpoint gate to requeue deferred maintenance pending")
	}
	if !db.vlogGenerationDeferredMaintenanceAutomatic.Load() {
		t.Fatal("expected checkpoint gate to preserve automatic mode")
	}

	db.checkpointMu.Lock()
	db.checkpointing.Store(false)
	db.checkpointCond.Broadcast()
	db.checkpointMu.Unlock()

	deadline = time.Now().Add(schedulerTestWait(t))
	for {
		if _, calls := recorder.recordedRewrite(); calls >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("stage-confirm worker did not resume after checkpoint cleared (pending=%t running=%t)",
				db.vlogGenerationDeferredMaintenancePending.Load(),
				db.vlogGenerationDeferredMaintenanceRunning.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestVlogGenerationRewriteDeadline_CoalesceOnlyLedgerPreservedOnBudgetDeferral(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	prepareDirectSchedulerTest(t)

	id1, err := valuelog.EncodeFileID(1, 161)
	if err != nil {
		t.Fatalf("encode id1: %v", err)
	}
	id2, err := valuelog.EncodeFileID(1, 162)
	if err != nil {
		t.Fatalf("encode id2: %v", err)
	}
	coalesceSegs := []backenddb.ValueLogRewritePlanSegment{
		{FileID: id1, BytesTotal: 512, BytesLive: 512, CoalesceOnly: true},
		{FileID: id2, BytesTotal: 512, BytesLive: 512, CoalesceOnly: true},
	}

	t.Run("persisted_pair_fits_bucket_capacity", func(t *testing.T) {
		dir := t.TempDir()
		backend, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		recorder := &rewriteBudgetRecordingBackend{DB: backend}
		db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
		t.Cleanup(cleanup)
		forceVlogMaintenanceIdle(db)
		db.valueLogRewriteMinSegmentAge = 0
		if err := db.setVlogGenerationRewriteLedger(coalesceSegs); err != nil {
			t.Fatalf("seed coalesce-only ledger: %v", err)
		}
		db.vlogGenerationRewriteBudgetTokensBytes.Store(256)
		db.vlogGenerationRewriteBudgetLastUnixNano.Store(time.Now().UnixNano())
		db.vlogGenerationLastRewriteUnixNano.Store(0)

		db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
			bypassQuiet:           true,
			skipRetainedPruneWait: true,
			skipCheckpoint:        true,
			rewriteDebtDrain:      true,
			debugSource:           "rewrite_queue_pending",
		})

		if _, calls := recorder.recordedRewrite(); calls != 0 {
			t.Fatalf("expected rewrite deferred under low budget, got=%d", calls)
		}
		ledger, err := db.currentVlogGenerationRewriteLedger()
		if err != nil {
			t.Fatalf("read ledger: %v", err)
		}
		if len(ledger) != 2 {
			t.Fatalf("expected coalesce-only ledger preserved on budget deferral, got len=%d (%+v)", len(ledger), ledger)
		}
	})

	t.Run("persisted_pair_exceeds_bucket_capacity_pruned", func(t *testing.T) {
		dir := t.TempDir()
		backend, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		recorder := &rewriteBudgetRecordingBackend{DB: backend}
		db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
		t.Cleanup(cleanup)
		forceVlogMaintenanceIdle(db)
		db.valueLogRewriteMinSegmentAge = 0
		db.valueLogRewriteTriggerBytes = 512
		db.valueLogGenerationHotTarget = 0
		db.valueLogGenerationWarmTarget = 0
		db.valueLogGenerationColdTarget = 0
		if err := db.setVlogGenerationRewriteLedger(coalesceSegs); err != nil {
			t.Fatalf("seed coalesce-only ledger: %v", err)
		}
		db.vlogGenerationRewriteBudgetTokensBytes.Store(256)
		db.vlogGenerationRewriteBudgetLastUnixNano.Store(time.Now().UnixNano())
		db.vlogGenerationLastRewriteUnixNano.Store(0)

		db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
			bypassQuiet:           true,
			skipRetainedPruneWait: true,
			skipCheckpoint:        true,
			rewriteDebtDrain:      true,
			debugSource:           "rewrite_queue_pending",
		})

		ledger, err := db.currentVlogGenerationRewriteLedger()
		if err != nil {
			t.Fatalf("read ledger: %v", err)
		}
		if len(ledger) != 0 {
			t.Fatalf("expected oversized coalesce-only pair exceeding bucket capacity to be pruned, got len=%d", len(ledger))
		}
	})

	t.Run("planned_pair_fits_bucket_capacity", func(t *testing.T) {
		dir := t.TempDir()
		backend, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		recorder := &rewriteBudgetRecordingBackend{
			DB: backend,
			planResponse: backenddb.ValueLogRewritePlan{
				SourceFileIDs:     []uint32{id1, id2},
				SelectedSegments:  coalesceSegs,
				SelectedBytesLive: 1024,
			},
		}
		db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
		t.Cleanup(cleanup)
		forceVlogMaintenanceIdle(db)
		db.valueLogRewriteMinSegmentAge = 0
		if err := db.setVlogGenerationRewriteQueue(nil); err != nil {
			t.Fatalf("clear queue: %v", err)
		}
		db.vlogGenerationRewriteBudgetTokensBytes.Store(256)
		db.vlogGenerationRewriteBudgetLastUnixNano.Store(time.Now().UnixNano())
		db.vlogGenerationLastRewriteUnixNano.Store(0)
		db.vlogGenerationLastRewritePlanUnixNano.Store(0)

		db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
			bypassQuiet:           true,
			skipRetainedPruneWait: true,
			skipCheckpoint:        true,
		})

		if _, calls := recorder.recordedRewrite(); calls != 0 {
			t.Fatalf("expected planned coalesce rewrite deferred under low budget, got=%d", calls)
		}
		ledger, err := db.currentVlogGenerationRewriteLedger()
		if err != nil {
			t.Fatalf("read ledger: %v", err)
		}
		if len(ledger) != 2 {
			t.Fatalf("expected planned coalesce-only ledger preserved on budget deferral, got len=%d (%+v)", len(ledger), ledger)
		}
	})
}

func TestVlogGenerationRewriteDeadline_CoalesceWakeRearmsForBudgetRefill(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	t.Setenv(envDisableVlogGenerationCheckpointKick, "1")
	prepareDirectSchedulerTest(t)

	planSegs := []backenddb.ValueLogRewritePlanSegment{
		{FileID: 171, BytesTotal: 512, BytesLive: 512, CoalesceOnly: true},
		{FileID: 172, BytesTotal: 512, BytesLive: 512, CoalesceOnly: true},
	}

	runRefillCase := func(t *testing.T, startTokens int64) {
		t.Helper()
		dir := t.TempDir()
		backend, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		var sawZeroTokenProbe atomic.Bool
		recorder := &rewriteBudgetRecordingBackend{
			DB: backend,
			planFn: func(opts backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewritePlan, error) {
				if opts.MaxSourceBytes == 0 && opts.MaxCopiedBytes == 0 && opts.AllowSmallRewriteLaneCoalesce {
					sawZeroTokenProbe.Store(true)
				}
				if opts.MaxSourceBytes > 0 && opts.MaxSourceBytes < 1024 {
					return backenddb.ValueLogRewritePlan{}, nil
				}
				return backenddb.ValueLogRewritePlan{
					SourceFileIDs:     []uint32{171, 172},
					SelectedSegments:  planSegs,
					SelectedBytesLive: 1024,
				}, nil
			},
			rewriteResponse: backenddb.ValueLogRewriteStats{RecordsCopied: 2},
		}
		spy := followUpCoalesceAlwaysHasCandidatesBackend{rewriteBudgetRecordingBackend: recorder}
		db, cleanup := openRewriteQueueTestDB(t, dir, spy)
		t.Cleanup(cleanup)
		forceVlogMaintenanceIdle(db)
		if err := db.setVlogGenerationRewriteQueue(nil); err != nil {
			t.Fatalf("clear queue: %v", err)
		}
		db.valueLogRewriteMinSegmentAge = 0
		db.valueLogRewriteTriggerBytes = 1 << 40
		db.valueLogRewriteTriggerRatioPPM = 0
		db.vlogGenerationRewriteBudgetTokensBytes.Store(startTokens)
		// Pause accrual through the initial wake so the first pass deterministically
		// exercises startTokens (including the zero-token admission branch).
		db.vlogGenerationRewriteBudgetLastUnixNano.Store(time.Now().Add(time.Hour).UnixNano())

		wakeAt := time.Now().Add(20 * time.Millisecond).UnixNano()
		db.vlogGenerationRewriteDeadlineStreak.Store(1)
		db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(wakeAt)
		db.vlogGenerationFollowUpCoalesceRetryPending.Store(true)
		db.scheduleVlogGenerationRewriteDeadlineWake(wakeAt, true)

		deferDeadline := time.Now().Add(schedulerTestWait(t))
		for !db.vlogGenerationCoalesceBudgetRefillWakeRunning.Load() {
			if time.Now().After(deferDeadline) {
				t.Fatalf("expected refill wake armed on first pass (startTokens=%d): tokens=%d pending=%v sawZeroProbe=%v",
					startTokens, db.vlogGenerationRewriteBudgetTokensBytes.Load(),
					db.vlogGenerationFollowUpCoalesceRetryPending.Load(),
					sawZeroTokenProbe.Load())
			}
			time.Sleep(5 * time.Millisecond)
		}
		if _, calls := recorder.recordedRewrite(); calls != 0 {
			t.Fatalf("expected 0 rewrites before refill (startTokens=%d), got=%d", startTokens, calls)
		}
		if !db.vlogGenerationFollowUpCoalesceRetryPending.Load() {
			t.Fatalf("expected coalesce retry pending during budget deferral (startTokens=%d)", startTokens)
		}
		if startTokens == 0 {
			if got := db.vlogGenerationRewriteBudgetTokensBytes.Load(); got != 0 {
				t.Fatalf("expected accrual paused at 0 tokens on first pass, got=%d", got)
			}
			if !sawZeroTokenProbe.Load() {
				t.Fatal("expected empty_bucket case to exercise zero-token unbounded coalesce probe")
			}
		}
		if db.vlogGenerationCheckpointKickPending.Load() {
			t.Fatal("budget deferral must not hand off via checkpoint kick")
		}

		// Allow accrual so the armed refill wake refills and executes.
		db.vlogGenerationRewriteBudgetLastUnixNano.Store(time.Now().Add(-2 * time.Second).UnixNano())

		deadline := time.Now().Add(schedulerTestWait(t))
		for {
			_, calls := recorder.recordedRewrite()
			if calls >= 1 && !db.vlogGenerationFollowUpCoalesceRetryPending.Load() && db.vlogGenerationRewriteDeadlineStreak.Load() == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("coalesce wake did not refill and execute (startTokens=%d): calls=%d tokens=%d pending=%v refillRunning=%v streak=%d",
					startTokens, calls, db.vlogGenerationRewriteBudgetTokensBytes.Load(),
					db.vlogGenerationFollowUpCoalesceRetryPending.Load(),
					db.vlogGenerationCoalesceBudgetRefillWakeRunning.Load(),
					db.vlogGenerationRewriteDeadlineStreak.Load())
			}
			time.Sleep(20 * time.Millisecond)
		}
		if db.vlogGenerationCheckpointKickPending.Load() {
			t.Fatal("budget deferral must not hand off via checkpoint kick")
		}
	}

	t.Run("insufficient_positive_budget", func(t *testing.T) {
		runRefillCase(t, 256)
	})
	t.Run("empty_bucket", func(t *testing.T) {
		runRefillCase(t, 0)
	})
	runOversizedTerminalCase := func(t *testing.T, startTokens int64) {
		t.Helper()
		dir := t.TempDir()
		backend, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		recorder := &rewriteBudgetRecordingBackend{
			DB: backend,
			planResponse: backenddb.ValueLogRewritePlan{
				SourceFileIDs:     []uint32{171, 172},
				SelectedSegments:  planSegs,
				SelectedBytesLive: 1024,
			},
		}
		spy := followUpCoalesceAlwaysHasCandidatesBackend{rewriteBudgetRecordingBackend: recorder}
		db, cleanup := openRewriteQueueTestDB(t, dir, spy)
		t.Cleanup(cleanup)
		forceVlogMaintenanceIdle(db)
		if err := db.setVlogGenerationRewriteQueue(nil); err != nil {
			t.Fatalf("clear queue: %v", err)
		}
		db.valueLogRewriteMinSegmentAge = 0
		db.valueLogRewriteTriggerBytes = 512
		db.valueLogGenerationHotTarget = 0
		db.valueLogGenerationWarmTarget = 0
		db.valueLogGenerationColdTarget = 0
		db.valueLogRewriteTriggerRatioPPM = 0
		db.vlogGenerationRewriteBudgetTokensBytes.Store(startTokens)
		db.vlogGenerationRewriteBudgetLastUnixNano.Store(time.Now().Add(time.Hour).UnixNano())

		wakeAt := time.Now().Add(20 * time.Millisecond).UnixNano()
		db.vlogGenerationRewriteDeadlineStreak.Store(1)
		db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(wakeAt)
		db.vlogGenerationFollowUpCoalesceRetryPending.Store(true)
		db.scheduleVlogGenerationRewriteDeadlineWake(wakeAt, true)

		deadline := time.Now().Add(schedulerTestWait(t))
		for db.vlogGenerationFollowUpCoalesceRetryPending.Load() {
			if time.Now().After(deadline) {
				t.Fatalf("expected oversized pair exceeding bucket capacity (startTokens=%d) to clear retry pending terminally", startTokens)
			}
			time.Sleep(10 * time.Millisecond)
		}
		if db.vlogGenerationCoalesceBudgetRefillWakeRunning.Load() {
			t.Fatal("expected no refill wake armed for pair exceeding bucket capacity")
		}
		if _, calls := recorder.recordedRewrite(); calls != 0 {
			t.Fatalf("expected 0 rewrites for oversized pair, got=%d", calls)
		}
	}
	t.Run("pair_exceeds_bucket_capacity_terminal", func(t *testing.T) {
		runOversizedTerminalCase(t, 256)
	})
	t.Run("empty_bucket_pair_exceeds_bucket_capacity_terminal", func(t *testing.T) {
		runOversizedTerminalCase(t, 0)
	})
	t.Run("empty_bucket_transient_probe_error_preserves_retry", func(t *testing.T) {
		dir := t.TempDir()
		backend, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		recorder := &rewriteBudgetRecordingBackend{
			DB: backend,
			planFn: func(backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewritePlan, error) {
				return backenddb.ValueLogRewritePlan{}, errors.New("transient planner failure")
			},
		}
		spy := followUpCoalesceAlwaysHasCandidatesBackend{rewriteBudgetRecordingBackend: recorder}
		db, cleanup := openRewriteQueueTestDB(t, dir, spy)
		t.Cleanup(cleanup)
		forceVlogMaintenanceIdle(db)
		db.vlogGenerationRewriteBudgetTokensBytes.Store(0)
		db.vlogGenerationFollowUpCoalesceRetryPending.Store(true)
		outcome := vlogGenerationFollowUpCoalesceNone
		var needed int64
		if err := db.runVlogGenerationFollowUpCoalesce(spy, spy, vlogGenerationMaintenanceOptions{
			bypassQuiet:         true,
			skipCheckpoint:      true,
			coalesceOutcome:     &outcome,
			coalesceNeededBytes: &needed,
		}, 0, 0, 0, nil); err != nil {
			t.Fatalf("unexpected error on empty-bucket transient probe: %v", err)
		}
		if outcome != vlogGenerationFollowUpCoalesceNone {
			t.Fatalf("outcome=%v want None", outcome)
		}
		if !db.vlogGenerationFollowUpCoalesceRetryPending.Load() {
			t.Fatal("expected transient probe error on empty bucket to preserve retry pending")
		}
	})
}

func TestVlogGenerationRewriteDeadline_CoalesceQueueBudgetDeferralRearmsWake(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	t.Setenv(envDisableVlogGenerationCheckpointKick, "1")
	prepareDirectSchedulerTest(t)

	runQueueRefillCase := func(t *testing.T, seedQueue bool, startTokens int64, automatic bool) {
		t.Helper()
		id1, err := valuelog.EncodeFileID(1, 181)
		if err != nil {
			t.Fatalf("encode id1: %v", err)
		}
		id2, err := valuelog.EncodeFileID(1, 182)
		if err != nil {
			t.Fatalf("encode id2: %v", err)
		}
		segs := []backenddb.ValueLogRewritePlanSegment{
			{FileID: id1, BytesTotal: 512, BytesLive: 512, CoalesceOnly: true},
			{FileID: id2, BytesTotal: 512, BytesLive: 512, CoalesceOnly: true},
		}
		dir := t.TempDir()
		backend, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		recorder := &rewriteBudgetRecordingBackend{
			DB: backend,
			planResponse: backenddb.ValueLogRewritePlan{
				SourceFileIDs:     []uint32{id1, id2},
				SelectedSegments:  segs,
				SelectedBytesLive: 1024,
			},
			rewriteResponse: backenddb.ValueLogRewriteStats{RecordsCopied: 2},
		}
		db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
		t.Cleanup(cleanup)
		forceVlogMaintenanceIdle(db)
		db.valueLogRewriteMinSegmentAge = 0
		if seedQueue {
			if err := db.setVlogGenerationRewriteLedger(segs); err != nil {
				t.Fatalf("seed ledger: %v", err)
			}
		} else {
			if err := db.setVlogGenerationRewriteQueue(nil); err != nil {
				t.Fatalf("clear queue: %v", err)
			}
		}
		db.vlogGenerationRewriteBudgetTokensBytes.Store(startTokens)
		db.vlogGenerationRewriteBudgetLastUnixNano.Store(time.Now().Add(time.Hour).UnixNano())
		db.vlogGenerationLastRewriteUnixNano.Store(0)
		db.vlogGenerationLastRewritePlanUnixNano.Store(0)

		opts := vlogGenerationMaintenanceOptions{
			bypassQuiet:           true,
			skipRetainedPruneWait: true,
			skipCheckpoint:        true,
			automatic:             automatic,
		}
		if seedQueue {
			opts.rewriteDebtDrain = true
			opts.debugSource = "rewrite_queue_pending"
		}
		db.maybeRunVlogGenerationMaintenanceWithOptions(false, opts)

		if _, calls := recorder.recordedRewrite(); calls != 0 {
			t.Fatalf("expected rewrite deferred before refill, got=%d", calls)
		}
		if ledger, err := db.currentVlogGenerationRewriteLedger(); err != nil || len(ledger) != 2 {
			t.Fatalf("expected coalesce ledger preserved on deferral, len=%d err=%v", len(ledger), err)
		}
		if !db.vlogGenerationRewriteQueueBudgetRefillWakeRunning.Load() {
			t.Fatal("expected delayed rewrite-queue refill wake armed on budget deferral")
		}
		if automatic && !db.vlogGenerationRewriteQueueBudgetRefillWakeAutomatic.Load() {
			t.Fatal("expected delayed rewrite-queue refill wake to preserve automatic mode")
		}
		if seedQueue && startTokens == 0 && db.vlogGenerationRewriteQueuedDebtSkipBudgetEmpty.Load() == 0 {
			t.Fatal("expected empty-bucket queue exit counter incremented")
		}

		// Allow accrual so the armed wake refills and drains the queued pair.
		db.vlogGenerationRewriteBudgetLastUnixNano.Store(time.Now().Add(-2 * time.Second).UnixNano())
		deadline := time.Now().Add(schedulerTestWait(t))
		for {
			if _, calls := recorder.recordedRewrite(); calls >= 1 {
				break
			}
			if time.Now().After(deadline) {
				_, calls := recorder.recordedRewrite()
				t.Fatalf("rewrite-queue refill wake did not execute: calls=%d tokens=%d wakeRunning=%v",
					calls, db.vlogGenerationRewriteBudgetTokensBytes.Load(),
					db.vlogGenerationRewriteQueueBudgetRefillWakeRunning.Load())
			}
			time.Sleep(15 * time.Millisecond)
		}
	}

	t.Run("persisted_pair_rearms_wake_preserving_automatic", func(t *testing.T) {
		runQueueRefillCase(t, true, 256, true)
	})
	t.Run("planned_pair_rearms_wake_preserving_automatic", func(t *testing.T) {
		runQueueRefillCase(t, false, 256, true)
	})
	t.Run("empty_bucket_queue_exit_rearms_wake", func(t *testing.T) {
		runQueueRefillCase(t, true, 0, true)
	})
}

func TestVlogGenerationRewriteDeadline_CoalesceGuardsFilterBeforeSelection(t *testing.T) {
	t.Setenv(envDisableVlogGenerationLoop, "1")
	t.Setenv(envDisableVlogGenerationCheckpointKick, "1")
	prepareDirectSchedulerTest(t)

	idA, err := valuelog.EncodeFileID(1, 191)
	if err != nil {
		t.Fatalf("encode idA: %v", err)
	}
	idB, err := valuelog.EncodeFileID(1, 192)
	if err != nil {
		t.Fatalf("encode idB: %v", err)
	}
	idC, err := valuelog.EncodeFileID(1, 193)
	if err != nil {
		t.Fatalf("encode idC: %v", err)
	}
	idD, err := valuelog.EncodeFileID(1, 194)
	if err != nil {
		t.Fatalf("encode idD: %v", err)
	}
	protPathA := valuelog.SegmentPath("", idA)
	segs := []backenddb.ValueLogRewritePlanSegment{
		{FileID: idA, BytesTotal: 100, BytesLive: 100, CoalesceOnly: true},
		{FileID: idB, BytesTotal: 100, BytesLive: 100, CoalesceOnly: true},
		{FileID: idC, BytesTotal: 200, BytesLive: 200, CoalesceOnly: true},
		{FileID: idD, BytesTotal: 200, BytesLive: 200, CoalesceOnly: true},
	}

	t.Run("budget_deferral_skips_protected_pair", func(t *testing.T) {
		dir := t.TempDir()
		backend, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		recorder := &rewriteBudgetRecordingBackend{DB: backend}
		db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
		t.Cleanup(cleanup)
		forceVlogMaintenanceIdle(db)
		db.valueLogRewriteMinSegmentAge = 0
		db.valueLogRetain[protPathA] = struct{}{}
		if err := db.setVlogGenerationRewriteLedger(segs); err != nil {
			t.Fatalf("seed ledger: %v", err)
		}
		needed, deferred := db.vlogGenerationCoalesceLedgerDeferredForBudget(segs, nil, 2, 150, []string{protPathA}, true, time.Now())
		if !deferred || needed != 300 {
			t.Fatalf("deferred=(%d,%v) want (300,true) for unguarded pair [B,C]", needed, deferred)
		}

		// With budget=150, maintenance must preserve the ledger and arm a refill wake
		// instead of dropping the whole ledger because protected A was smallest.
		db.vlogGenerationRewriteBudgetTokensBytes.Store(150)
		db.vlogGenerationRewriteBudgetLastUnixNano.Store(time.Now().Add(time.Hour).UnixNano())
		db.vlogGenerationLastRewriteUnixNano.Store(0)
		db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
			bypassQuiet:           true,
			skipRetainedPruneWait: true,
			skipCheckpoint:        true,
			rewriteDebtDrain:      true,
			debugSource:           "rewrite_queue_pending",
		})
		if _, calls := recorder.recordedRewrite(); calls != 0 {
			t.Fatalf("expected 0 rewrites at budget=150, got=%d", calls)
		}
		if ledger, err := db.currentVlogGenerationRewriteLedger(); err != nil || len(ledger) != 4 {
			t.Fatalf("expected ledger preserved when unguarded pair [B,C] is budget-deferred, len=%d err=%v", len(ledger), err)
		}
		if !db.vlogGenerationRewriteQueueBudgetRefillWakeRunning.Load() {
			t.Fatal("expected refill wake armed for unguarded pair [B,C]")
		}
	})

	t.Run("current_budget_selection_runs_eligible_pair", func(t *testing.T) {
		dir := t.TempDir()
		backend, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		recorder := &rewriteBudgetRecordingBackend{
			DB:              backend,
			rewriteResponse: backenddb.ValueLogRewriteStats{RecordsCopied: 2},
		}
		db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
		t.Cleanup(cleanup)
		forceVlogMaintenanceIdle(db)
		db.valueLogRewriteMinSegmentAge = 0
		db.valueLogRetain[protPathA] = struct{}{}
		if err := db.setVlogGenerationRewriteLedger(segs); err != nil {
			t.Fatalf("seed ledger: %v", err)
		}
		db.vlogGenerationRewriteBudgetTokensBytes.Store(400)
		db.vlogGenerationRewriteBudgetLastUnixNano.Store(time.Now().Add(time.Hour).UnixNano())
		db.vlogGenerationLastRewriteUnixNano.Store(0)

		db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
			bypassQuiet:           true,
			skipRetainedPruneWait: true,
			skipCheckpoint:        true,
			rewriteDebtDrain:      true,
			debugSource:           "rewrite_queue_pending",
		})
		rewrites := recorder.recordedRewrites()
		if len(rewrites) != 1 {
			t.Fatalf("expected eligible unguarded pair [B,C] executed, got %d rewrites", len(rewrites))
		}
		got := rewrites[0].SourceFileIDs
		if len(got) != 2 || (got[0] != idB && got[1] != idB) || (got[0] != idC && got[1] != idC) {
			t.Fatalf("executed IDs=%v want [%d %d]", got, idB, idC)
		}
	})

	t.Run("reserved_lane_peer_does_not_displace_eligible_pair", func(t *testing.T) {
		idReserved, err := valuelog.EncodeFileID(0, 195)
		if err != nil {
			t.Fatalf("encode idReserved: %v", err)
		}
		reservedSegs := []backenddb.ValueLogRewritePlanSegment{
			{FileID: idReserved, BytesTotal: 100, BytesLive: 100, CoalesceOnly: true},
			{FileID: idB, BytesTotal: 100, BytesLive: 100, CoalesceOnly: true},
			{FileID: idC, BytesTotal: 200, BytesLive: 200, CoalesceOnly: true},
			{FileID: idD, BytesTotal: 200, BytesLive: 200, CoalesceOnly: true},
		}
		dir := t.TempDir()
		backend, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		recorder := &rewriteBudgetRecordingBackend{DB: backend}
		db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
		t.Cleanup(cleanup)
		forceVlogMaintenanceIdle(db)
		db.valueLogRewriteMinSegmentAge = 0
		if err := db.setVlogGenerationRewriteLedger(reservedSegs); err != nil {
			t.Fatalf("seed ledger: %v", err)
		}
		needed, deferred := db.vlogGenerationCoalesceLedgerDeferredForBudget(reservedSegs, nil, 2, 150, nil, true, time.Now())
		if !deferred || needed != 300 {
			t.Fatalf("reserved-lane deferred=(%d,%v) want (300,true) for unguarded pair [B,C]", needed, deferred)
		}
	})
}

type singleFileChunkPlanBackend struct {
	*rewriteBudgetRecordingBackend
	chunkPlan backenddb.ValueLogRewriteChunkPlan
}

func (b *singleFileChunkPlanBackend) ValueLogRewriteChunkPlan(_ context.Context, _ backenddb.ValueLogRewriteOnlineOptions, _ int64) (backenddb.ValueLogRewriteChunkPlan, error) {
	return b.chunkPlan, nil
}

func TestVlogGenerationRewriteDeadline_ShrinksSingleFileChunkBatches(t *testing.T) {
	chunks := []backenddb.ValueLogRewritePlanChunk{
		{FileID: 201, ChunkOffset: 0, BytesTotal: 256, BytesLive: 64, BytesStale: 192, StaleRatio: 0.75},
		{FileID: 201, ChunkOffset: 256, BytesTotal: 256, BytesLive: 64, BytesStale: 192, StaleRatio: 0.75},
		{FileID: 201, ChunkOffset: 512, BytesTotal: 256, BytesLive: 64, BytesStale: 192, StaleRatio: 0.75},
		{FileID: 201, ChunkOffset: 768, BytesTotal: 256, BytesLive: 64, BytesStale: 192, StaleRatio: 0.75},
	}

	gotLimited := vlogGenerationRewriteChunkLedgerChunkWithMaxChunks(chunks, 1, 2, 1024)
	if len(gotLimited) != 2 {
		t.Fatalf("maxChunks=2 selected %d chunks, want 2", len(gotLimited))
	}

	t.Run("persisted_chunk_ledger", func(t *testing.T) {
		t.Setenv(envDisableVlogGenerationLoop, "1")
		prepareDirectSchedulerTest(t)

		dir := t.TempDir()
		backend, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		recorder := &rewriteBudgetRecordingBackend{
			DB:         backend,
			rewriteErr: context.DeadlineExceeded,
		}
		db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
		t.Cleanup(cleanup)
		forceVlogMaintenanceIdle(db)
		if err := db.setVlogGenerationRewriteChunkLedger(chunks, 256); err != nil {
			t.Fatalf("seed chunk ledger: %v", err)
		}
		db.valueLogGenerationHotTarget = 0
		db.valueLogRewriteTriggerRatioPPM = 1
		db.vlogGenerationRewriteBudgetTokensBytes.Store(4096)
		db.vlogGenerationLastRewriteUnixNano.Store(0)

		runOnce := func() {
			db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(0)
			db.vlogGenerationLastRewriteUnixNano.Store(0)
			db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
				bypassQuiet:           true,
				skipRetainedPruneWait: true,
				skipCheckpoint:        true,
				rewriteDebtDrain:      true,
				debugSource:           "rewrite_queue_pending",
			})
		}

		// Timeout 1: 4 chunks from 1 file -> records lastSubmitted=1, lastSubmittedChunks=4.
		runOnce()
		if got := db.vlogGenerationRewriteDeadlineLastSubmittedChunks.Load(); got != 4 {
			t.Fatalf("after timeout 1 lastSubmittedChunks=%d want=4", got)
		}
		if got := db.vlogGenerationRewriteDeadlineMaxChunks(); got != 2 {
			t.Fatalf("after timeout 1 maxChunks=%d want=2", got)
		}

		// Timeout 2: retried batch must shrink to 2 chunks -> maxChunks becomes 1.
		runOnce()
		rewrites := recorder.recordedRewrites()
		if len(rewrites) != 2 {
			t.Fatalf("rewrite calls=%d want=2", len(rewrites))
		}
		if got := len(rewrites[1].SourceChunks); got != 2 {
			t.Fatalf("retry 1 submitted %d chunks, want 2", got)
		}
		if got := db.vlogGenerationRewriteDeadlineMaxChunks(); got != 1 {
			t.Fatalf("after timeout 2 maxChunks=%d want=1", got)
		}

		// Success on retry 3: submits 1 chunk and resets chunk cap.
		recorder.mu.Lock()
		recorder.rewriteErr = nil
		recorder.mu.Unlock()
		runOnce()
		rewrites = recorder.recordedRewrites()
		if len(rewrites) != 3 {
			t.Fatalf("rewrite calls=%d want=3", len(rewrites))
		}
		if got := len(rewrites[2].SourceChunks); got != 1 {
			t.Fatalf("retry 2 submitted %d chunks, want 1", got)
		}
		if got := db.vlogGenerationRewriteDeadlineLastSubmittedChunks.Load(); got != 0 {
			t.Fatalf("expected lastSubmittedChunks reset on success, got=%d", got)
		}
	})

	t.Run("planned_chunk_ledger", func(t *testing.T) {
		t.Setenv(envDisableVlogGenerationLoop, "1")
		prepareDirectSchedulerTest(t)

		dir := t.TempDir()
		backend, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		recorder := &rewriteBudgetRecordingBackend{DB: backend}
		cp := &singleFileChunkPlanBackend{
			rewriteBudgetRecordingBackend: recorder,
			chunkPlan: backenddb.ValueLogRewriteChunkPlan{
				ChunkBytes:        256,
				SourceChunks:      chunks,
				SelectedBytesLive: 256,
			},
		}
		db, cleanup := openRewriteQueueTestDB(t, dir, cp)
		t.Cleanup(cleanup)
		forceVlogMaintenanceIdle(db)
		observedAt := time.Now().Add(-vlogGenerationRewriteStageConfirmDelay - time.Second).UnixNano()
		if err := db.setVlogGenerationRewriteChunkLedgerWithStage(chunks, 256, true, observedAt); err != nil {
			t.Fatalf("seed staged chunk ledger: %v", err)
		}
		db.valueLogGenerationHotTarget = 0
		db.valueLogRewriteTriggerRatioPPM = 1
		db.vlogGenerationRewriteBudgetTokensBytes.Store(4096)
		db.vlogGenerationLastRewriteUnixNano.Store(0)
		db.vlogGenerationLastRewritePlanUnixNano.Store(0)
		db.vlogGenerationRewriteDeadlineStreak.Store(1)
		db.recordVlogGenerationRewriteDeadlineSubmitted(1)
		db.recordVlogGenerationRewriteDeadlineSubmittedChunks(4)
		db.vlogGenerationRewriteDeadlineBackoffUntilNS.Store(0)

		db.maybeRunVlogGenerationMaintenanceWithOptions(false, vlogGenerationMaintenanceOptions{
			bypassQuiet:           true,
			skipRetainedPruneWait: true,
			skipCheckpoint:        true,
			debugSource:           "rewrite_stage_confirm_exit",
		})

		rewrites := recorder.recordedRewrites()
		if len(rewrites) != 1 {
			t.Fatalf("planned chunk rewrite calls=%d want=1", len(rewrites))
		}
		if got := len(rewrites[0].SourceChunks); got != 2 {
			t.Fatalf("planned chunk retry submitted %d chunks, want 2", got)
		}
	})
}
