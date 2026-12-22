package caching

import (
	"context"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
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
