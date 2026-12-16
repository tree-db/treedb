package kv

import (
	"bytes"
	"context"
	"encoding/json"
	"math/rand"
	"os"
	"strings"
	"testing"
	"time"

	treedbdb "treedb.dev/engine/db"
	"treedb.dev/internal/proofs"
)

const (
	compactionLivenessDomain           = "compaction_liveness"
	compactionLivenessOpDecideStale    = "decide_stale_audit"
	compactionLivenessOpStep           = "step"
	compactionLivenessOpRunTrace       = "run_trace"
	compactionLivenessEnvDeep          = "TREEDB_LEAN_DEEP"
	compactionLivenessDefaultMaxDefers = 3
)

type clDecideInput struct {
	Autonomous bool   `json:"autonomous"`
	Backlog    int64  `json:"backlog"`
	Streak     int64  `json:"streak"`
}

type clDecideOutput struct {
	Action string `json:"action"`
}

type clSchedulerState struct {
	Streak            uint64 `json:"streak"`
	BackoffLevel      uint64 `json:"backoff_level"`
	BackoffArmed      bool   `json:"backoff_armed"`
	BacklogDeferCount int    `json:"backlog_defer_count"`
	CompactionsDone   uint64 `json:"compactions_done"`
	LastErrSet        bool   `json:"last_err_set"`
}

type clSchedulerInput struct {
	Autonomous           bool  `json:"autonomous"`
	Backlog              int64 `json:"backlog"`
	StaleAudit           bool  `json:"stale_audit"`
	DebtExceedsThreshold bool  `json:"debt_exceeds_threshold"`
	CompactDidWork       bool  `json:"compact_did_work"`
	BackoffExpired       bool  `json:"backoff_expired"`
}

type clStepReq struct {
	MaxBacklogDeferrals int              `json:"max_backlog_deferrals"`
	State               clSchedulerState `json:"state"`
	Input               clSchedulerInput `json:"input"`
}

type clStepResp struct {
	Action  string           `json:"action"`
	DidWork bool             `json:"did_work"`
	State   clSchedulerState `json:"state"`
}

type clTraceReq struct {
	MaxBacklogDeferrals int                `json:"max_backlog_deferrals"`
	Initial             clSchedulerState   `json:"initial"`
	Steps               []clSchedulerInput `json:"steps"`
}

type clTraceStepObs struct {
	Action            string `json:"action"`
	DidWork           bool   `json:"did_work"`
	Streak            uint64 `json:"streak"`
	BackoffLevel      uint64 `json:"backoff_level"`
	BackoffArmed      bool   `json:"backoff_armed"`
	BacklogDeferCount int    `json:"backlog_defer_count"`
	CompactionsDone   uint64 `json:"compactions_done"`
	LastErrSet        bool   `json:"last_err_set"`
}

type clTraceResp struct {
	Steps      []clTraceStepObs `json:"steps"`
	FinalState clSchedulerState `json:"final_state"`
}

func bgStaleAuditActionString(a bgStaleAuditAction) string {
	switch a {
	case bgStaleAuditFallbackFull:
		return "fallback_full"
	case bgStaleAuditSurfaceErr:
		return "surface_err"
	case bgStaleAuditSuppressTransient:
		return "suppress_transient"
	default:
		return "unknown"
	}
}

func clMarshalRaw(t testing.TB, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal json: %v", err)
	}
	return json.RawMessage(b)
}

func clMustEqualJSON(t testing.TB, label string, got, want any) {
	t.Helper()
	gb, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("%s: marshal go output: %v", label, err)
	}
	wb, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("%s: marshal expected output: %v", label, err)
	}
	if !bytes.Equal(gb, wb) {
		t.Fatalf("%s mismatch:\n  go:   %s\n  want: %s", label, string(gb), string(wb))
	}
}

func clLastErrSet(w *bgStorageMaintainWorker) bool {
	if v := w.lastErr.Load(); v != nil {
		if s, ok := v.(string); ok && s != "" {
			return true
		}
	}
	return false
}

// clRunWorkerTrace executes the REAL production (*bgStorageMaintainWorker).runOnceMode
// across an arbitrary trace of scheduler inputs using the worker's existing test seams.
func clRunWorkerTrace(t testing.TB, db *DB, maxDefers int, initial clSchedulerState, steps []clSchedulerInput) clTraceResp {
	t.Helper()
	if maxDefers <= 0 {
		maxDefers = compactionLivenessDefaultMaxDefers
	}

	w := &db.bgStorageMaintain
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	var (
		curStep      clSchedulerInput
		planCalls    int
		compactCalls int
		compactMode  CompactStorageMode
	)

	w.stateMu.Lock()
	w.stopped = false
	w.hasCleanLatch = false
	w.lastCleanCommitSeq = 0
	w.lastCleanWriteBytes = 0
	w.lastCleanCoordEpoch = 0
	w.backlogDeferCount = initial.BacklogDeferCount
	if initial.BacklogDeferCount > 0 {
		w.backlogDeferSince = now
	} else {
		w.backlogDeferSince = time.Time{}
	}
	w.clearBacklogRetryLocked()
	w.noProgressStreak = initial.BackoffLevel
	if initial.BackoffArmed {
		w.backoffUntil = now.Add(defaultBgCompactBackoffBase)
	} else {
		w.backoffUntil = time.Time{}
	}
	w.backoffStartFgBytes = w.foregroundWriteBytes.Load()
	w.maxBacklogDeferrals = maxDefers
	w.maxBacklogDeferAge = 365 * 24 * time.Hour

	w.nowFn = func() time.Time { return now }
	w.queueBacklogFn = func(_ *DB) int64 { return curStep.Backlog }
	w.planCoreFn = func(_ context.Context, _ *DB, _ CompactStorageOptions) (CompactStorageStats, error) {
		planCalls++
		if curStep.StaleAudit {
			return CompactStorageStats{}, ErrCompactStorageAuditStale
		}
		if !curStep.DebtExceedsThreshold {
			// Converged (Band 0) with hidden pinned segment so clean latch stays off
			// and subsequent modeled steps always observe fresh mock planning inputs.
			return CompactStorageStats{
				ValueLogGC: treedbdb.ValueLogGCStats{
					SegmentsProtectedRetained: 1,
				},
			}, nil
		}
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "index", Bytes: 256 << 20}},
			RemainingDebt: CompactStorageDebt{
				ValueLogGCSegments: 2,
				ValueLogGCBytes:    128 << 20,
			},
		}, nil
	}
	w.compactCoreFn = func(_ context.Context, _ *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
		compactCalls++
		compactMode = opts.Mode
		if curStep.StaleAudit {
			if curStep.CompactDidWork {
				return CompactStorageStats{
					Phases: []treedbdb.CompactStoragePhaseStats{
						{Name: "index-vacuum", Status: CompactStoragePhaseStatusSucceeded},
					},
				}, nil
			}
			return CompactStorageStats{}, ErrCompactStorageAuditStale
		}
		if curStep.CompactDidWork {
			return CompactStorageStats{
				Before: []CompactStorageUsage{{Name: "index", Bytes: 256 << 20}},
				After:  []CompactStorageUsage{{Name: "index", Bytes: 128 << 20}},
				ValueLogGC: treedbdb.ValueLogGCStats{
					SegmentsEligible: 2,
					SegmentsDeleted:  2,
					BytesEligible:    128 << 20,
					BytesDeleted:     128 << 20,
				},
			}, nil
		}
		return CompactStorageStats{
			Before: []CompactStorageUsage{{Name: "index", Bytes: 256 << 20}},
			After:  []CompactStorageUsage{{Name: "index", Bytes: 256 << 20}},
			RemainingDebt: CompactStorageDebt{
				ValueLogGCSegments: 2,
				ValueLogGCBytes:    128 << 20,
			},
		}, nil
	}
	w.stateMu.Unlock()

	w.staleAuditStreak.Store(initial.Streak)
	w.noProgressStreakAtomic.Store(initial.BackoffLevel)
	if initial.BackoffArmed {
		w.backoffUntilUnix.Store(now.Add(defaultBgCompactBackoffBase).Unix())
	} else {
		w.backoffUntilUnix.Store(0)
	}
	w.compactions.Store(initial.CompactionsDone)
	if initial.LastErrSet {
		w.lastErr.Store(ErrCompactStorageAuditStale.Error())
	} else {
		w.lastErr.Store("")
	}

	readState := func() clSchedulerState {
		w.stateMu.Lock()
		backoffArmed := !w.backoffUntil.IsZero() && now.Before(w.backoffUntil)
		deferCount := w.backlogDeferCount
		backoffLevel := w.noProgressStreak
		w.stateMu.Unlock()
		return clSchedulerState{
			Streak:            w.staleAuditStreak.Load(),
			BackoffLevel:      backoffLevel,
			BackoffArmed:      backoffArmed,
			BacklogDeferCount: deferCount,
			CompactionsDone:   w.compactions.Load(),
			LastErrSet:        clLastErrSet(w),
		}
	}

	obs := make([]clTraceStepObs, 0, len(steps))
	ctx := context.Background()
	for i, step := range steps {
		curStep = step
		planCalls = 0
		compactCalls = 0
		compactMode = ""

		w.stateMu.Lock()
		prevDefer := w.backlogDeferCount
		if step.Autonomous && !w.backoffUntil.IsZero() && now.Before(w.backoffUntil) {
			if step.BackoffExpired {
				now = w.backoffUntil
			} else {
				now = now.Add(time.Second)
			}
		} else {
			now = now.Add(time.Second)
		}
		w.stateMu.Unlock()

		didWork, err := w.runOnceMode(ctx, db, step.Autonomous)
		if err != nil {
			t.Fatalf("step %d: runOnceMode returned unexpected error: %v", i, err)
		}

		st := readState()
		var action string
		switch {
		case planCalls == 0 && compactCalls == 0:
			if !step.Autonomous && step.Backlog > 0 {
				action = "manual_backlog_skip"
			} else if st.BacklogDeferCount == prevDefer+1 {
				action = "backlog_defer"
			} else {
				action = "backoff_skip"
			}
		case step.StaleAudit && compactCalls > 0:
			if compactMode != CompactStorageFull {
				t.Fatalf("step %d: fallback compact mode = %q, want %q", i, compactMode, CompactStorageFull)
			}
			if didWork {
				action = "fallback_compacted"
			} else {
				action = "fallback_failed"
			}
		case step.StaleAudit && compactCalls == 0:
			if st.LastErrSet {
				action = "surface_err"
			} else {
				action = "suppress_transient"
			}
		case !step.StaleAudit && compactCalls == 0:
			action = "converged_noop"
		default:
			if didWork {
				action = "compacted"
			} else {
				action = "no_progress"
			}
		}

		obs = append(obs, clTraceStepObs{
			Action:            action,
			DidWork:           didWork,
			Streak:            st.Streak,
			BackoffLevel:      st.BackoffLevel,
			BackoffArmed:      st.BackoffArmed,
			BacklogDeferCount: st.BacklogDeferCount,
			CompactionsDone:   st.CompactionsDone,
			LastErrSet:        st.LastErrSet,
		})
	}

	return clTraceResp{
		Steps:      obs,
		FinalState: readState(),
	}
}

func compactionLivenessSeedVectors(t testing.TB) []proofs.GoldenVector {
	t.Helper()
	return []proofs.GoldenVector{
		{
			Name:  "decide_autonomous_backend_backlog_zero_stale_audit",
			Op:    compactionLivenessOpDecideStale,
			Input: clMarshalRaw(t, clDecideInput{Autonomous: true, Backlog: 0, Streak: 1}),
		},
		{
			Name:  "decide_autonomous_backend_backlog_zero_streak_two",
			Op:    compactionLivenessOpDecideStale,
			Input: clMarshalRaw(t, clDecideInput{Autonomous: true, Backlog: 0, Streak: 2}),
		},
		{
			Name:  "decide_autonomous_cached_backlog_nonzero",
			Op:    compactionLivenessOpDecideStale,
			Input: clMarshalRaw(t, clDecideInput{Autonomous: true, Backlog: 4096, Streak: 1}),
		},
		{
			Name:  "decide_manual_first_stale_audit_suppressed",
			Op:    compactionLivenessOpDecideStale,
			Input: clMarshalRaw(t, clDecideInput{Autonomous: false, Backlog: 0, Streak: 1}),
		},
		{
			Name:  "decide_manual_repeated_stale_audit_surfaces_err",
			Op:    compactionLivenessOpDecideStale,
			Input: clMarshalRaw(t, clDecideInput{Autonomous: false, Backlog: 0, Streak: 2}),
		},
		{
			Name:  "decide_manual_streak_zero_suppressed",
			Op:    compactionLivenessOpDecideStale,
			Input: clMarshalRaw(t, clDecideInput{Autonomous: false, Backlog: 0, Streak: 0}),
		},
		{
			Name: "step_autonomous_backend_stale_fallback_resets_backoff",
			Op:   compactionLivenessOpStep,
			Input: clMarshalRaw(t, clStepReq{
				MaxBacklogDeferrals: 3,
				State: clSchedulerState{
					Streak:            2,
					BackoffLevel:      3,
					BackoffArmed:      true,
					BacklogDeferCount: 0,
					CompactionsDone:   1,
					LastErrSet:        true,
				},
				Input: clSchedulerInput{
					Autonomous:           true,
					Backlog:              0,
					StaleAudit:           true,
					DebtExceedsThreshold: true,
					CompactDidWork:       true,
					BackoffExpired:       true,
				},
			}),
		},
		{
			Name: "step_autonomous_backoff_active_skips",
			Op:   compactionLivenessOpStep,
			Input: clMarshalRaw(t, clStepReq{
				MaxBacklogDeferrals: 3,
				State: clSchedulerState{
					Streak:          1,
					BackoffLevel:    2,
					BackoffArmed:    true,
					CompactionsDone: 1,
				},
				Input: clSchedulerInput{
					Autonomous:           true,
					Backlog:              0,
					StaleAudit:           true,
					DebtExceedsThreshold: true,
					CompactDidWork:       true,
					BackoffExpired:       false,
				},
			}),
		},
		{
			Name: "step_manual_repeated_stale_audit_surfaces_err",
			Op:   compactionLivenessOpStep,
			Input: clMarshalRaw(t, clStepReq{
				MaxBacklogDeferrals: 3,
				State: clSchedulerState{
					Streak: 1,
				},
				Input: clSchedulerInput{
					Autonomous:     false,
					Backlog:        0,
					StaleAudit:     true,
					BackoffExpired: true,
				},
			}),
		},
		{
			Name: "trace_backend_continuous_writes_no_starvation",
			Op:   compactionLivenessOpRunTrace,
			Input: clMarshalRaw(t, clTraceReq{
				MaxBacklogDeferrals: 3,
				Initial:             clSchedulerState{},
				Steps: []clSchedulerInput{
					{Autonomous: true, Backlog: 0, StaleAudit: true, DebtExceedsThreshold: true, CompactDidWork: true, BackoffExpired: true},
					{Autonomous: true, Backlog: 0, StaleAudit: true, DebtExceedsThreshold: true, CompactDidWork: true, BackoffExpired: true},
					{Autonomous: true, Backlog: 0, StaleAudit: true, DebtExceedsThreshold: true, CompactDidWork: true, BackoffExpired: true},
					{Autonomous: true, Backlog: 0, StaleAudit: true, DebtExceedsThreshold: true, CompactDidWork: true, BackoffExpired: true},
				},
			}),
		},
		{
			Name: "trace_cached_backlog_deferral_ceiling_bypass_and_fallback",
			Op:   compactionLivenessOpRunTrace,
			Input: clMarshalRaw(t, clTraceReq{
				MaxBacklogDeferrals: 3,
				Initial:             clSchedulerState{},
				Steps: []clSchedulerInput{
					{Autonomous: true, Backlog: 65536, StaleAudit: true, DebtExceedsThreshold: true, CompactDidWork: true, BackoffExpired: true},
					{Autonomous: true, Backlog: 65536, StaleAudit: true, DebtExceedsThreshold: true, CompactDidWork: true, BackoffExpired: true},
					{Autonomous: true, Backlog: 65536, StaleAudit: true, DebtExceedsThreshold: true, CompactDidWork: true, BackoffExpired: true},
					{Autonomous: true, Backlog: 65536, StaleAudit: true, DebtExceedsThreshold: true, CompactDidWork: true, BackoffExpired: true},
					{Autonomous: true, Backlog: 65536, StaleAudit: true, DebtExceedsThreshold: true, CompactDidWork: true, BackoffExpired: true},
				},
			}),
		},
		{
			Name: "trace_fallback_failure_backoff_escalation_and_recovery",
			Op:   compactionLivenessOpRunTrace,
			Input: clMarshalRaw(t, clTraceReq{
				MaxBacklogDeferrals: 3,
				Initial:             clSchedulerState{},
				Steps: []clSchedulerInput{
					{Autonomous: true, Backlog: 0, StaleAudit: true, DebtExceedsThreshold: true, CompactDidWork: false, BackoffExpired: true},
					{Autonomous: true, Backlog: 0, StaleAudit: true, DebtExceedsThreshold: true, CompactDidWork: true, BackoffExpired: false},
					{Autonomous: true, Backlog: 0, StaleAudit: true, DebtExceedsThreshold: true, CompactDidWork: false, BackoffExpired: true},
					{Autonomous: true, Backlog: 0, StaleAudit: true, DebtExceedsThreshold: true, CompactDidWork: true, BackoffExpired: true},
				},
			}),
		},
		{
			Name: "trace_manual_transient_suppression_then_surface_then_converge",
			Op:   compactionLivenessOpRunTrace,
			Input: clMarshalRaw(t, clTraceReq{
				MaxBacklogDeferrals: 3,
				Initial:             clSchedulerState{},
				Steps: []clSchedulerInput{
					{Autonomous: false, Backlog: 1024, StaleAudit: true, BackoffExpired: true},
					{Autonomous: false, Backlog: 0, StaleAudit: true, BackoffExpired: true},
					{Autonomous: false, Backlog: 0, StaleAudit: true, BackoffExpired: true},
					{Autonomous: false, Backlog: 0, StaleAudit: false, DebtExceedsThreshold: false, BackoffExpired: true},
				},
			}),
		},
		{
			Name: "trace_mixed_normal_no_progress_and_interleaved_backlog",
			Op:   compactionLivenessOpRunTrace,
			Input: clMarshalRaw(t, clTraceReq{
				MaxBacklogDeferrals: 2,
				Initial:             clSchedulerState{},
				Steps: []clSchedulerInput{
					{Autonomous: true, Backlog: 0, StaleAudit: false, DebtExceedsThreshold: true, CompactDidWork: true, BackoffExpired: true},
					{Autonomous: true, Backlog: 0, StaleAudit: false, DebtExceedsThreshold: true, CompactDidWork: false, BackoffExpired: true},
					{Autonomous: true, Backlog: 0, StaleAudit: false, DebtExceedsThreshold: true, CompactDidWork: true, BackoffExpired: false},
					{Autonomous: true, Backlog: 4096, StaleAudit: true, DebtExceedsThreshold: true, CompactDidWork: true, BackoffExpired: true},
					{Autonomous: true, Backlog: 0, StaleAudit: true, DebtExceedsThreshold: true, CompactDidWork: true, BackoffExpired: false},
				},
			}),
		},
	}
}

func TestBgStorageMaintainLeanDifferential(t *testing.T) {
	client := proofs.OpenOracle(t)

	db, err := Open(Options{
		Dir:                                 t.TempDir(),
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	// 1. Verify committed golden vectors (regenerates when TREEDB_UPDATE_LEAN_VECTORS=1;
	// verifies against live Lean when present; runs zero-Lean fallback when absent).
	vectors := proofs.CheckOrUpdateVectors(t, client, compactionLivenessDomain, compactionLivenessSeedVectors(t))
	for _, v := range vectors {
		switch v.Op {
		case compactionLivenessOpDecideStale:
			var in clDecideInput
			if err := json.Unmarshal(v.Input, &in); err != nil {
				t.Fatalf("vector %q: decode decide input: %v", v.Name, err)
			}
			var want clDecideOutput
			if err := json.Unmarshal(v.Expected, &want); err != nil {
				t.Fatalf("vector %q: decode decide expected: %v", v.Name, err)
			}
			got := clDecideOutput{
				Action: bgStaleAuditActionString(decideBgStaleAuditAction(in.Autonomous, in.Backlog, in.Streak)),
			}
			clMustEqualJSON(t, "golden/"+v.Name, got, want)

		case compactionLivenessOpStep:
			var in clStepReq
			if err := json.Unmarshal(v.Input, &in); err != nil {
				t.Fatalf("vector %q: decode step input: %v", v.Name, err)
			}
			var want clStepResp
			if err := json.Unmarshal(v.Expected, &want); err != nil {
				t.Fatalf("vector %q: decode step expected: %v", v.Name, err)
			}
			traceRes := clRunWorkerTrace(t, db, in.MaxBacklogDeferrals, in.State, []clSchedulerInput{in.Input})
			got := clStepResp{
				Action:  traceRes.Steps[0].Action,
				DidWork: traceRes.Steps[0].DidWork,
				State:   traceRes.FinalState,
			}
			clMustEqualJSON(t, "golden/"+v.Name, got, want)

		case compactionLivenessOpRunTrace:
			var in clTraceReq
			if err := json.Unmarshal(v.Input, &in); err != nil {
				t.Fatalf("vector %q: decode trace input: %v", v.Name, err)
			}
			var want clTraceResp
			if err := json.Unmarshal(v.Expected, &want); err != nil {
				t.Fatalf("vector %q: decode trace expected: %v", v.Name, err)
			}
			got := clRunWorkerTrace(t, db, in.MaxBacklogDeferrals, in.Initial, in.Steps)
			clMustEqualJSON(t, "golden/"+v.Name, got, want)

		default:
			t.Fatalf("unexpected op %q in golden vector %q", v.Op, v.Name)
		}
	}

	if client == nil {
		return
	}

	// 2. Exhaustive matrix over decideBgStaleAuditAction vs live Lean oracle.
	backlogs := []int64{0, 1, 64, 4096, 1 << 20}
	streaks := []int64{0, 1, 2, 3, 10, 100}
	for _, autonomous := range []bool{false, true} {
		for _, backlog := range backlogs {
			for _, streak := range streaks {
				req := clDecideInput{Autonomous: autonomous, Backlog: backlog, Streak: streak}
				leanRaw, err := client.Call(compactionLivenessDomain, compactionLivenessOpDecideStale, req)
				if err != nil {
					t.Fatalf("decide_stale_audit(%+v): lean error: %v", req, err)
				}
				var leanOut clDecideOutput
				if err := json.Unmarshal(leanRaw, &leanOut); err != nil {
					t.Fatalf("decide_stale_audit(%+v): decode lean output: %v", req, err)
				}
				goOut := clDecideOutput{
					Action: bgStaleAuditActionString(decideBgStaleAuditAction(autonomous, backlog, streak)),
				}
				if goOut != leanOut {
					inJSON, _ := json.Marshal(req)
					goJSON, _ := json.Marshal(goOut)
					t.Fatalf("decide_stale_audit diverged:\n%s",
						proofs.FormatCounterexampleScaffold(compactionLivenessDomain, compactionLivenessOpDecideStale, inJSON, leanRaw, goJSON))
				}
			}
		}
	}

	// 3. Randomized multi-step scheduler trace fuzzing against live Lean oracle.
	numTraces := 200
	if deep := strings.TrimSpace(os.Getenv(compactionLivenessEnvDeep)); deep == "1" || strings.EqualFold(deep, "true") {
		numTraces = 2000
	}
	rng := rand.New(rand.NewSource(0x372c011a9e))
	backlogChoices := []int64{0, 0, 0, 1, 4096, 65536}
	for iter := 0; iter < numTraces; iter++ {
		maxDefers := 1 + rng.Intn(4)
		nSteps := 1 + rng.Intn(20)
		initial := clSchedulerState{
			Streak:            uint64(rng.Intn(3)),
			BackoffLevel:      uint64(rng.Intn(3)),
			BackoffArmed:      rng.Intn(3) == 0,
			BacklogDeferCount: rng.Intn(maxDefers + 1),
			CompactionsDone:   uint64(rng.Intn(5)),
			LastErrSet:        rng.Intn(2) == 1,
		}
		if initial.BackoffArmed && initial.BackoffLevel == 0 {
			initial.BackoffLevel = 1
		}
		steps := make([]clSchedulerInput, nSteps)
		for s := 0; s < nSteps; s++ {
			steps[s] = clSchedulerInput{
				Autonomous:           rng.Intn(4) != 0, // 75% autonomous, 25% manual
				Backlog:              backlogChoices[rng.Intn(len(backlogChoices))],
				StaleAudit:           rng.Intn(2) == 0,
				DebtExceedsThreshold: rng.Intn(3) != 0,
				CompactDidWork:       rng.Intn(3) != 0,
				BackoffExpired:       rng.Intn(2) == 0,
			}
		}
		req := clTraceReq{
			MaxBacklogDeferrals: maxDefers,
			Initial:             initial,
			Steps:               steps,
		}
		leanRaw, err := client.Call(compactionLivenessDomain, compactionLivenessOpRunTrace, req)
		if err != nil {
			t.Fatalf("trace %d: lean oracle error: %v", iter, err)
		}
		var leanOut clTraceResp
		if err := json.Unmarshal(leanRaw, &leanOut); err != nil {
			t.Fatalf("trace %d: decode lean output: %v (raw=%s)", iter, err, string(leanRaw))
		}
		goOut := clRunWorkerTrace(t, db, maxDefers, initial, steps)
		goJSON, _ := json.Marshal(goOut)
		leanJSON, _ := json.Marshal(leanOut)
		if !bytes.Equal(goJSON, leanJSON) {
			inJSON, _ := json.Marshal(req)
			t.Fatalf("trace %d diverged from Lean oracle:\n  go:   %s\n  lean: %s\n%s",
				iter, string(goJSON), string(leanJSON),
				proofs.FormatCounterexampleScaffold(compactionLivenessDomain, compactionLivenessOpRunTrace, inJSON, leanRaw, goJSON))
		}
	}
}

// decideBgStaleAuditActionMutant318 injects the exact #318 regression where
// autonomous stale-audit fallback was erroneously gated on `backlog > 0`,
// starving backend mode (`backlog == 0`) under continuous writes.
func decideBgStaleAuditActionMutant318(autonomous bool, backlog int64, streak int64) bgStaleAuditAction {
	if autonomous && backlog > 0 {
		return bgStaleAuditFallbackFull
	}
	if streak >= 2 {
		return bgStaleAuditSurfaceErr
	}
	return bgStaleAuditSuppressTransient
}

func TestBgStorageMaintainLeanMutationControls(t *testing.T) {
	client := proofs.OpenOracle(t)

	// Load committed golden vectors (also verified against live Lean when present).
	vecs := proofs.LoadVectorFile(t, client, compactionLivenessDomain)
	byName := make(map[string]proofs.GoldenVector, len(vecs))
	for _, v := range vecs {
		byName[v.Name] = v
	}

	t.Run("decide_318_backlog_zero_starvation_killed", func(t *testing.T) {
		v, ok := byName["decide_autonomous_backend_backlog_zero_stale_audit"]
		if !ok {
			t.Fatal("missing golden vector decide_autonomous_backend_backlog_zero_stale_audit")
		}
		var in clDecideInput
		if err := json.Unmarshal(v.Input, &in); err != nil {
			t.Fatalf("decode input: %v", err)
		}
		var want clDecideOutput
		if err := json.Unmarshal(v.Expected, &want); err != nil {
			t.Fatalf("decode expected: %v", err)
		}

		// Clean production decideBgStaleAuditAction MUST match Lean oracle.
		clean := clDecideOutput{
			Action: bgStaleAuditActionString(decideBgStaleAuditAction(in.Autonomous, in.Backlog, in.Streak)),
		}
		if clean != want {
			t.Fatalf("clean decideBgStaleAuditAction diverged from Lean oracle: got %+v, want %+v", clean, want)
		}
		if clean.Action != "fallback_full" {
			t.Fatalf("expected clean autonomous backlog=0 decision to be fallback_full, got %q", clean.Action)
		}

		// Mutated #318 decision (`autonomous && backlog > 0`) MUST diverge semantically.
		mutated := clDecideOutput{
			Action: bgStaleAuditActionString(decideBgStaleAuditActionMutant318(in.Autonomous, in.Backlog, in.Streak)),
		}
		if mutated == want {
			t.Fatalf("negative control failed: #318 autonomous && backlog > 0 mutation was NOT caught (got %+v)", mutated)
		}
		if mutated.Action != "suppress_transient" {
			t.Fatalf("expected #318 mutant on streak=1 backlog=0 to return suppress_transient, got %q", mutated.Action)
		}
	})

	t.Run("trace_318_continuous_writes_starvation_killed", func(t *testing.T) {
		v, ok := byName["trace_backend_continuous_writes_no_starvation"]
		if !ok {
			t.Fatal("missing golden vector trace_backend_continuous_writes_no_starvation")
		}
		var in clTraceReq
		if err := json.Unmarshal(v.Input, &in); err != nil {
			t.Fatalf("decode trace input: %v", err)
		}
		var want clTraceResp
		if err := json.Unmarshal(v.Expected, &want); err != nil {
			t.Fatalf("decode trace expected: %v", err)
		}

		db, err := Open(Options{
			Dir:                                 t.TempDir(),
			BackgroundIndexVacuumInterval:       -1,
			BackgroundStorageCompactionInterval: -1,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = db.Close() }()

		// 1. Clean production worker MUST match Lean oracle and make bounded progress.
		clean := clRunWorkerTrace(t, db, in.MaxBacklogDeferrals, in.Initial, in.Steps)
		clMustEqualJSON(t, "clean_backend_trace", clean, want)
		if clean.FinalState.CompactionsDone != uint64(len(in.Steps)) {
			t.Fatalf("expected clean backend worker to complete %d fallback compactions, got %d",
				len(in.Steps), clean.FinalState.CompactionsDone)
		}

		// 2. Simulate the exact #318 regression on the same trace: gating stale-audit
		// fallback on `autonomous && backlog > 0` starves backend mode permanently
		// (`compactions_done == 0`, `streak == len(steps)`, `last_err_set == true`).
		st := in.Initial
		for _, step := range in.Steps {
			if !step.StaleAudit {
				continue
			}
			st.Streak++
			switch decideBgStaleAuditActionMutant318(step.Autonomous, step.Backlog, int64(st.Streak)) {
			case bgStaleAuditFallbackFull:
				st.Streak = 0
				st.CompactionsDone++
				st.LastErrSet = false
			case bgStaleAuditSurfaceErr:
				st.LastErrSet = true
			default:
				st.LastErrSet = false
			}
		}
		if st == want.FinalState {
			t.Fatalf("negative control failed: #318 trace starvation mutant matched Lean oracle (%+v)", st)
		}
		if st.CompactionsDone != 0 || !st.LastErrSet {
			t.Fatalf("expected #318 mutant to starve with compactions_done=0 & last_err_set=true, got %+v", st)
		}
	})
}
