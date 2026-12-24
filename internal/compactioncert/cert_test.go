package compactioncert

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestScenarioRosterAndSubsets(t *testing.T) {
	all, err := ScenariosForSubset("all")
	if err != nil {
		t.Fatalf("ScenariosForSubset(all): %v", err)
	}
	wantAll := []string{
		CaseKVCachedPlainContinuous,
		CaseKVBackendPlainContinuous,
		CaseKVBackendEncryptedContinuous,
		CaseCollectionsMultiRootPlainContinuous,
		CaseCollectionsMultiRootEncryptedContinu,
	}
	if len(all) != len(wantAll) {
		t.Fatalf("all scenarios len=%d want %d", len(all), len(wantAll))
	}
	seen := make(map[string]bool, len(all))
	for i, spec := range all {
		if spec.ID != wantAll[i] {
			t.Fatalf("all[%d].ID=%q want %q", i, spec.ID, wantAll[i])
		}
		if seen[spec.ID] {
			t.Fatalf("duplicate scenario id %q", spec.ID)
		}
		seen[spec.ID] = true
		if spec.Mode == "" || spec.Description == "" {
			t.Fatalf("scenario %q has empty mode or description", spec.ID)
		}
		if spec.Budgets.MinBGCompactions < 1 || spec.Budgets.MinBGCompactionsDuringWrites < 1 {
			t.Fatalf("scenario %q must require >= 1 autonomous compaction during writes: %+v", spec.ID, spec.Budgets)
		}
		if spec.Budgets.MaxFinalBloatRatio <= 1.0 || spec.Budgets.MaxFinalBloatRatio > 2.5 {
			t.Fatalf("scenario %q MaxFinalBloatRatio=%.2f out of expected range (1.0, 2.5]", spec.ID, spec.Budgets.MaxFinalBloatRatio)
		}
		if spec.Budgets.MaxCloseDuration <= 0 || spec.Budgets.MaxCloseDuration > 3*time.Second {
			t.Fatalf("scenario %q MaxCloseDuration=%v must be in (0, 3s]", spec.ID, spec.Budgets.MaxCloseDuration)
		}
	}

	smoke, err := ScenariosForSubset("smoke")
	if err != nil {
		t.Fatalf("ScenariosForSubset(smoke): %v", err)
	}
	wantSmoke := []string{
		CaseKVBackendPlainContinuous,
		CaseCollectionsMultiRootEncryptedContinu,
	}
	if len(smoke) != len(wantSmoke) {
		t.Fatalf("smoke scenarios len=%d want %d", len(smoke), len(wantSmoke))
	}
	for i, spec := range smoke {
		if spec.ID != wantSmoke[i] {
			t.Fatalf("smoke[%d].ID=%q want %q", i, spec.ID, wantSmoke[i])
		}
	}

	if _, err := ScenariosForSubset("nonexistent"); !errors.Is(err, ErrInvalidSubset) {
		t.Fatalf("ScenariosForSubset(nonexistent) err=%v want ErrInvalidSubset", err)
	}
}

func TestEvaluateCaseInvariants_NegativeControlsFailClosed(t *testing.T) {
	budgets := defaultCaseBudgets()
	valid := CaseResult{
		ID:                       CaseKVBackendPlainContinuous,
		Mode:                     "kv_backend",
		Status:                   StatusPassed,
		DurationMS:               5200,
		WriteOpsCompleted:        40,
		TotalBytesWritten:        6 << 20,
		BGCompactionRuns:         4,
		BGCompactions:            2,
		BGCompactionsDuringWrite: 1,
		PeakTotalBytes:           4 << 20,
		FinalTotalBytes:          1500 << 10,
		LiveLogicalBytes:         1 << 20,
		PeakBloatRatio:           4.0,
		FinalBloatRatio:          1.465,
		ReclaimedBytes:           (4 << 20) - (1500 << 10),
		PeakLeafVLogFiles:        8,
		FinalLeafVLogFiles:       3,
		CloseDurationMS:          45,
		ExpectedLiveCount:        384,
		ReopenLiveCount:          384,
		ExpectedChecksum:         "abcd1234",
		ReopenChecksum:           "abcd1234",
		ProcMetricsAvailable:     true,
		VMADelta:                 4,
		FDDelta:                  0,
	}

	if err := EvaluateCaseInvariants(valid, budgets); err != nil {
		t.Fatalf("valid baseline CaseResult unexpectedly failed: %v", err)
	}

	tests := []struct {
		name    string
		mutate  func(*CaseResult)
		wantSub string
	}{
		{
			name:    "skipped_fails_closed",
			mutate:  func(r *CaseResult) { r.Status = StatusSkipped },
			wantSub: "skipped",
		},
		{
			name:    "bg_compaction_starvation",
			mutate:  func(r *CaseResult) { r.BGCompactions = 0; r.BGCompactionsDuringWrite = 0 },
			wantSub: "starved",
		},
		{
			name:    "no_compaction_during_active_writes",
			mutate:  func(r *CaseResult) { r.BGCompactionsDuringWrite = 0 },
			wantSub: "bg_compactions_during_writes",
		},
		{
			name:    "bloat_ratio_above_ceiling",
			mutate:  func(r *CaseResult) { r.FinalBloatRatio = 3.1; r.FinalTotalBytes = 3100 << 10 },
			wantSub: "final_bloat_ratio",
		},
		{
			name: "no_material_disk_drop",
			mutate: func(r *CaseResult) {
				r.PeakTotalBytes = 2 << 20
				r.FinalTotalBytes = 2 << 20
				r.PeakBloatRatio = 2.0
				r.FinalBloatRatio = 2.0
			},
			wantSub: "did not drop materially",
		},
		{
			name:    "leaf_vlog_file_count_unbounded",
			mutate:  func(r *CaseResult) { r.FinalLeafVLogFiles = budgets.MaxFinalLeafVLogFiles + 1 },
			wantSub: "final_leaf_vlog_files",
		},
		{
			name:    "close_latency_exceeded",
			mutate:  func(r *CaseResult) { r.CloseDurationMS = budgets.MaxCloseDuration.Milliseconds() },
			wantSub: "close_duration_ms",
		},
		{
			name:    "reopen_checksum_mismatch",
			mutate:  func(r *CaseResult) { r.ReopenChecksum = "deadbeef" },
			wantSub: "reopen_checksum",
		},
		{
			name:    "reopen_live_count_mismatch",
			mutate:  func(r *CaseResult) { r.ReopenLiveCount = r.ExpectedLiveCount - 1 },
			wantSub: "reopen_live_count",
		},
		{
			name:    "linux_vma_leak",
			mutate:  func(r *CaseResult) { r.ProcMetricsAvailable = true; r.VMADelta = budgets.MaxVMADelta + 1 },
			wantSub: "vma_delta",
		},
		{
			name:    "linux_fd_leak",
			mutate:  func(r *CaseResult) { r.ProcMetricsAvailable = true; r.FDDelta = budgets.MaxFDDelta + 1 },
			wantSub: "fd_delta",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := valid
			tc.mutate(&c)
			err := EvaluateCaseInvariants(c, budgets)
			if err == nil {
				t.Fatalf("expected EvaluateCaseInvariants to fail for %s, got nil", tc.name)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("error %q does not mention %q", err.Error(), tc.wantSub)
			}
		})
	}
}

func TestSummaryJSONAndMarkdownRoundTrip(t *testing.T) {
	dir := t.TempDir()
	jsonPath := filepath.Join(dir, "nested", "summary.json")
	mdPath := filepath.Join(dir, "nested", "summary.md")

	res := Result{
		SchemaVersion: SchemaVersion,
		HeadSHA:       "e86def725362243bf67695fb57c1d8c566c5ee14",
		Subset:        "smoke",
		GOOS:          "linux",
		GOARCH:        "amd64",
		CasesTotal:    2,
		CasesPassed:   1,
		CasesSkipped:  0,
		CasesFailed:   1,
		DurationMS:    12345,
		Cases: []CaseResult{
			{
				ID:                       CaseKVBackendPlainContinuous,
				Mode:                     "kv_backend",
				Encrypted:                false,
				Status:                   StatusPassed,
				DurationMS:               5000,
				BGCompactionRuns:         5,
				BGCompactions:            2,
				BGCompactionsDuringWrite: 1,
				PeakBloatRatio:           3.4,
				FinalBloatRatio:          1.4,
				PeakLeafVLogFiles:        7,
				FinalLeafVLogFiles:       2,
				CloseDurationMS:          25,
				ExpectedLiveCount:        384,
				ReopenLiveCount:          384,
				ExpectedChecksum:         "aaa",
				ReopenChecksum:           "aaa",
				ProcMetricsAvailable:     true,
				VMADelta:                 2,
				FDDelta:                  0,
			},
			{
				ID:                       CaseCollectionsMultiRootEncryptedContinu,
				Mode:                     "collections_multiroot",
				Encrypted:                true,
				Status:                   StatusFailed,
				DurationMS:               7345,
				BGCompactionRuns:         3,
				BGCompactions:            0,
				BGCompactionsDuringWrite: 0,
				PeakBloatRatio:           4.2,
				FinalBloatRatio:          4.1,
				Error:                    "bg_compactions=0 < min_bg_compactions=1 (compaction starved)",
			},
		},
	}

	if err := WriteSummaryJSON(jsonPath, res); err != nil {
		t.Fatalf("WriteSummaryJSON: %v", err)
	}
	rawJSON, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatalf("read summary json: %v", err)
	}
	var decoded Result
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("unmarshal summary json: %v", err)
	}
	if decoded.SchemaVersion != SchemaVersion || decoded.CasesTotal != 2 || len(decoded.Cases) != 2 {
		t.Fatalf("decoded summary mismatch: %+v", decoded)
	}
	if decoded.Cases[1].Error != res.Cases[1].Error {
		t.Fatalf("decoded error=%q want %q", decoded.Cases[1].Error, res.Cases[1].Error)
	}

	if err := WriteSummaryMarkdown(mdPath, res); err != nil {
		t.Fatalf("WriteSummaryMarkdown: %v", err)
	}
	rawMD, err := os.ReadFile(mdPath)
	if err != nil {
		t.Fatalf("read summary md: %v", err)
	}
	md := string(rawMD)
	for _, needle := range []string{
		SchemaVersion,
		CaseKVBackendPlainContinuous,
		CaseCollectionsMultiRootEncryptedContinu,
		"**1/2 passed**",
		"## Failures",
		"compaction starved",
		"bg_runs=",
		"backoff_armed=",
	} {
		if !strings.Contains(md, needle) {
			t.Fatalf("markdown summary missing %q:\n%s", needle, md)
		}
	}
}

func TestRunSmokeFullScenario(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-second continuous-writer smoke run in -short mode")
	}
	dir := t.TempDir()
	jsonPath := filepath.Join(dir, "smoke.json")
	mdPath := filepath.Join(dir, "smoke.md")

	res, err := Run(Config{
		Subset:          "smoke",
		SummaryJSONPath: jsonPath,
		SummaryMDPath:   mdPath,
		CaseTimeout:     60 * time.Second,
	})
	if err != nil {
		t.Fatalf("Run(smoke) failed: %v\nmarkdown:\n%s", err, RenderSummaryMarkdown(res))
	}
	if res.CasesTotal != 2 || res.CasesPassed != 2 || res.CasesFailed != 0 || res.CasesSkipped != 0 {
		t.Fatalf("unexpected smoke counts: %+v", res)
	}
	if _, err := os.Stat(jsonPath); err != nil {
		t.Fatalf("expected smoke json summary at %s: %v", jsonPath, err)
	}
	if _, err := os.Stat(mdPath); err != nil {
		t.Fatalf("expected smoke md summary at %s: %v", mdPath, err)
	}
}

func TestRun_EnforcesPerCaseTimeoutWhenScenarioBlocks(t *testing.T) {
	origRunner := scenarioRunnerFn
	releaseCh := make(chan struct{})
	var (
		mu       sync.Mutex
		released bool
		wg       sync.WaitGroup
	)
	scenarioRunnerFn = func(_ context.Context, spec ScenarioSpec, _ string) CaseResult {
		mu.Lock()
		if released {
			mu.Unlock()
			return CaseResult{ID: spec.ID, Status: StatusPassed}
		}
		wg.Add(1)
		mu.Unlock()
		defer wg.Done()
		// Ignore ctx to simulate a wedged engine Write() or Close().
		<-releaseCh
		return CaseResult{ID: spec.ID, Status: StatusPassed}
	}
	defer func() {
		mu.Lock()
		released = true
		close(releaseCh)
		mu.Unlock()
		wg.Wait()
		scenarioRunnerFn = origRunner
	}()

	start := time.Now()
	res, err := Run(Config{
		Subset:      "smoke",
		OutputDir:   t.TempDir(),
		CaseTimeout: 60 * time.Millisecond,
	})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatalf("expected timeout failure, got nil (res=%+v)", res)
	}
	if !errors.Is(err, ErrCaseFailed) {
		t.Fatalf("expected ErrCaseFailed, got: %v", err)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("Run blocked for %s instead of enforcing 60ms per-case timeout", elapsed)
	}
	if res.CasesTotal != 2 || res.CasesFailed != 2 || res.CasesPassed != 0 {
		t.Fatalf("unexpected counts on timeout: %+v", res)
	}
	for _, c := range res.Cases {
		if c.Status != StatusFailed || !strings.Contains(c.Error, "case_timeout_exceeded") {
			t.Fatalf("case %s expected case_timeout_exceeded failure, got status=%s err=%q", c.ID, c.Status, c.Error)
		}
	}
}

func TestObserveAndConverge_ExcludesSeedTimeCompactionsFromDuringWrites(t *testing.T) {
	origMinActive := observeMinActiveDuration
	origActiveWindow := observeActiveWindow
	origSettleWindow := observeSettleWindow
	origPoll := observePollInterval
	observeMinActiveDuration = 20 * time.Millisecond
	observeActiveWindow = 120 * time.Millisecond
	observeSettleWindow = 40 * time.Millisecond
	observePollInterval = 10 * time.Millisecond
	defer func() {
		observeMinActiveDuration = origMinActive
		observeActiveWindow = origActiveWindow
		observeSettleWindow = origSettleWindow
		observePollInterval = origPoll
	}()

	budgets := CaseBudgets{
		MinWriteOps:                  2,
		MinBGCompactions:             1,
		MinBGCompactionsDuringWrites: 1,
		MaxFinalBloatRatio:           2.50,
		RequireMaterialDrop:          false,
		MaxFinalLeafVLogFiles:        16,
		MaxCloseDuration:             3 * time.Second,
	}

	t.Run("seed_only_compactions_fail_during_writes_check", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "index.db"), make([]byte, 4096), 0o600); err != nil {
			t.Fatalf("write dummy index: %v", err)
		}
		var writeOps, liveBytes, totalWritten atomic.Int64
		writeOps.Store(5)
		liveBytes.Store(4096)
		totalWritten.Store(32768)

		writerStopCh := make(chan struct{})
		writerDoneCh := make(chan struct{})
		go func() {
			defer close(writerDoneCh)
			<-writerStopCh
		}()

		// 3 compactions completed during seeding (baseline=3), 0 during active writes.
		statsFn := func() map[string]string {
			return map[string]string{
				"treedb.bg_storage_compact.runs":        "5",
				"treedb.bg_storage_compact.compactions": "3",
				"treedb.bg_storage_compact.band":        "0",
			}
		}
		var res CaseResult
		res.ID = "seed_only_starvation"
		res.LiveLogicalBytes = 4096
		res.ExpectedLiveCount = 1
		res.ReopenLiveCount = 1
		res.ExpectedChecksum = "ok"
		res.ReopenChecksum = "ok"

		if err := observeAndConverge(context.Background(), dir, budgets, statsFn, 3, &writeOps, &liveBytes, &totalWritten, func() error { return nil }, writerStopCh, writerDoneCh, &res); err != nil {
			t.Fatalf("observeAndConverge: %v", err)
		}
		if res.BGCompactions != 3 {
			t.Fatalf("BGCompactions=%d want 3 (total lifetime)", res.BGCompactions)
		}
		if res.BGCompactionsDuringWrite != 0 {
			t.Fatalf("BGCompactionsDuringWrite=%d want 0 (seed-time compactions must be excluded)", res.BGCompactionsDuringWrite)
		}
		res.FinalBloatRatio = 1.0
		invErr := EvaluateCaseInvariants(res, budgets)
		if invErr == nil || !strings.Contains(invErr.Error(), "bg_compactions_during_writes=0 < min=1") {
			t.Fatalf("expected starvation failure from EvaluateCaseInvariants, got: %v", invErr)
		}
	})

	t.Run("active_writer_compaction_credits_only_delta", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "index.db"), make([]byte, 4096), 0o600); err != nil {
			t.Fatalf("write dummy index: %v", err)
		}
		var writeOps, liveBytes, totalWritten atomic.Int64
		writeOps.Store(5)
		liveBytes.Store(4096)
		totalWritten.Store(32768)

		writerStopCh := make(chan struct{})
		writerDoneCh := make(chan struct{})
		go func() {
			defer close(writerDoneCh)
			<-writerStopCh
		}()

		var polls atomic.Uint64
		statsFn := func() map[string]string {
			c := uint64(3)
			if polls.Add(1) >= 2 {
				c = 4 // +1 compaction during active writes
			}
			return map[string]string{
				"treedb.bg_storage_compact.runs":        "6",
				"treedb.bg_storage_compact.compactions": strconv.FormatUint(c, 10),
				"treedb.bg_storage_compact.band":        "0",
			}
		}
		var res CaseResult
		res.ID = "delta_credit"
		if err := observeAndConverge(context.Background(), dir, budgets, statsFn, 3, &writeOps, &liveBytes, &totalWritten, func() error { return nil }, writerStopCh, writerDoneCh, &res); err != nil {
			t.Fatalf("observeAndConverge: %v", err)
		}
		if res.BGCompactions != 4 {
			t.Fatalf("BGCompactions=%d want 4", res.BGCompactions)
		}
		if res.BGCompactionsDuringWrite != 1 {
			t.Fatalf("BGCompactionsDuringWrite=%d want 1 (delta above baseline 3)", res.BGCompactionsDuringWrite)
		}
	})

	t.Run("stop_writer_bounded_by_ctx_when_writer_blocks", func(t *testing.T) {
		dir := t.TempDir()
		var writeOps, liveBytes, totalWritten atomic.Int64
		writeOps.Store(5)
		liveBytes.Store(4096)
		totalWritten.Store(32768)

		// writerDoneCh intentionally never closes to simulate a blocked commit.
		writerStopCh := make(chan struct{})
		writerDoneCh := make(chan struct{})
		statsFn := func() map[string]string {
			return map[string]string{
				"treedb.bg_storage_compact.runs":        "6",
				"treedb.bg_storage_compact.compactions": "4",
				"treedb.bg_storage_compact.band":        "0",
			}
		}

		ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		var res CaseResult
		start := time.Now()
		err := observeAndConverge(ctx, dir, budgets, statsFn, 3, &writeOps, &liveBytes, &totalWritten, func() error { return nil }, writerStopCh, writerDoneCh, &res)
		if err == nil || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded when writer blocks, got: %v", err)
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("observeAndConverge hung for %s waiting on blocked writer", elapsed)
		}
	})
}
