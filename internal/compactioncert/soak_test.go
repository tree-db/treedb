package compactioncert

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestSelectCases_SoakRoster(t *testing.T) {
	soak, err := SelectCases(SubsetSoak)
	if err != nil {
		t.Fatalf("SelectCases(soak): %v", err)
	}
	if len(soak) != 2 {
		t.Fatalf("soak scenarios len=%d want 2", len(soak))
	}
	if soak[0].ID != CaseSoakAgedPlain200Gen || soak[0].Encrypted {
		t.Fatalf("unexpected soak[0]: %+v", soak[0])
	}
	if soak[1].ID != CaseSoakAgedEncrypted200Gen || !soak[1].Encrypted {
		t.Fatalf("unexpected soak[1]: %+v", soak[1])
	}
	for _, spec := range soak {
		b := spec.Budgets
		if b.MinSealedLeafGenerations < 128 {
			t.Fatalf("%s MinSealedLeafGenerations=%d want >= 128", spec.ID, b.MinSealedLeafGenerations)
		}
		if b.MinBGCompactionsDuringWrites < 3 {
			t.Fatalf("%s MinBGCompactionsDuringWrites=%d want >= 3", spec.ID, b.MinBGCompactionsDuringWrites)
		}
		if b.MaxFinalBloatRatio != 2.20 {
			t.Fatalf("%s MaxFinalBloatRatio=%.2f want 2.20", spec.ID, b.MaxFinalBloatRatio)
		}
		if b.MaxFinalLeafVLogFiles != 24 {
			t.Fatalf("%s MaxFinalLeafVLogFiles=%d want 24", spec.ID, b.MaxFinalLeafVLogFiles)
		}
		if b.MaxPeakVMACount != 5000 {
			t.Fatalf("%s MaxPeakVMACount=%d want 5000", spec.ID, b.MaxPeakVMACount)
		}
		if b.MaxFDDelta != 32 {
			t.Fatalf("%s MaxFDDelta=%d want 32", spec.ID, b.MaxFDDelta)
		}
		if b.MaxReadAmpRatio != 16.0 {
			t.Fatalf("%s MaxReadAmpRatio=%.2f want 16.0", spec.ID, b.MaxReadAmpRatio)
		}
		if b.MaxPeakMemoryBytes != 1<<30 {
			t.Fatalf("%s MaxPeakMemoryBytes=%d want 1GiB", spec.ID, b.MaxPeakMemoryBytes)
		}
		if b.MaxCloseDuration != 5*time.Second {
			t.Fatalf("%s MaxCloseDuration=%s want 5s", spec.ID, b.MaxCloseDuration)
		}
	}
}

func TestSealedLeafGenerationsSpan(t *testing.T) {
	if got := sealedLeafGenerationsSpan(0, 0); got != 0 {
		t.Fatalf("cur=0 init=0 got %d want 0", got)
	}
	if got := sealedLeafGenerationsSpan(5, 5); got != 0 {
		t.Fatalf("cur=5 init=5 got %d want 0", got)
	}
	if got := sealedLeafGenerationsSpan(150, 6); got != 144 {
		t.Fatalf("cur=150 init=6 got %d want 144", got)
	}
	if got := sealedLeafGenerationsSpan(130, 0); got != 129 {
		t.Fatalf("cur=130 init=0 got %d want 129", got)
	}
}

func TestEvaluateCaseInvariants_SoakNegativeControlsFailClosed(t *testing.T) {
	budgets := defaultSoakBudgets()
	healthy := func() CaseResult {
		return CaseResult{
			ID:                            CaseSoakAgedPlain200Gen,
			Mode:                          "soak_aged",
			Status:                        StatusPassed,
			WriteOpsCompleted:             220,
			TotalBytesWritten:             60 << 20,
			BGCompactionRuns:              20,
			BGCompactions:                 8,
			BGCompactionsDuringWrite:      6,
			SealedLeafGenerationsProduced: 148,
			PeakTotalBytes:                14 << 20,
			FinalTotalBytes:               5 << 20,
			LiveLogicalBytes:              3 << 20,
			PeakBloatRatio:                4.67,
			FinalBloatRatio:               1.67,
			PeakLeafVLogFiles:             30,
			FinalLeafVLogFiles:            10,
			CloseDurationMS:               85,
			ExpectedLiveCount:             768,
			ReopenLiveCount:               768,
			ExpectedChecksum:              "deadbeef",
			ReopenChecksum:                "deadbeef",
			ProcMetricsAvailable:          true,
			VMADelta:                      12,
			PeakVMACount:                  240,
			FDDelta:                       0,
			PeakFDCount:                   42,
			PeakRSSBytes:                  180 << 20,
			PeakHeapAllocBytes:            90 << 20,
			IOMetricsAvailable:            true,
			IOReadBytes:                   240 << 20,
			ReadAmpRatio:                  4.0,
		}
	}

	if err := EvaluateCaseInvariants(healthy(), budgets); err != nil {
		t.Fatalf("healthy soak case unexpectedly failed: %v", err)
	}

	// Gracefully skip read-amp check when /proc/self/io is unavailable (e.g. non-Linux or EACCES).
	noIO := healthy()
	noIO.IOMetricsAvailable = false
	noIO.ReadAmpRatio = 999.0
	if err := EvaluateCaseInvariants(noIO, budgets); err != nil {
		t.Fatalf("expected read-amp check to be skipped when IOMetricsAvailable=false, got: %v", err)
	}

	tests := []struct {
		name       string
		mutate     func(*CaseResult)
		wantSubstr string
	}{
		{
			name: "fewer_than_128_sealed_leaf_generations",
			mutate: func(r *CaseResult) {
				r.SealedLeafGenerationsProduced = 127
			},
			wantSubstr: "sealed_leaf_generations_produced=127 < min_sealed_leaf_generations=128",
		},
		{
			name: "bloat_above_2_20x",
			mutate: func(r *CaseResult) {
				r.FinalBloatRatio = 2.21
			},
			wantSubstr: "final_bloat_ratio=2.2100x > max_bloat_ratio=2.20x",
		},
		{
			name: "leaf_vlog_files_above_24",
			mutate: func(r *CaseResult) {
				r.FinalLeafVLogFiles = 25
			},
			wantSubstr: "final_leaf_vlog_files=25 > max_final_leaf_vlog_files=24",
		},
		{
			name: "absolute_vma_count_at_or_above_5000",
			mutate: func(r *CaseResult) {
				r.PeakVMACount = 5000
			},
			wantSubstr: "peak_vma_count=5000 >= max_peak_vma_count=5000",
		},
		{
			name: "fd_delta_above_32",
			mutate: func(r *CaseResult) {
				r.FDDelta = 33
			},
			wantSubstr: "fd_delta=33 > max_fd_delta=32",
		},
		{
			name: "close_latency_at_or_above_5s",
			mutate: func(r *CaseResult) {
				r.CloseDurationMS = 5000
			},
			wantSubstr: "close_duration_ms=5000 >= max_close_duration_ms=5000",
		},
		{
			name: "read_amp_overflow",
			mutate: func(r *CaseResult) {
				r.ReadAmpRatio = 16.5
			},
			wantSubstr: "read_amp_ratio=16.5000x > max_read_amp_ratio=16.00x",
		},
		{
			name: "bloat_just_above_2_20x_unrounded",
			mutate: func(r *CaseResult) {
				r.LiveLogicalBytes = 1_000_000
				r.PeakTotalBytes = 4_000_000
				r.FinalTotalBytes = 2_200_400
				r.FinalBloatRatio = exactRatio(r.FinalTotalBytes, r.LiveLogicalBytes)
			},
			wantSubstr: "final_bloat_ratio=2.2004x > max_bloat_ratio=2.20x",
		},
		{
			name: "read_amp_just_above_16x_unrounded",
			mutate: func(r *CaseResult) {
				r.TotalBytesWritten = 1_000_000
				r.IOReadBytes = 16_000_400
				r.ReadAmpRatio = exactRatio(r.IOReadBytes, r.TotalBytesWritten)
			},
			wantSubstr: "read_amp_ratio=16.0004x > max_read_amp_ratio=16.00x",
		},
		{
			name: "rss_overflow",
			mutate: func(r *CaseResult) {
				r.PeakRSSBytes = 1 << 30
			},
			wantSubstr: "peak_memory_bytes=",
		},
		{
			name: "heap_alloc_overflow",
			mutate: func(r *CaseResult) {
				r.PeakRSSBytes = 0
				r.PeakHeapAllocBytes = 1 << 30
			},
			wantSubstr: "peak_memory_bytes=",
		},
		{
			name: "insufficient_bg_compactions_during_writes",
			mutate: func(r *CaseResult) {
				r.BGCompactionsDuringWrite = 2
			},
			wantSubstr: "bg_compactions_during_writes=2 < min=3",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := healthy()
			tc.mutate(&r)
			err := EvaluateCaseInvariants(r, budgets)
			if err == nil {
				t.Fatalf("expected failure containing %q, got nil", tc.wantSubstr)
			}
			if !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Fatalf("error %q missing expected substring %q", err.Error(), tc.wantSubstr)
			}
		})
	}
}

func TestRenderSummaryMarkdown_IncludesSoakTelemetry(t *testing.T) {
	md := RenderSummaryMarkdown(Result{
		SchemaVersion: SchemaVersion,
		HeadSHA:       "abc1234",
		Subset:        SubsetSoak,
		GOOS:          "linux",
		GOARCH:        "amd64",
		CasesTotal:    1,
		CasesPassed:   1,
		DurationMS:    42000,
		Cases: []CaseResult{
			{
				ID:                            CaseSoakAgedPlain200Gen,
				Mode:                          "soak_aged",
				Status:                        StatusPassed,
				BGCompactions:                 6,
				BGCompactionsDuringWrite:      4,
				SealedLeafGenerationsProduced: 152,
				PeakBloatRatio:                4.1,
				FinalBloatRatio:               1.6,
				PeakLeafVLogFiles:             28,
				FinalLeafVLogFiles:            9,
				CloseDurationMS:               45,
				ExpectedLiveCount:             768,
				ReopenLiveCount:               768,
				ExpectedChecksum:              "ok",
				ReopenChecksum:                "ok",
				ProcMetricsAvailable:          true,
				VMADelta:                      8,
				FDDelta:                       0,
				PeakVMACount:                  215,
				PeakFDCount:                   39,
				PeakRSSBytes:                  160 << 20,
				PeakHeapAllocBytes:            64 << 20,
				IOMetricsAvailable:            true,
				ReadAmpRatio:                  2.4,
				DurationMS:                    42000,
			},
		},
	})
	for _, needle := range []string{
		"Aged-DB Soak & Resource Telemetry",
		CaseSoakAgedPlain200Gen,
		"| 152 |",
		"215 / 39",
		"2.40x",
	} {
		if !strings.Contains(md, needle) {
			t.Fatalf("soak markdown missing %q:\n%s", needle, md)
		}
	}
}

func TestObserveAndConvergeSoak_ExcludesPostWriterSettleGenerationsFromActiveFloor(t *testing.T) {
	origMinActive := soakMinActiveDuration
	origActive := soakActiveWindow
	origSettle := soakSettleWindow
	origPoll := soakPollInterval
	defer func() {
		soakMinActiveDuration = origMinActive
		soakActiveWindow = origActive
		soakSettleWindow = origSettle
		soakPollInterval = origPoll
	}()
	soakMinActiveDuration = 10 * time.Millisecond
	soakActiveWindow = 40 * time.Millisecond
	soakSettleWindow = 60 * time.Millisecond
	soakPollInterval = 10 * time.Millisecond

	dir := t.TempDir()
	budgets := defaultSoakBudgets()

	writerStopCh := make(chan struct{})
	writerDoneCh := make(chan struct{})
	var writerStopped atomic.Bool
	go func() {
		defer close(writerDoneCh)
		<-writerStopCh
		writerStopped.Store(true)
	}()

	var writeOps, liveBytes, totalWritten atomic.Int64
	writeOps.Store(budgets.MinWriteOps)
	liveBytes.Store(1 << 20)
	totalWritten.Store(8 << 20)

	statsFn := func() map[string]string {
		genID := uint64(128) // initialLeafGenID=1 -> 127 sealed generations during active writes
		if writerStopped.Load() {
			// Advance generation on the very first post-stop sample to prove
			// post-writer compaction seals cannot lift 127 -> 128.
			genID = 129
		}
		return map[string]string{
			"treedb.bg_storage_compact.runs":               "10",
			"treedb.bg_storage_compact.compactions":        "5",
			"treedb.bg_storage_compact.band":               "0",
			"treedb.leaf_generation.current_generation_id": fmt.Sprintf("%d", genID),
		}
	}

	res := CaseResult{
		ID:                CaseSoakAgedPlain200Gen,
		Mode:              "soak_aged",
		Status:            StatusPassed,
		ExpectedLiveCount: 1,
		ReopenLiveCount:   1,
		ExpectedChecksum:  "ok",
		ReopenChecksum:    "ok",
		PeakTotalBytes:    2 << 20,
		FinalTotalBytes:   1 << 20,
		FinalBloatRatio:   1.0,
		CloseDurationMS:   10,
	}
	err := observeAndConvergeSoak(
		context.Background(),
		dir,
		budgets,
		statsFn,
		0,
		1,
		&writeOps,
		&liveBytes,
		&totalWritten,
		func() error { return nil },
		writerStopCh,
		writerDoneCh,
		&res,
	)
	if err != nil {
		t.Fatalf("observeAndConvergeSoak: %v", err)
	}
	if res.SealedLeafGenerationsProduced != 127 {
		t.Fatalf("SealedLeafGenerationsProduced=%d, want 127 (must exclude post-writer settle seal)", res.SealedLeafGenerationsProduced)
	}
	res.LiveLogicalBytes = 1 << 20
	res.PeakTotalBytes = 2 << 20
	res.FinalTotalBytes = 1 << 20
	res.FinalBloatRatio = 1.0
	invErr := EvaluateCaseInvariants(res, budgets)
	if invErr == nil || !strings.Contains(invErr.Error(), "sealed_leaf_generations_produced=127 < min_sealed_leaf_generations=128") {
		t.Fatalf("expected EvaluateCaseInvariants failure for 127 < 128, got: %v", invErr)
	}
}
