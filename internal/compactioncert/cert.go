package compactioncert

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"treedb.dev/internal/valuelog"
)

const (
	// SchemaVersion identifies the JSON summary schema emitted by compactioncert.
	SchemaVersion = "treedb-compaction-certify/v1"

	// SubsetSmoke runs the fast 2-case PR CI smoke subset.
	SubsetSmoke = "smoke"
	// SubsetAll runs the full 5-case continuous-writer certification subset.
	SubsetAll = "all"
	// SubsetSoak runs the compressed 128+-generation aged-DB nightly soak subset.
	SubsetSoak = "soak"

	// DefaultCaseTimeout is the default per-scenario wall-clock budget for smoke/all.
	DefaultCaseTimeout = 90 * time.Second
	// DefaultSoakCaseTimeout is the default per-scenario wall-clock budget for soak.
	DefaultSoakCaseTimeout = 210 * time.Second

	StatusPassed  = "passed"
	StatusFailed  = "failed"
	StatusSkipped = "skipped"
)

var (
	// ErrInvalidSubset is returned when an unknown subset name is requested.
	ErrInvalidSubset = errors.New("compactioncert: invalid subset")
	// ErrCaseFailed is returned when one or more certification cases fail.
	ErrCaseFailed = errors.New("compactioncert: case failed")
	// ErrCaseSkipped is returned when any certification case is skipped (zero-skip policy).
	ErrCaseSkipped = errors.New("compactioncert: case skipped")
)

type procSnapshot struct {
	Available    bool
	VMACount     int
	FDCount      int
	RSSBytes     int64
	IOAvailable  bool
	IOReadBytes  int64
	IOWriteBytes int64
}

type diskMetrics struct {
	StorageBytes   int64
	WALBytes       int64
	TotalDirBytes  int64
	LeafVLogFiles  int
	ValueVLogFiles int
}

// Config configures a compaction certification run.
type Config struct {
	Subset          string
	OutputDir       string
	SummaryJSONPath string
	SummaryMDPath   string
	CaseTimeout     time.Duration
	RepoRoot        string
}

// CaseBudgets defines deterministic pass/fail ceilings and liveness floors for a case.
type CaseBudgets struct {
	MinWriteOps                  int64         `json:"min_write_ops"`
	MinBGCompactions             uint64        `json:"min_bg_compactions"`
	MinBGCompactionsDuringWrites uint64        `json:"min_bg_compactions_during_writes"`
	MinSealedLeafGenerations     uint64        `json:"min_sealed_leaf_generations,omitempty"`
	MaxFinalBloatRatio           float64       `json:"max_final_bloat_ratio"`
	RequireMaterialDrop          bool          `json:"require_material_drop"`
	MaxFinalLeafVLogFiles        int           `json:"max_final_leaf_vlog_files"`
	MaxCloseDuration             time.Duration `json:"max_close_duration_ns"`
	MaxVMADelta                  int           `json:"max_vma_delta"`
	MaxPeakVMACount              int           `json:"max_peak_vma_count,omitempty"`
	MaxFDDelta                   int           `json:"max_fd_delta"`
	MaxReadAmpRatio              float64       `json:"max_read_amp_ratio,omitempty"`
	MaxPeakMemoryBytes           int64         `json:"max_peak_memory_bytes,omitempty"`
}

// ScenarioSpec describes one deterministic certification scenario.
type ScenarioSpec struct {
	ID          string      `json:"id"`
	Mode        string      `json:"mode"`
	Encrypted   bool        `json:"encrypted"`
	Smoke       bool        `json:"smoke"`
	Description string      `json:"description"`
	Budgets     CaseBudgets `json:"budgets"`
}

// CaseResult holds structured execution telemetry and pass/fail status for one scenario.
type CaseResult struct {
	ID                            string  `json:"id"`
	Mode                          string  `json:"mode"`
	Encrypted                     bool    `json:"encrypted"`
	Status                        string  `json:"status"`
	DurationMS                    int64   `json:"duration_ms"`
	WriteOpsCompleted             int64   `json:"write_ops_completed"`
	TotalBytesWritten             int64   `json:"total_bytes_written"`
	BGCompactionRuns              uint64  `json:"bg_compaction_runs"`
	BGCompactions                 uint64  `json:"bg_compactions"`
	BGCompactionsDuringWrite      uint64  `json:"bg_compactions_during_writes"`
	SealedLeafGenerationsProduced uint64  `json:"sealed_leaf_generations_produced,omitempty"`
	PeakTotalBytes                int64   `json:"peak_total_bytes"`
	FinalTotalBytes               int64   `json:"final_total_bytes"`
	WALBytes                      int64   `json:"wal_bytes"`
	LiveLogicalBytes              int64   `json:"live_logical_bytes"`
	PeakBloatRatio                float64 `json:"peak_bloat_ratio"`
	FinalBloatRatio               float64 `json:"final_bloat_ratio"`
	MaxBloatRatioCeiling          float64 `json:"max_bloat_ratio_ceiling"`
	ReclaimedBytes                int64   `json:"reclaimed_bytes"`
	PeakLeafVLogFiles             int     `json:"peak_leaf_vlog_files"`
	FinalLeafVLogFiles            int     `json:"final_leaf_vlog_files"`
	MaxLeafVLogFilesCeiling       int     `json:"max_leaf_vlog_files_ceiling"`
	FinalValueVLogFiles           int     `json:"final_value_vlog_files"`
	CloseDurationMS               int64   `json:"close_duration_ms"`
	ExpectedLiveCount             int     `json:"expected_live_count"`
	ReopenLiveCount               int     `json:"reopen_live_count"`
	ExpectedChecksum              string  `json:"expected_checksum,omitempty"`
	ReopenChecksum                string  `json:"reopen_checksum,omitempty"`
	ProcMetricsAvailable          bool    `json:"proc_metrics_available"`
	VMADelta                      int     `json:"vma_delta"`
	FDDelta                       int     `json:"fd_delta"`
	PeakVMACount                  int     `json:"peak_vma_count,omitempty"`
	PeakFDCount                   int     `json:"peak_fd_count,omitempty"`
	PeakRSSBytes                  int64   `json:"peak_rss_bytes,omitempty"`
	PeakHeapAllocBytes            int64   `json:"peak_heap_alloc_bytes,omitempty"`
	IOMetricsAvailable            bool    `json:"io_metrics_available,omitempty"`
	IOReadBytes                   int64   `json:"io_read_bytes,omitempty"`
	ReadAmpRatio                  float64 `json:"read_amp_ratio,omitempty"`
	MaxVMADeltaCeiling            int     `json:"max_vma_delta_ceiling"`
	MaxFDDeltaCeiling             int     `json:"max_fd_delta_ceiling"`
	LastBGBand                    int     `json:"last_bg_band"`
	NoProgressStreak              uint64  `json:"no_progress_streak"`
	StaleAuditStreak              uint64  `json:"stale_audit_streak"`
	BackoffUntilUnix              int64   `json:"backoff_until_unix,omitempty"`
	LastBGErr                     string  `json:"last_bg_err,omitempty"`
	Error                         string  `json:"error,omitempty"`
}

// Result summarizes an entire compaction certification run.
type Result struct {
	SchemaVersion string       `json:"schema_version"`
	HeadSHA       string       `json:"head_sha"`
	Subset        string       `json:"subset"`
	GOOS          string       `json:"goos"`
	GOARCH        string       `json:"goarch"`
	CasesTotal    int          `json:"cases_total"`
	CasesPassed   int          `json:"cases_passed"`
	CasesSkipped  int          `json:"cases_skipped"`
	CasesFailed   int          `json:"cases_failed"`
	DurationMS    int64        `json:"duration_ms"`
	OutputDir     string       `json:"output_dir,omitempty"`
	Cases         []CaseResult `json:"cases"`
}

// scenarioRunnerFn is an unexported seam for deterministic timeout testing.
var scenarioRunnerFn = runScenario

// Run executes the requested scenario subset, verifies all hard invariants,
// optionally emits JSON/Markdown summaries, and returns a non-nil error if any
// case fails or is skipped.
func Run(cfg Config) (Result, error) {
	subset := strings.TrimSpace(strings.ToLower(cfg.Subset))
	if subset == "" {
		subset = "all"
	}
	scenarios, err := ScenariosForSubset(subset)
	if err != nil {
		return Result{}, err
	}

	caseTimeout := cfg.CaseTimeout
	if caseTimeout <= 0 {
		if subset == SubsetSoak {
			caseTimeout = DefaultSoakCaseTimeout
		} else {
			caseTimeout = DefaultCaseTimeout
		}
	}

	workRoot := strings.TrimSpace(cfg.OutputDir)
	cleanupWorkRoot := false
	if workRoot == "" {
		workRoot, err = os.MkdirTemp("", "treedb-compaction-certify-*")
		if err != nil {
			return Result{}, fmt.Errorf("compactioncert: create temp dir: %w", err)
		}
		cleanupWorkRoot = true
	} else {
		if err := os.MkdirAll(workRoot, 0o755); err != nil {
			return Result{}, fmt.Errorf("compactioncert: create output dir %q: %w", workRoot, err)
		}
	}
	anyTimedOut := false
	if cleanupWorkRoot {
		defer func() {
			if !anyTimedOut {
				_ = os.RemoveAll(workRoot)
			}
		}()
	}

	start := time.Now()
	result := Result{
		SchemaVersion: SchemaVersion,
		HeadSHA:       resolveHeadSHA(cfg.RepoRoot),
		Subset:        subset,
		GOOS:          runtime.GOOS,
		GOARCH:        runtime.GOARCH,
		CasesTotal:    len(scenarios),
		Cases:         make([]CaseResult, 0, len(scenarios)),
	}
	if !cleanupWorkRoot {
		result.OutputDir = workRoot
	}

	var runErrs []error
	for _, spec := range scenarios {
		caseDir := filepath.Join(workRoot, spec.ID)
		if err := os.RemoveAll(caseDir); err != nil {
			return result, fmt.Errorf("compactioncert: clean case dir %q: %w", caseDir, err)
		}
		if err := os.MkdirAll(caseDir, 0o755); err != nil {
			return result, fmt.Errorf("compactioncert: create case dir %q: %w", caseDir, err)
		}

		caseCtx, cancel := context.WithTimeout(context.Background(), caseTimeout)
		caseStart := time.Now()
		done := make(chan CaseResult, 1)
		runner := scenarioRunnerFn
		go func() {
			done <- runner(caseCtx, spec, caseDir)
		}()

		var (
			caseRes  CaseResult
			timedOut bool
		)
		select {
		case caseRes = <-done:
		case <-caseCtx.Done():
			timedOut = true
			anyTimedOut = true
			caseRes = CaseResult{
				ID:                      spec.ID,
				Mode:                    spec.Mode,
				Encrypted:               spec.Encrypted,
				Status:                  StatusFailed,
				DurationMS:              time.Since(caseStart).Milliseconds(),
				MaxBloatRatioCeiling:    spec.Budgets.MaxFinalBloatRatio,
				MaxLeafVLogFilesCeiling: spec.Budgets.MaxFinalLeafVLogFiles,
				MaxVMADeltaCeiling:      spec.Budgets.MaxVMADelta,
				MaxFDDeltaCeiling:       spec.Budgets.MaxFDDelta,
				Error:                   fmt.Sprintf("case_timeout_exceeded: case %q exceeded %s (%v)", spec.ID, caseTimeout, caseCtx.Err()),
			}
		}
		cancel()

		if !timedOut {
			effectiveBudgets := spec.Budgets
			if raceDetectorEnabled {
				// Under Go's -race detector, ThreadSanitizer maps shadow-memory VMAs in
				// /proc/self/maps unrelated to TreeDB mmaps. Keep FD, bloat, leaf-file,
				// close-latency, read-amp, memory, and parity checks strictly enforced
				// under -race while enforcing VMA ceilings on all non-race / CGO_ENABLED=0 runs.
				effectiveBudgets.MaxVMADelta = 0
				effectiveBudgets.MaxPeakVMACount = 0
				caseRes.MaxVMADeltaCeiling = 0
			}

			if invErr := EvaluateCaseInvariants(caseRes, effectiveBudgets); invErr != nil {
				if caseRes.Status != StatusSkipped {
					caseRes.Status = StatusFailed
				}
				if caseRes.Error == "" {
					caseRes.Error = invErr.Error()
				} else if !strings.Contains(caseRes.Error, invErr.Error()) {
					caseRes.Error = caseRes.Error + "; " + invErr.Error()
				}
			} else {
				caseRes.Status = StatusPassed
			}
		}

		switch caseRes.Status {
		case StatusPassed:
			result.CasesPassed++
		case StatusSkipped:
			result.CasesSkipped++
			runErrs = append(runErrs, fmt.Errorf("%w: %s: %s", ErrCaseSkipped, caseRes.ID, caseRes.Error))
		default:
			result.CasesFailed++
			runErrs = append(runErrs, fmt.Errorf("%w: %s: %s", ErrCaseFailed, caseRes.ID, caseRes.Error))
		}
		result.Cases = append(result.Cases, caseRes)

		// Clean per-case DB directory when not retaining explicit output artifacts,
		// skipping cleanup if the timed-out goroutine may still own open handles.
		if cleanupWorkRoot && !timedOut {
			_ = os.RemoveAll(caseDir)
		}
	}

	result.DurationMS = time.Since(start).Milliseconds()

	if path := strings.TrimSpace(cfg.SummaryJSONPath); path != "" {
		if err := WriteSummaryJSON(path, result); err != nil {
			runErrs = append(runErrs, err)
		}
	}
	if path := strings.TrimSpace(cfg.SummaryMDPath); path != "" {
		if err := WriteSummaryMarkdown(path, result); err != nil {
			runErrs = append(runErrs, err)
		}
	}

	return result, errors.Join(runErrs...)
}

// EvaluateCaseInvariants verifies every deterministic liveness, convergence,
// resource-leak, close-latency, and data-parity invariant for a single case.
func EvaluateCaseInvariants(res CaseResult, budgets CaseBudgets) error {
	var errs []error
	if res.Status == StatusSkipped {
		errs = append(errs, fmt.Errorf("%w: case %q was skipped", ErrCaseSkipped, res.ID))
	}
	if res.Error != "" {
		errs = append(errs, fmt.Errorf("execution error: %s", res.Error))
	}
	if budgets.MinWriteOps > 0 && res.WriteOpsCompleted < budgets.MinWriteOps {
		errs = append(errs, fmt.Errorf("write_ops_completed=%d < min_write_ops=%d", res.WriteOpsCompleted, budgets.MinWriteOps))
	}
	if res.BGCompactionRuns == 0 {
		errs = append(errs, fmt.Errorf("bg_compaction_runs=0 (background storage maintenance worker never executed)"))
	}
	if budgets.MinBGCompactions > 0 && res.BGCompactions < budgets.MinBGCompactions {
		errs = append(errs, fmt.Errorf("bg_compactions=%d < min_bg_compactions=%d (compaction starved)", res.BGCompactions, budgets.MinBGCompactions))
	}
	if budgets.MinBGCompactionsDuringWrites > 0 && res.BGCompactionsDuringWrite < budgets.MinBGCompactionsDuringWrites {
		errs = append(errs, fmt.Errorf("bg_compactions_during_writes=%d < min=%d (compaction did not complete while continuous writes were active)", res.BGCompactionsDuringWrite, budgets.MinBGCompactionsDuringWrites))
	}
	if budgets.MinSealedLeafGenerations > 0 && res.SealedLeafGenerationsProduced < budgets.MinSealedLeafGenerations {
		errs = append(errs, fmt.Errorf("sealed_leaf_generations_produced=%d < min_sealed_leaf_generations=%d", res.SealedLeafGenerationsProduced, budgets.MinSealedLeafGenerations))
	}
	if res.LiveLogicalBytes <= 0 {
		errs = append(errs, fmt.Errorf("live_logical_bytes=%d must be > 0", res.LiveLogicalBytes))
	}
	if res.FinalTotalBytes <= 0 {
		errs = append(errs, fmt.Errorf("final_total_bytes=%d must be > 0", res.FinalTotalBytes))
	}
	if budgets.MaxFinalBloatRatio > 0 {
		finalBloat := res.FinalBloatRatio
		if exact := exactRatio(res.FinalTotalBytes, res.LiveLogicalBytes); exact > finalBloat {
			finalBloat = exact
		}
		if math.IsNaN(finalBloat) || math.IsInf(finalBloat, 0) || finalBloat <= 0 {
			errs = append(errs, fmt.Errorf("invalid final_bloat_ratio=%v", res.FinalBloatRatio))
		} else if finalBloat > budgets.MaxFinalBloatRatio {
			errs = append(errs, fmt.Errorf("final_bloat_ratio=%.4fx > max_bloat_ratio=%.2fx (final=%dB live=%dB)", finalBloat, budgets.MaxFinalBloatRatio, res.FinalTotalBytes, res.LiveLogicalBytes))
		}
	}
	if budgets.RequireMaterialDrop {
		// Compaction must materially reduce disk footprint from its observed peak
		// (unless background compaction was so responsive that total disk never
		// exceeded 1.35x live data even while writing multiple generations).
		materialDrop := res.PeakTotalBytes > res.FinalTotalBytes && res.PeakBloatRatio > res.FinalBloatRatio
		tightThroughout := res.BGCompactions > 0 && res.TotalBytesWritten >= 3*res.LiveLogicalBytes && res.PeakBloatRatio <= 1.35 && res.FinalBloatRatio <= 1.35
		if !materialDrop && !tightThroughout {
			errs = append(errs, fmt.Errorf("disk bloat did not drop materially: peak=%dB (%.2fx) final=%dB (%.2fx) written=%dB",
				res.PeakTotalBytes, res.PeakBloatRatio, res.FinalTotalBytes, res.FinalBloatRatio, res.TotalBytesWritten))
		}
	}
	if budgets.MaxFinalLeafVLogFiles > 0 && res.FinalLeafVLogFiles > budgets.MaxFinalLeafVLogFiles {
		errs = append(errs, fmt.Errorf("final_leaf_vlog_files=%d > max_final_leaf_vlog_files=%d", res.FinalLeafVLogFiles, budgets.MaxFinalLeafVLogFiles))
	}
	if budgets.MaxCloseDuration > 0 && res.CloseDurationMS >= budgets.MaxCloseDuration.Milliseconds() {
		errs = append(errs, fmt.Errorf("close_duration_ms=%d >= max_close_duration_ms=%d", res.CloseDurationMS, budgets.MaxCloseDuration.Milliseconds()))
	}
	if res.ExpectedLiveCount <= 0 || res.ReopenLiveCount != res.ExpectedLiveCount {
		errs = append(errs, fmt.Errorf("reopen_live_count=%d != expected_live_count=%d", res.ReopenLiveCount, res.ExpectedLiveCount))
	}
	if res.ExpectedChecksum == "" || res.ReopenChecksum != res.ExpectedChecksum {
		errs = append(errs, fmt.Errorf("reopen_checksum=%q != expected_checksum=%q", res.ReopenChecksum, res.ExpectedChecksum))
	}
	if res.ProcMetricsAvailable {
		if budgets.MaxVMADelta > 0 && res.VMADelta > budgets.MaxVMADelta {
			errs = append(errs, fmt.Errorf("vma_delta=%d > max_vma_delta=%d", res.VMADelta, budgets.MaxVMADelta))
		}
		if budgets.MaxPeakVMACount > 0 && res.PeakVMACount >= budgets.MaxPeakVMACount {
			errs = append(errs, fmt.Errorf("peak_vma_count=%d >= max_peak_vma_count=%d", res.PeakVMACount, budgets.MaxPeakVMACount))
		}
		if budgets.MaxFDDelta > 0 && res.FDDelta > budgets.MaxFDDelta {
			errs = append(errs, fmt.Errorf("fd_delta=%d > max_fd_delta=%d", res.FDDelta, budgets.MaxFDDelta))
		}
	}
	if budgets.MaxReadAmpRatio > 0 && res.IOMetricsAvailable {
		readAmp := res.ReadAmpRatio
		if exact := exactRatio(res.IOReadBytes, res.TotalBytesWritten); exact > readAmp {
			readAmp = exact
		}
		if math.IsNaN(readAmp) || math.IsInf(readAmp, 0) || readAmp < 0 {
			errs = append(errs, fmt.Errorf("invalid read_amp_ratio=%v", res.ReadAmpRatio))
		} else if readAmp > budgets.MaxReadAmpRatio {
			errs = append(errs, fmt.Errorf("read_amp_ratio=%.4fx > max_read_amp_ratio=%.2fx (io_read=%dB written=%dB)", readAmp, budgets.MaxReadAmpRatio, res.IOReadBytes, res.TotalBytesWritten))
		}
	}
	if budgets.MaxPeakMemoryBytes > 0 {
		peakMem := res.PeakRSSBytes
		if res.PeakHeapAllocBytes > peakMem {
			peakMem = res.PeakHeapAllocBytes
		}
		if peakMem >= budgets.MaxPeakMemoryBytes {
			errs = append(errs, fmt.Errorf("peak_memory_bytes=%d >= max_peak_memory_bytes=%d (rss=%dB heap_alloc=%dB)", peakMem, budgets.MaxPeakMemoryBytes, res.PeakRSSBytes, res.PeakHeapAllocBytes))
		}
	}
	return errors.Join(errs...)
}

// WriteSummaryJSON writes Result as indented JSON to path.
func WriteSummaryJSON(path string, result Result) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("compactioncert: create summary json dir: %w", err)
	}
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return fmt.Errorf("compactioncert: marshal summary json: %w", err)
	}
	if err := os.WriteFile(path, append(data, '\n'), 0o600); err != nil {
		return fmt.Errorf("compactioncert: write summary json: %w", err)
	}
	return nil
}

// RenderSummaryMarkdown formats Result as a deterministic Markdown report.
func RenderSummaryMarkdown(result Result) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "# TreeDB Continuous-Writer Compaction Certification Summary\n\n")
	fmt.Fprintf(&sb, "- Schema: `%s`\n", result.SchemaVersion)
	fmt.Fprintf(&sb, "- Head SHA: `%s`\n", result.HeadSHA)
	fmt.Fprintf(&sb, "- Subset: `%s` (`%s/%s`)\n", result.Subset, result.GOOS, result.GOARCH)
	fmt.Fprintf(&sb, "- Results: **%d/%d passed**, %d skipped, %d failed\n", result.CasesPassed, result.CasesTotal, result.CasesSkipped, result.CasesFailed)
	fmt.Fprintf(&sb, "- Duration: %d ms\n\n", result.DurationMS)
	fmt.Fprintf(&sb, "| Case ID | Mode | Enc | Status | BG Compactions (During Writes) | Peak->Final Ratio | Leaf VLog Files | Close (ms) | VMA/FD Delta | Parity | Duration (ms) |\n")
	fmt.Fprintf(&sb, "| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: |\n")
	for _, c := range result.Cases {
		enc := "plain"
		if c.Encrypted {
			enc = "aead"
		}
		procCol := "n/a"
		if c.ProcMetricsAvailable {
			procCol = fmt.Sprintf("%+d/%+d", c.VMADelta, c.FDDelta)
		}
		parity := "fail"
		if c.ExpectedLiveCount > 0 && c.ReopenLiveCount == c.ExpectedLiveCount && c.ExpectedChecksum != "" && c.ReopenChecksum == c.ExpectedChecksum {
			parity = fmt.Sprintf("ok (%d)", c.ReopenLiveCount)
		}
		fmt.Fprintf(&sb, "| `%s` | `%s` | `%s` | `%s` | %d (%d) | %.2fx -> %.2fx | %d -> %d | %d | %s | %s | %d |\n",
			c.ID, c.Mode, enc, c.Status,
			c.BGCompactions, c.BGCompactionsDuringWrite,
			c.PeakBloatRatio, c.FinalBloatRatio,
			c.PeakLeafVLogFiles, c.FinalLeafVLogFiles,
			c.CloseDurationMS, procCol, parity, c.DurationMS)
	}
	hasSoakMetrics := result.Subset == SubsetSoak
	if !hasSoakMetrics {
		for _, c := range result.Cases {
			if c.SealedLeafGenerationsProduced > 0 || c.PeakVMACount > 0 || c.IOMetricsAvailable {
				hasSoakMetrics = true
				break
			}
		}
	}
	if hasSoakMetrics && len(result.Cases) > 0 {
		fmt.Fprintf(&sb, "\n### Aged-DB Soak & Resource Telemetry\n\n")
		fmt.Fprintf(&sb, "| Case ID | Sealed Leaf Gens | Peak VMA / FD | Peak RSS (MiB) | Peak Heap (MiB) | Read-Amp |\n")
		fmt.Fprintf(&sb, "| --- | ---: | ---: | ---: | ---: | ---: |\n")
		for _, c := range result.Cases {
			vmaFD := "n/a"
			if c.ProcMetricsAvailable {
				vmaFD = fmt.Sprintf("%d / %d", c.PeakVMACount, c.PeakFDCount)
			}
			rssCol := "n/a"
			if c.PeakRSSBytes > 0 {
				rssCol = fmt.Sprintf("%.1f", float64(c.PeakRSSBytes)/float64(1<<20))
			}
			heapCol := "n/a"
			if c.PeakHeapAllocBytes > 0 {
				heapCol = fmt.Sprintf("%.1f", float64(c.PeakHeapAllocBytes)/float64(1<<20))
			}
			readAmpCol := "n/a"
			if c.IOMetricsAvailable {
				readAmpCol = fmt.Sprintf("%.2fx", c.ReadAmpRatio)
			}
			fmt.Fprintf(&sb, "| `%s` | %d | %s | %s | %s | %s |\n",
				c.ID, c.SealedLeafGenerationsProduced, vmaFD, rssCol, heapCol, readAmpCol)
		}
	}
	var failedCases []CaseResult
	for _, c := range result.Cases {
		if c.Status != StatusPassed {
			failedCases = append(failedCases, c)
		}
	}
	if len(failedCases) > 0 {
		fmt.Fprintf(&sb, "\n## Failures\n\n")
		for _, c := range failedCases {
			fmt.Fprintf(&sb, "- `%s` (`%s`): %s\n", c.ID, c.Status, c.Error)
		}
	}
	return sb.String()
}

// WriteSummaryMarkdown writes Result as Markdown to path.
func WriteSummaryMarkdown(path string, result Result) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("compactioncert: create summary md dir: %w", err)
	}
	if err := os.WriteFile(path, []byte(RenderSummaryMarkdown(result)), 0o600); err != nil {
		return fmt.Errorf("compactioncert: write summary md: %w", err)
	}
	return nil
}

func resolveHeadSHA(repoRoot string) string {
	dir := strings.TrimSpace(repoRoot)
	if dir == "" {
		dir = "."
	}
	cmd := exec.Command("git", "rev-parse", "HEAD")
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		return "unknown"
	}
	sha := strings.TrimSpace(string(out))
	if sha == "" {
		return "unknown"
	}
	return sha
}

func measureStorageDir(dir string) (diskMetrics, error) {
	const maxRetryDelay = 200 * time.Millisecond
	cleanRoot := filepath.Clean(dir)
	for delay := 25 * time.Millisecond; ; delay *= 2 {
		metrics, err := measureStorageDirOnce(cleanRoot)
		if delay > maxRetryDelay || !isRetirementSampleSharingViolation(cleanRoot, err) {
			return metrics, err
		}
		// Windows directory enumeration can overlap the DELETE handle used
		// to finish retirement. Retry the complete sample so every file
		// still on disk is counted and a lasting conflict fails the sample.
		time.Sleep(delay)
	}
}

func isRetirementSampleSharingViolation(root string, err error) bool {
	const windowsSharingViolation = syscall.Errno(32)
	if runtime.GOOS != "windows" || !errors.Is(err, windowsSharingViolation) {
		return false
	}
	var pathErr *os.PathError
	if !errors.As(err, &pathErr) || pathErr.Op != "open" {
		return false
	}
	parent, name := filepath.Dir(pathErr.Path), filepath.Base(pathErr.Path)
	return (parent == filepath.Join(root, "leaf_vlog") || parent == filepath.Join(root, "value_vlog")) &&
		valuelog.IsStableDeleteQuarantineName(name)
}

func measureStorageDirOnce(cleanRoot string) (diskMetrics, error) {
	var m diskMetrics
	err := filepath.WalkDir(cleanRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, os.ErrNotExist) {
				return nil
			}
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		rel, err := filepath.Rel(cleanRoot, path)
		if err != nil {
			return nil
		}
		relSlash := filepath.ToSlash(rel)
		size := info.Size()
		m.TotalDirBytes += size

		switch {
		case strings.HasPrefix(relSlash, "wal/"):
			m.WALBytes += size
		case strings.HasPrefix(relSlash, "leaf_vlog/"):
			m.StorageBytes += size
			if strings.HasSuffix(d.Name(), ".log") {
				m.LeafVLogFiles++
			}
		case strings.HasPrefix(relSlash, "value_vlog/"):
			m.StorageBytes += size
			if strings.HasSuffix(d.Name(), ".log") {
				m.ValueVLogFiles++
			}
		case strings.HasPrefix(relSlash, "column_assets/"):
			m.StorageBytes += size
		case relSlash == "index.db":
			m.StorageBytes += size
		}
		return nil
	})
	return m, err
}

func computeMapChecksum(data map[string][]byte) (string, int64) {
	keys := make([]string, 0, len(data))
	for k := range data {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	h := sha256.New()
	var liveBytes int64
	var lenBuf [8]byte
	for _, k := range keys {
		v := data[k]
		liveBytes += int64(len(k)) + int64(len(v))
		putUint64LE(lenBuf[:], uint64(len(k)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write([]byte(k))
		putUint64LE(lenBuf[:], uint64(len(v)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write(v)
	}
	return hex.EncodeToString(h.Sum(nil)), liveBytes
}

func putUint64LE(b []byte, v uint64) {
	b[0] = byte(v)
	b[1] = byte(v >> 8)
	b[2] = byte(v >> 16)
	b[3] = byte(v >> 24)
	b[4] = byte(v >> 32)
	b[5] = byte(v >> 40)
	b[6] = byte(v >> 48)
	b[7] = byte(v >> 56)
}

func parseStatUint64(stats map[string]string, key string) uint64 {
	if stats == nil {
		return 0
	}
	v, err := strconv.ParseUint(strings.TrimSpace(stats[key]), 10, 64)
	if err != nil {
		return 0
	}
	return v
}

func parseStatInt(stats map[string]string, key string) int {
	if stats == nil {
		return 0
	}
	v, err := strconv.Atoi(strings.TrimSpace(stats[key]))
	if err != nil {
		return 0
	}
	return v
}

func exactRatio(num, denom int64) float64 {
	if num <= 0 || denom <= 0 {
		return 0
	}
	return float64(num) / float64(denom)
}
