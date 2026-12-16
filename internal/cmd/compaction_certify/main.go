// Command compaction_certify executes TreeDB's standalone continuous-writer
// compaction liveness & convergence certification suite.
package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"treedb.dev/internal/compactioncert"
)

func main() {
	var (
		subset          string
		outDir          string
		summaryJSONPath string
		summaryMDPath   string
		caseTimeout     time.Duration
		repoRoot        string
	)
	flag.StringVar(&subset, "subset", "all", `certification subset: "smoke" or "all"`)
	flag.StringVar(&outDir, "out", "", "optional output directory for per-case working directories")
	flag.StringVar(&summaryJSONPath, "summary-json", "", "optional path to write structured JSON summary")
	flag.StringVar(&summaryMDPath, "summary-md", "", "optional path to write Markdown summary")
	flag.DurationVar(&caseTimeout, "case-timeout", compactioncert.DefaultCaseTimeout, "per-case wall-clock timeout")
	flag.StringVar(&repoRoot, "repo-root", ".", "repository root used to record git HEAD SHA in summaries")
	flag.Parse()

	result, err := compactioncert.Run(compactioncert.Config{
		Subset:          subset,
		OutputDir:       outDir,
		SummaryJSONPath: summaryJSONPath,
		SummaryMDPath:   summaryMDPath,
		CaseTimeout:     caseTimeout,
		RepoRoot:        repoRoot,
	})

	fmt.Printf("compaction_certify: sha=%s subset=%s passed=%d/%d skipped=%d failed=%d duration_ms=%d\n",
		result.HeadSHA,
		result.Subset,
		result.CasesPassed,
		result.CasesTotal,
		result.CasesSkipped,
		result.CasesFailed,
		result.DurationMS,
	)
	for _, c := range result.Cases {
		fmt.Printf("  case=%s status=%s runs=%d bg_compactions=%d(during_writes=%d) band=%d no_progress=%d stale_audit=%d backoff=%v ratio=%.2fx->%.2fx leaf_files=%d->%d vlog_files=%d close_ms=%d parity=%d/%d duration_ms=%d",
			c.ID, c.Status, c.BGCompactionRuns, c.BGCompactions, c.BGCompactionsDuringWrite, c.LastBGBand,
			c.NoProgressStreak, c.StaleAuditStreak, c.BackoffUntilUnix > 0,
			c.PeakBloatRatio, c.FinalBloatRatio,
			c.PeakLeafVLogFiles, c.FinalLeafVLogFiles, c.FinalValueVLogFiles,
			c.CloseDurationMS, c.ReopenLiveCount, c.ExpectedLiveCount, c.DurationMS,
		)
		if c.LastBGErr != "" {
			fmt.Printf(" last_bg_err=%q", c.LastBGErr)
		}
		if c.ProcMetricsAvailable {
			fmt.Printf(" vma_delta=%+d fd_delta=%+d", c.VMADelta, c.FDDelta)
		}
		if c.Error != "" {
			fmt.Printf(" err=%q", c.Error)
		}
		fmt.Println()
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "compaction_certify FAILED: %v\n", err)
		os.Exit(1)
	}
	if result.CasesFailed > 0 || result.CasesSkipped > 0 || result.CasesPassed != result.CasesTotal {
		fmt.Fprintf(os.Stderr, "compaction_certify FAILED: incomplete pass count (%d/%d passed, %d skipped, %d failed)\n",
			result.CasesPassed, result.CasesTotal, result.CasesSkipped, result.CasesFailed)
		os.Exit(1)
	}
}
