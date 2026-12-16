// Command compaction_certify executes TreeDB's standalone continuous-writer
// compaction liveness & convergence certification suite.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"treedb.dev/internal/compactioncert"
)

var runCertifyFn = compactioncert.Run

func runCLI(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("compaction_certify", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		subset          string
		outDir          string
		summaryJSONPath string
		summaryMDPath   string
		caseTimeout     time.Duration
		repoRoot        string
	)
	fs.StringVar(&subset, "subset", compactioncert.SubsetAll, `certification subset: "smoke", "all", or "soak"`)
	fs.StringVar(&outDir, "out", "", "optional output directory for per-case working directories")
	fs.StringVar(&summaryJSONPath, "summary-json", "", "optional path to write structured JSON summary")
	fs.StringVar(&summaryMDPath, "summary-md", "", "optional path to write Markdown summary")
	fs.DurationVar(&caseTimeout, "case-timeout", 0, "per-case wall-clock timeout (0 uses subset default: 90s for smoke/all, 3m30s for soak)")
	fs.StringVar(&repoRoot, "repo-root", ".", "repository root used to record git HEAD SHA in summaries")

	if err := fs.Parse(args); err != nil {
		return 2
	}

	result, err := runCertifyFn(compactioncert.Config{
		Subset:          subset,
		OutputDir:       outDir,
		SummaryJSONPath: summaryJSONPath,
		SummaryMDPath:   summaryMDPath,
		CaseTimeout:     caseTimeout,
		RepoRoot:        repoRoot,
	})

	fmt.Fprintf(stdout, "compaction_certify: sha=%s subset=%s passed=%d/%d skipped=%d failed=%d duration_ms=%d\n",
		result.HeadSHA,
		result.Subset,
		result.CasesPassed,
		result.CasesTotal,
		result.CasesSkipped,
		result.CasesFailed,
		result.DurationMS,
	)
	for _, c := range result.Cases {
		fmt.Fprintf(stdout, "  case=%s status=%s runs=%d bg_compactions=%d(during_writes=%d) band=%d no_progress=%d stale_audit=%d backoff=%v ratio=%.2fx->%.2fx leaf_files=%d->%d vlog_files=%d close_ms=%d parity=%d/%d duration_ms=%d",
			c.ID, c.Status, c.BGCompactionRuns, c.BGCompactions, c.BGCompactionsDuringWrite, c.LastBGBand,
			c.NoProgressStreak, c.StaleAuditStreak, c.BackoffUntilUnix > 0,
			c.PeakBloatRatio, c.FinalBloatRatio,
			c.PeakLeafVLogFiles, c.FinalLeafVLogFiles, c.FinalValueVLogFiles,
			c.CloseDurationMS, c.ReopenLiveCount, c.ExpectedLiveCount, c.DurationMS,
		)
		if c.SealedLeafGenerationsProduced > 0 {
			fmt.Fprintf(stdout, " sealed_gens=%d", c.SealedLeafGenerationsProduced)
		}
		if c.LastBGErr != "" {
			fmt.Fprintf(stdout, " last_bg_err=%q", c.LastBGErr)
		}
		if c.ProcMetricsAvailable {
			fmt.Fprintf(stdout, " vma_delta=%+d fd_delta=%+d", c.VMADelta, c.FDDelta)
			if c.PeakVMACount > 0 {
				fmt.Fprintf(stdout, " peak_vma=%d peak_fd=%d", c.PeakVMACount, c.PeakFDCount)
			}
		}
		if c.PeakRSSBytes > 0 {
			fmt.Fprintf(stdout, " peak_rss_mb=%.1f", float64(c.PeakRSSBytes)/float64(1<<20))
		}
		if c.IOMetricsAvailable {
			fmt.Fprintf(stdout, " read_amp=%.2fx", c.ReadAmpRatio)
		}
		if c.Error != "" {
			fmt.Fprintf(stdout, " err=%q", c.Error)
		}
		fmt.Fprintln(stdout)
	}

	if err != nil {
		fmt.Fprintf(stderr, "compaction_certify FAILED: %v\n", err)
		return 1
	}
	if result.CasesFailed > 0 || result.CasesSkipped > 0 || result.CasesPassed != result.CasesTotal {
		fmt.Fprintf(stderr, "compaction_certify FAILED: incomplete pass count (%d/%d passed, %d skipped, %d failed)\n",
			result.CasesPassed, result.CasesTotal, result.CasesSkipped, result.CasesFailed)
		return 1
	}
	return 0
}

// isSoakSubsetArgs inspects CLI args before flag parsing to determine whether
// the isolated standalone binary is running the "soak" subset.
func isSoakSubsetArgs(args []string) bool {
	subset := compactioncert.SubsetAll
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
		switch {
		case arg == "-subset" || arg == "--subset":
			if i+1 < len(args) {
				i++
				subset = args[i]
			}
		case strings.HasPrefix(arg, "-subset="):
			subset = strings.TrimPrefix(arg, "-subset=")
		case strings.HasPrefix(arg, "--subset="):
			subset = strings.TrimPrefix(arg, "--subset=")
		}
	}
	return strings.EqualFold(strings.TrimSpace(subset), compactioncert.SubsetSoak)
}

func main() {
	if isSoakSubsetArgs(os.Args[1:]) {
		compactioncert.ApplySoakProcessMmapBudgets()
	}
	os.Exit(runCLI(os.Args[1:], os.Stdout, os.Stderr))
}
