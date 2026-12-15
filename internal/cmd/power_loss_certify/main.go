// Command power_loss_certify executes and verifies TreeDB's modeled power-loss
// witness suite.
//
// Continuous CI/nightly verification (-continuous) is the primary mode and runs
// the committed v5 witness matrix with zero-skip fail-closed evidence checking
// on any PR branch, dirty or clean worktree, or main commit.
//
// Deprecated: the legacy one-shot exact-SHA GitHub Release tarball workflow
// (invoked without -continuous) is retained only for backward compatibility
// with historical exact-SHA plan tests and is superseded by continuous CI and
// nightly verification.
package main

import (
	"flag"
	"fmt"
	"log"
	"time"

	"treedb.dev/internal/powerlosscert"
)

func main() {
	var (
		continuous      bool
		subset          string
		repoRoot        string
		outDir          string
		keepEvidence    bool
		summaryJSONPath string
		summaryMDPath   string
		goBinary        string
		inventoryPath   string
		planPath        string
		caseTimeout     time.Duration
	)
	flag.BoolVar(&continuous, "continuous", false, "run continuous zero-skip power-loss witness verification")
	flag.StringVar(&subset, "subset", "all", "continuous witness subset: \"all\" or \"smoke\"")
	flag.StringVar(&repoRoot, "repo-root", ".", "repository root")
	flag.StringVar(&outDir, "out", "", "optional evidence output root (required for legacy exact-SHA mode)")
	flag.BoolVar(&keepEvidence, "keep-evidence", false, "retain per-case modeled evidence and continuous_summary.json under -out")
	flag.StringVar(&summaryJSONPath, "summary-json", "", "optional path to write continuous verification JSON summary")
	flag.StringVar(&summaryMDPath, "summary-md", "", "optional path to write continuous verification Markdown summary")
	flag.StringVar(&goBinary, "go", "go", "Go toolchain executable")
	flag.DurationVar(&caseTimeout, "case-timeout", 60*time.Second, "per-witness timeout in continuous mode")
	flag.StringVar(&inventoryPath, "inventory", "", "deprecated: frozen risk inventory JSON for legacy exact-SHA mode")
	flag.StringVar(&planPath, "plan", "", "deprecated: frozen exact-SHA run plan JSON for legacy exact-SHA mode")
	flag.Parse()

	if continuous {
		result, err := powerlosscert.RunContinuous(powerlosscert.ContinuousConfig{
			RepoRoot:        repoRoot,
			Subset:          subset,
			OutputDir:       outDir,
			KeepEvidence:    keepEvidence,
			GoBinary:        goBinary,
			CaseTimeout:     caseTimeout,
			SummaryJSONPath: summaryJSONPath,
			SummaryMDPath:   summaryMDPath,
		})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("verified continuous power-loss suite: sha=%s subset=%s wal=%s passed=%d/%d skipped=%d failed=%d duration_ms=%d\n",
			result.HeadSHA,
			result.Subset,
			result.WALContainerSummary(),
			result.CasesPassed,
			result.CasesTotal,
			result.CasesSkipped,
			result.CasesFailed,
			result.DurationMS,
		)
		return
	}

	result, err := powerlosscert.Run(powerlosscert.RunnerConfig{
		RepoRoot:      repoRoot,
		InventoryPath: inventoryPath,
		PlanPath:      planPath,
		OutputRoot:    outDir,
		GoBinary:      goBinary,
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("verified exact-main power-loss bundle: sha=%s seal_sha256=%s cases=%d selected=%d output=%s\n",
		result.Bundle.Manifests[0].RepositorySHA,
		result.BundleSealSHA256,
		result.Performance.Cases,
		len(result.Selection.CaseIDs),
		result.Bundle.Root,
	)
}
