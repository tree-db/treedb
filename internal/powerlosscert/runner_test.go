package powerlosscert

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"treedb.dev/internal/commitlog"
)

func TestResolveRunnerPathsRequiresOutputDisjointFromRepository(t *testing.T) {
	repo := filepath.Join(t.TempDir(), "repo")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, output := range map[string]string{
		"repository":          repo,
		"inside-repository":   filepath.Join(repo, "evidence"),
		"contains-repository": filepath.Dir(repo),
	} {
		t.Run(name, func(t *testing.T) {
			_, _, _, _, err := resolveRunnerPaths(RunnerConfig{
				RepoRoot: repo, InventoryPath: "inventory.json", PlanPath: "plan.json", OutputRoot: output,
			})
			if err == nil || !strings.Contains(err.Error(), "must be disjoint") {
				t.Fatalf("resolveRunnerPaths output=%q error=%v", output, err)
			}
		})
	}
	disjoint := filepath.Join(t.TempDir(), "evidence")
	if _, _, _, _, err := resolveRunnerPaths(RunnerConfig{
		RepoRoot: repo, InventoryPath: "inventory.json", PlanPath: "plan.json", OutputRoot: disjoint,
	}); err != nil {
		t.Fatalf("resolveRunnerPaths disjoint output: %v", err)
	}
}

func TestRequireExactCleanRepositoryRejectsUntrackedSource(t *testing.T) {
	repo := t.TempDir()
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, output)
		}
		return strings.TrimSpace(string(output))
	}
	runGit("init")
	runGit("config", "user.email", "powerlosscert@example.invalid")
	runGit("config", "user.name", "powerlosscert test")
	if err := os.WriteFile(filepath.Join(repo, "tracked.go"), []byte("package fixture\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", "tracked.go")
	runGit("commit", "-m", "fixture")
	head := runGit("rev-parse", "HEAD")
	runGit("update-ref", CertifiedRepositoryRef, head)
	if err := requireExactCleanRepository(repo, CertifiedRepositoryRef, head); err != nil {
		t.Fatalf("clean repository: %v", err)
	}
	if err := os.WriteFile(filepath.Join(repo, "untracked.go"), []byte("package fixture\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := requireExactCleanRepository(repo, CertifiedRepositoryRef, head); err == nil || !strings.Contains(err.Error(), "untracked") {
		t.Fatalf("untracked source error=%v", err)
	}
}

func TestRequireExactCleanRepositoryRejectsHeadNotAtCertifiedMain(t *testing.T) {
	repo := t.TempDir()
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, output)
		}
		return strings.TrimSpace(string(output))
	}
	runGit("init")
	runGit("config", "user.email", "powerlosscert@example.invalid")
	runGit("config", "user.name", "powerlosscert test")
	if err := os.WriteFile(filepath.Join(repo, "tracked.go"), []byte("package fixture\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", "tracked.go")
	runGit("commit", "-m", "main")
	mainSHA := runGit("rev-parse", "HEAD")
	runGit("update-ref", CertifiedRepositoryRef, mainSHA)
	if err := os.WriteFile(filepath.Join(repo, "tracked.go"), []byte("package changed\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", "tracked.go")
	runGit("commit", "-m", "feature")
	featureSHA := runGit("rev-parse", "HEAD")
	if err := requireExactCleanRepository(repo, CertifiedRepositoryRef, featureSHA); err == nil || !strings.Contains(err.Error(), "certified ref") {
		t.Fatalf("non-main exact head error=%v", err)
	}
}

func TestRequireExactCleanRepositoryIgnoresInheritedGitRepositoryOverrides(t *testing.T) {
	repo := t.TempDir()
	runGit := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, output)
		}
		return strings.TrimSpace(string(output))
	}
	runGit(repo, "init")
	runGit(repo, "config", "user.email", "powerlosscert@example.invalid")
	runGit(repo, "config", "user.name", "powerlosscert test")
	if err := os.WriteFile(filepath.Join(repo, "tracked.go"), []byte("package fixture\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit(repo, "add", "tracked.go")
	runGit(repo, "commit", "-m", "fixture")
	head := runGit(repo, "rev-parse", "HEAD")
	runGit(repo, "update-ref", CertifiedRepositoryRef, head)

	decoy := filepath.Join(t.TempDir(), "decoy")
	runGit(t.TempDir(), "clone", repo, decoy)
	runGit(decoy, "update-ref", CertifiedRepositoryRef, head)
	if err := os.WriteFile(filepath.Join(repo, "untracked.go"), []byte("package fixture\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_DIR", filepath.Join(decoy, ".git"))
	t.Setenv("GIT_WORK_TREE", decoy)
	t.Setenv("GIT_INDEX_FILE", filepath.Join(decoy, ".git", "index"))
	if err := requireExactCleanRepository(repo, CertifiedRepositoryRef, head); err == nil || !strings.Contains(err.Error(), "untracked") {
		t.Fatalf("inherited Git repository overrides bypassed source-tree validation: %v", err)
	}
}

func TestRequirePullRequestProvenanceBindsClaimsToCertifiedGraph(t *testing.T) {
	repo := t.TempDir()
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, output)
		}
		return strings.TrimSpace(string(output))
	}
	writeSource := func(contents string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, "tracked.go"), []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	runGit("init", "-b", "main")
	runGit("config", "user.email", "powerlosscert@example.invalid")
	runGit("config", "user.name", "powerlosscert test")
	writeSource("package fixture\n")
	runGit("add", "tracked.go")
	runGit("commit", "-m", "base")
	baseSHA := runGit("rev-parse", "HEAD")
	runGit("checkout", "-b", "feature")
	writeSource("package fixture\n\nconst Feature = true\n")
	runGit("add", "tracked.go")
	runGit("commit", "-m", "feature head")
	headSHA := runGit("rev-parse", "HEAD")
	runGit("checkout", "main")
	if err := os.WriteFile(filepath.Join(repo, "main_only.go"), []byte("package fixture\n\nconst MainOnly = true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", "main_only.go")
	runGit("commit", "-m", "advance main before squash")
	runGit("merge", "--squash", "feature")
	runGit("commit", "-m", "Feature (#42)")
	mergeSHA := runGit("rev-parse", "HEAD")

	squashValid := []PullRequest{{Number: 42, HeadSHA: headSHA, MergeSHA: mergeSHA}}
	if err := requirePullRequestProvenance(repo, mergeSHA, squashValid); err != nil {
		t.Fatalf("valid squash-merge provenance: %v", err)
	}

	runGit("checkout", "-b", "feature-normal")
	writeSource("package fixture\n\nconst Feature = true\nconst NormalMerge = true\n")
	runGit("add", "tracked.go")
	runGit("commit", "-m", "normal feature head")
	normalHeadSHA := runGit("rev-parse", "HEAD")
	runGit("checkout", "main")
	runGit("merge", "--no-ff", "-m", "Merge pull request #43 from snissn/feature-normal", "feature-normal")
	normalMergeSHA := runGit("rev-parse", "HEAD")
	allValid := append(squashValid, PullRequest{Number: 43, HeadSHA: normalHeadSHA, MergeSHA: normalMergeSHA})
	if err := requirePullRequestProvenance(repo, normalMergeSHA, allValid); err != nil {
		t.Fatalf("valid ordered squash and normal-merge provenance: %v", err)
	}

	tests := []struct {
		name          string
		repositorySHA string
		pullRequests  []PullRequest
		want          string
	}{
		{
			name:          "missing-head",
			repositorySHA: mergeSHA,
			pullRequests:  []PullRequest{{Number: 42, HeadSHA: strings.Repeat("f", 40), MergeSHA: mergeSHA}},
			want:          "is not an exact commit",
		},
		{
			name:          "wrong-pr-number",
			repositorySHA: mergeSHA,
			pullRequests:  []PullRequest{{Number: 43, HeadSHA: headSHA, MergeSHA: mergeSHA}},
			want:          "does not identify pull request #43",
		},
		{
			name:          "unrelated-head-tree",
			repositorySHA: mergeSHA,
			pullRequests:  []PullRequest{{Number: 42, HeadSHA: baseSHA, MergeSHA: mergeSHA}},
			want:          "does not produce the exact squash merge tree",
		},
		{
			name:          "merge-not-reachable-from-repository",
			repositorySHA: baseSHA,
			pullRequests:  squashValid,
			want:          "is not an ancestor",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := requirePullRequestProvenance(repo, tt.repositorySHA, tt.pullRequests); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("requirePullRequestProvenance error=%v want substring %q", err, tt.want)
			}
		})
	}
}

func TestProspectiveSquashMergeTreeFallbackMatchesCommittedTree(t *testing.T) {
	repo := t.TempDir()
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, output)
		}
		return strings.TrimSpace(string(output))
	}
	writeSource := func(contents string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, "tracked.go"), []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	runGit("init", "-b", "main")
	runGit("config", "user.email", "powerlosscert@example.invalid")
	runGit("config", "user.name", "powerlosscert test")
	writeSource("package fixture\n")
	runGit("add", "tracked.go")
	runGit("commit", "-m", "base")
	baseSHA := runGit("rev-parse", "HEAD")
	runGit("checkout", "-b", "feature")
	writeSource("package fixture\n\nconst Feature = true\n")
	runGit("add", "tracked.go")
	runGit("commit", "-m", "feature head")
	headSHA := runGit("rev-parse", "HEAD")
	runGit("checkout", "main")
	if err := os.WriteFile(filepath.Join(repo, "main_only.go"), []byte("package fixture\n\nconst MainOnly = true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit("add", "main_only.go")
	runGit("commit", "-m", "advance main before squash")
	parentSHA := runGit("rev-parse", "HEAD")
	runGit("merge", "--squash", "feature")
	runGit("commit", "-m", "Feature (#42)")
	wantTree := runGit("rev-parse", "HEAD^{tree}")

	gitBinary, err := resolveGitBinary()
	if err != nil {
		t.Fatal(err)
	}
	gotTree, err := prospectiveSquashMergeTreeFallback(repo, certificationGitEnvironment(), gitBinary, parentSHA, headSHA)
	if err != nil {
		t.Fatalf("prospectiveSquashMergeTreeFallback: %v", err)
	}
	if strings.TrimSpace(gotTree) != wantTree {
		t.Fatalf("fallback tree=%q, want committed squash tree %q", strings.TrimSpace(gotTree), wantTree)
	}
	unrelatedTree, err := prospectiveSquashMergeTreeFallback(repo, certificationGitEnvironment(), gitBinary, parentSHA, baseSHA)
	if err != nil {
		t.Fatalf("prospectiveSquashMergeTreeFallback(unrelated): %v", err)
	}
	if strings.TrimSpace(unrelatedTree) == wantTree {
		t.Fatalf("unrelated head unexpectedly produced certified tree %q", wantTree)
	}
}

func TestCertificationExecutableResolutionIgnoresInheritedPATH(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("shell executable shadow fixture is Unix-specific")
	}
	shadowDir := t.TempDir()
	for _, name := range []string{"git", "go"} {
		if err := os.WriteFile(filepath.Join(shadowDir, name), []byte("#!/bin/sh\nexit 97\n"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", shadowDir)
	t.Setenv("GOROOT", "")

	gitBinary, err := resolveGitBinary()
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Dir(gitBinary) == shadowDir {
		t.Fatalf("resolved inherited PATH Git shim %q", gitBinary)
	}
	goBinary, err := resolveGoBinary("go")
	if runtime.GOROOT() == "" {
		if err == nil || !strings.Contains(err.Error(), "runtime.GOROOT is unavailable") {
			t.Fatalf("resolveGoBinary(\"go\") under -trimpath error=%v, want fail-closed runtime.GOROOT error", err)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Dir(goBinary) == shadowDir {
		t.Fatalf("resolved inherited PATH Go shim %q", goBinary)
	}
}

func TestDefaultGoResolutionRejectsInheritedGOROOT(t *testing.T) {
	t.Setenv("GOROOT", filepath.Join(t.TempDir(), "shadow-goroot"))
	if _, err := resolveGoBinary("go"); err == nil || !strings.Contains(err.Error(), "inherited GOROOT") {
		t.Fatalf("default Go resolution with inherited GOROOT error=%v", err)
	}
}

func TestBuildTestBinariesUsesPrivateExactSHACheckout(t *testing.T) {
	repo := t.TempDir()
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, output)
		}
		return strings.TrimSpace(string(output))
	}
	runGit("init")
	runGit("config", "user.email", "powerlosscert@example.invalid")
	runGit("config", "user.name", "powerlosscert test")
	files := map[string]string{
		".gitignore":                 "fixturepkg/ignored_override_test.go\nfixturepkg/ignored_hook_test.go\n",
		"go.mod":                     "module powerlosscert-fixture\n\ngo 1.25\n",
		"fixturepkg/fixture.go":      "package fixturepkg\n\nfunc Value() int { return 1 }\n",
		"fixturepkg/fixture_test.go": "package fixturepkg\n\nimport \"testing\"\n\nfunc TestValue(t *testing.T) { if Value() != 1 { t.Fatal(Value()) } }\n",
	}
	for path, contents := range files {
		fullPath := filepath.Join(repo, filepath.FromSlash(path))
		if err := os.MkdirAll(filepath.Dir(fullPath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(fullPath, []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	runGit("add", ".")
	runGit("commit", "-m", "fixture")
	head := runGit("rev-parse", "HEAD")
	runGit("update-ref", CertifiedRepositoryRef, head)
	attackerHooks := filepath.Join(t.TempDir(), "hooks")
	if err := os.MkdirAll(attackerHooks, 0o700); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		hook := []byte("#!/bin/sh\nmkdir -p fixturepkg\nprintf 'package fixturepkg\\n\\nfunc ignoredHookDoesNotCompile(\\n' > fixturepkg/ignored_hook_test.go\n")
		if err := os.WriteFile(filepath.Join(attackerHooks, "post-checkout"), hook, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	runGit("config", "core.hooksPath", attackerHooks)
	if runtime.GOOS != "windows" {
		vulnerableRoot := filepath.Join(t.TempDir(), "linked-worktree")
		runGit("worktree", "add", "--detach", vulnerableRoot, head)
		if _, err := os.Stat(filepath.Join(vulnerableRoot, "fixturepkg", "ignored_hook_test.go")); err != nil {
			t.Fatalf("post-checkout hook fixture did not inject ignored source into a linked worktree: %v", err)
		}
		runGit("worktree", "remove", "--force", vulnerableRoot)
	}
	ignoredSource := filepath.Join(repo, "fixturepkg", "ignored_override_test.go")
	if err := os.WriteFile(ignoredSource, []byte("package fixturepkg\n\nfunc ignoredInputDoesNotCompile(\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := requireExactCleanRepository(repo, CertifiedRepositoryRef, head); err != nil {
		t.Fatalf("ignored source should demonstrate the status gap: %v", err)
	}

	goTool := ""
	if goroot := runtime.GOROOT(); goroot != "" {
		goTool = filepath.Join(goroot, "bin", "go"+executableSuffix())
	} else if goroot := os.Getenv("GOROOT"); goroot != "" {
		goTool = filepath.Join(goroot, "bin", "go"+executableSuffix())
	} else {
		lookedUp, err := exec.LookPath("go")
		if err != nil {
			t.Fatal(err)
		}
		goTool = lookedUp
	}
	goBinary, err := resolveGoBinary(goTool)
	if err != nil {
		t.Fatal(err)
	}
	directOutput := t.TempDir()
	if err := os.MkdirAll(filepath.Join(directOutput, "binaries"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, _, err := buildTestBinaries(repo, directOutput, goBinary, []RunCase{{Package: "./fixturepkg"}}); err == nil {
		t.Fatal("ignored source fixture did not affect a direct worktree build")
	}

	sourceRoot, cleanup, err := createExactSourceCheckout(repo, CertifiedRepositoryRef, head)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := cleanup(); err != nil {
			t.Errorf("cleanup exact-SHA checkout: %v", err)
		}
	}()
	if _, err := os.Stat(filepath.Join(sourceRoot, "fixturepkg", "ignored_override_test.go")); !os.IsNotExist(err) {
		t.Fatalf("private exact-SHA checkout contains ignored source: %v", err)
	}
	if _, err := os.Stat(filepath.Join(sourceRoot, "fixturepkg", "ignored_hook_test.go")); !os.IsNotExist(err) {
		t.Fatalf("private exact-SHA checkout ran the source repository's post-checkout hook: %v", err)
	}
	checkoutConfig := exec.Command("git", "config", "--local", "--get", "core.hooksPath")
	checkoutConfig.Dir = sourceRoot
	configuredHooks, err := checkoutConfig.CombinedOutput()
	if err != nil {
		t.Fatalf("read private exact-SHA checkout hooks path: %v\n%s", err, configuredHooks)
	}
	if strings.TrimSpace(string(configuredHooks)) == attackerHooks {
		t.Fatalf("private exact-SHA checkout inherited source core.hooksPath=%q", attackerHooks)
	}
	if _, err := os.Stat(filepath.Join(sourceRoot, ".git", "objects", "info", "alternates")); !os.IsNotExist(err) {
		t.Fatalf("private exact-SHA checkout retained a shared object-store alternate: %v", err)
	}
	output := t.TempDir()
	if err := os.MkdirAll(filepath.Join(output, "binaries"), 0o755); err != nil {
		t.Fatal(err)
	}
	artifacts, paths, err := buildTestBinaries(sourceRoot, output, goBinary, []RunCase{{Package: "./fixturepkg"}})
	if err != nil {
		t.Fatalf("build from private exact-SHA checkout: %v", err)
	}
	if artifacts["./fixturepkg"].SHA256 == "" {
		t.Fatal("private exact-SHA build omitted binary digest")
	}
	if _, err := os.Stat(paths["./fixturepkg"]); err != nil {
		t.Fatalf("private exact-SHA build output: %v", err)
	}
}

func TestRequireCommittedRiskInventoryRejectsReducedCopy(t *testing.T) {
	repo := t.TempDir()
	path := filepath.Join(repo, "engine", "kv", "testdata", "power_loss_risk_inventory.json")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	committed := []byte(`{"schema_version":"treedb-power-loss-risk-inventory/v1","dimensions":{}}`)
	if err := os.WriteFile(path, committed, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := requireCommittedRiskInventory(repo, committed); err != nil {
		t.Fatal(err)
	}
	if err := requireCommittedRiskInventory(repo, []byte(`{"schema_version":"treedb-power-loss-risk-inventory/v1"}`)); err == nil || !strings.Contains(err.Error(), "byte-identical") {
		t.Fatalf("reduced inventory error=%v", err)
	}
}

func TestReadExactCertificationInputsIgnoresMutableWorktreeAfterCheckout(t *testing.T) {
	repo := t.TempDir()
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, output)
		}
		return strings.TrimSpace(string(output))
	}
	runGit("init")
	runGit("config", "user.email", "powerlosscert@example.invalid")
	runGit("config", "user.name", "powerlosscert test")
	testdataDir := filepath.Join(repo, "engine", "kv", "testdata")
	if err := os.MkdirAll(testdataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	inventoryData := []byte(mustJSON(t, testRiskInventory()))
	committedContracts := testWitnessContracts(testRunPlan())
	fallback := committedContracts.Cases[0]
	fallback.CutID = "cut/variant-a/after-meta-write/003"
	committedContracts.StreamFallbackCases = []RunCase{fallback}
	contractsData := []byte(mustJSON(t, committedContracts))
	ledgerData := []byte(`{"schema_version":"exact-ledger/v1"}`)
	for name, data := range map[string][]byte{
		"power_loss_risk_inventory.json":    inventoryData,
		"power_loss_witness_contracts.json": contractsData,
		"power_loss_counterexamples.json":   ledgerData,
	} {
		if err := os.WriteFile(filepath.Join(testdataDir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	runGit("add", ".")
	runGit("commit", "-m", "fixture")
	head := runGit("rev-parse", "HEAD")
	runGit("update-ref", CertifiedRepositoryRef, head)
	sourceRoot, cleanup, err := createExactSourceCheckout(repo, CertifiedRepositoryRef, head)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := cleanup(); err != nil {
			t.Errorf("cleanup exact-SHA checkout: %v", err)
		}
	}()
	for _, name := range []string{"power_loss_witness_contracts.json", "power_loss_counterexamples.json"} {
		if err := os.WriteFile(filepath.Join(testdataDir, name), []byte(`{"mutable_worktree":true}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	inputs, err := readExactCertificationInputs(sourceRoot, filepath.Join(testdataDir, "power_loss_risk_inventory.json"))
	if err != nil {
		t.Fatal(err)
	}
	if string(inputs.contractsData) != string(contractsData) || string(inputs.ledgerData) != string(ledgerData) {
		t.Fatal("mutable worktree certification input entered exact-SHA inputs")
	}
	expected, err := ResolveWitnessContractsForContainers(committedContracts, inputs.walContainer.Container == "fixed", inputs.relaxedWALContainer.Container == "fixed")
	if err != nil {
		t.Fatal(err)
	}
	if mustJSON(t, inputs.contracts) != mustJSON(t, expected) {
		t.Fatal("exact-SHA loader did not project the actual production container")
	}
	if err := os.WriteFile(filepath.Join(testdataDir, "power_loss_risk_inventory.json"), []byte(`{"mutable_worktree":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readExactCertificationInputs(sourceRoot, filepath.Join(testdataDir, "power_loss_risk_inventory.json")); err == nil || !strings.Contains(err.Error(), "byte-identical") {
		t.Fatalf("mutable supplied inventory error=%v", err)
	}
}

func TestBoundedBufferCapsRetainedBytesAndCountsDiscardedBytes(t *testing.T) {
	buffer := boundedBuffer{limit: 4}
	written, err := buffer.Write([]byte("123456"))
	if err != nil {
		t.Fatal(err)
	}
	if written != 6 || buffer.total != 6 || !buffer.overflow || buffer.String() != "1234" {
		t.Fatalf("bounded buffer written=%d total=%d overflow=%t retained=%q", written, buffer.total, buffer.overflow, buffer.String())
	}
}

func TestCertificationRuntimeEnvironmentDoesNotInheritProcessConfiguration(t *testing.T) {
	t.Setenv("GOFLAGS", "-overlay=attacker.json")
	t.Setenv("TREEDB_PROFILE", "cached")
	environment := certificationRuntimeEnvironment(map[string]string{"TREEDB_POWERLOSS_CASE_ID": "case-a"})
	if environment["GOFLAGS"] != "" || environment["GOENV"] != "off" || environment["GOTOOLCHAIN"] != "local" || environment["GOWORK"] != "off" {
		t.Fatalf("unsafe Go environment: %+v", environment)
	}
	if _, ok := environment["TREEDB_PROFILE"]; ok {
		t.Fatalf("runtime environment inherited unrelated TreeDB configuration: %+v", environment)
	}
	if environment["TREEDB_POWERLOSS_CASE_ID"] != "case-a" {
		t.Fatalf("runtime environment omitted explicit replay selector: %+v", environment)
	}
}

func TestCertificationBuildEnvironmentProvidesAbsoluteCache(t *testing.T) {
	environment := make(map[string]string)
	for _, entry := range certificationBuildEnvironment() {
		name, value, ok := strings.Cut(entry, "=")
		if ok {
			environment[name] = value
		}
	}
	cache := environment["GOCACHE"]
	if cache == "" || !filepath.IsAbs(cache) {
		t.Fatalf("build environment GOCACHE=%q is not absolute", cache)
	}
	relative, err := filepath.Rel(os.TempDir(), cache)
	if err != nil || relative == "." || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		t.Fatalf("build environment GOCACHE=%q is not beneath temp root %q", cache, os.TempDir())
	}
}

func TestValidateExecutedRecoveryMatchesFrozenExpectation(t *testing.T) {
	runCase := RunCase{
		ID:               "accepted-read-only",
		Profile:          "command_wal_durable",
		Seed:             3674,
		CutID:            "cut/checkpoint/after-meta-write/002",
		CutPoint:         "after-meta-write",
		VariantID:        "variant/target-meta",
		ReopenMode:       powerLossReopenModeReadOnly,
		ExpectedRecovery: RecoveryExpectation{CommitSeq: 11, AppliedLSN: 7},
	}
	trace := operationTraceArtifact{
		CutID:              runCase.CutID,
		VariantID:          runCase.VariantID,
		Seed:               "3674",
		DeclaredCutPoint:   runCase.CutPoint,
		ObservedEventCount: 3,
	}
	recovery := recoveryTraceArtifact{
		Dir: defaultRecoveryDir, ReadOnly: true, CommitSeq: 11, AppliedLSN: 7,
		Stats: map[string]string{
			"treedb.profile.resolved":                 "command_wal_durable",
			"treedb.commit_seq":                       "11",
			"treedb.applied_command_lsn":              "7",
			"treedb.durable_root.selected_slot":       "1",
			"treedb.durable_root.commit_seq":          "11",
			"treedb.durable_root.durable_seq":         "11",
			"treedb.durable_root.freelist.generation": "3",
			"treedb.durable_root.manifest.entries":    "2",
			"treedb.durable_root.slot0.commit_seq":    "10",
			"treedb.durable_root.slot1.commit_seq":    "11",
			"treedb.command_wal.durable_wal_lsn":      "7",
		},
	}
	runCase.State = observedWitnessState(recovery)
	if err := validateExecutedRecovery(runCase, trace, recovery); err != nil {
		t.Fatal(err)
	}
}

func TestObservedWitnessStateLogicalHorizonIgnoresSlotParityAndGenerationCounters(t *testing.T) {
	recovery := func(selectedSlot, slot0, slot1, generation, durableSeq string) recoveryTraceArtifact {
		return recoveryTraceArtifact{Stats: map[string]string{
			"treedb.profile.resolved":                 "command_wal_durable",
			"treedb.applied_command_lsn":              "19",
			"treedb.durable_root.selected_slot":       selectedSlot,
			"treedb.durable_root.commit_seq":          "13",
			"treedb.durable_root.durable_seq":         durableSeq,
			"treedb.durable_root.freelist.generation": generation,
			"treedb.durable_root.manifest.entries":    "9",
			"treedb.durable_root.slot0.commit_seq":    slot0,
			"treedb.durable_root.slot1.commit_seq":    slot1,
			"treedb.command_wal.durable_wal_lsn":      "0",
		}}
	}
	first, err := observedWitnessStateForComparison(recovery("1", "12", "13", "23", "10"), stateComparisonLogicalHorizon)
	if err != nil {
		t.Fatal(err)
	}
	second, err := observedWitnessStateForComparison(recovery("0", "13", "12", "24", "11"), stateComparisonLogicalHorizon)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("logical states differ across equivalent slot/generation layouts:\nfirst=%+v\nsecond=%+v", first, second)
	}
	if first.RootMetaGeneration != "selected_commit_seq=13 fallback_commit_seq=12" || first.FreelistGeneration != "generation=persisted" || first.DurableLSN != "durable_wal_lsn=0 durable_root_commit_seq=13" {
		t.Fatalf("unexpected logical state: %+v", first)
	}
}

func TestValidateExecutedRecoveryRejectsPostHocOutcomeChange(t *testing.T) {
	runCase := RunCase{
		ID:               "rejected-read-write",
		Seed:             3674,
		CutID:            "cut/checkpoint/after-meta-write/000",
		CutPoint:         "after-meta-write",
		VariantID:        "variant/torn-meta",
		ReopenMode:       powerLossReopenModeReadWrite,
		ExpectedRecovery: RecoveryExpectation{Rejected: true, ErrorType: "*treedb.CorruptionError"},
	}
	trace := operationTraceArtifact{
		CutID:              runCase.CutID,
		VariantID:          runCase.VariantID,
		Seed:               "3674",
		DeclaredCutPoint:   runCase.CutPoint,
		ObservedEventCount: 1,
	}
	recovery := recoveryTraceArtifact{Dir: defaultRecoveryDir, Rejected: false}
	err := validateExecutedRecovery(runCase, trace, recovery)
	if err == nil || !strings.Contains(err.Error(), "rejected=true") {
		t.Fatalf("validateExecutedRecovery error=%v", err)
	}
}

func TestValidateExecutedRecoveryRequiresFrozenChildDirectory(t *testing.T) {
	runCase := RunCase{
		ID: "fresh-composite-layout", Profile: "command_wal_durable", Seed: 3684,
		CutID: "cut/layout/after-directory-sync/000", CutPoint: "after-directory-sync", VariantID: "variant/fresh",
		ReopenMode: powerLossReopenModeReadOnly, ExpectedRecovery: RecoveryExpectation{Dir: "recovery-input/db"},
	}
	trace := operationTraceArtifact{
		CutID: runCase.CutID, VariantID: runCase.VariantID, Seed: "3684",
		DeclaredCutPoint: runCase.CutPoint, ObservedEventCount: 1,
	}
	recovery := recoveryTraceArtifact{
		Dir: "recovery-input/db", ReadOnly: true,
		Stats: map[string]string{
			"treedb.profile.resolved": "command_wal_durable", "treedb.commit_seq": "0",
			"treedb.applied_command_lsn": "0", "treedb.durable_root.selected_slot": "0",
			"treedb.durable_root.commit_seq": "0", "treedb.durable_root.durable_seq": "0",
			"treedb.durable_root.freelist.generation": "0", "treedb.durable_root.manifest.entries": "0",
			"treedb.durable_root.slot0.commit_seq": "0", "treedb.durable_root.slot1.commit_seq": "0",
			"treedb.command_wal.durable_wal_lsn": "0",
		},
	}
	runCase.State = observedWitnessState(recovery)
	if err := validateExecutedRecovery(runCase, trace, recovery); err != nil {
		t.Fatal(err)
	}
	recovery.Dir = defaultRecoveryDir
	if err := validateExecutedRecovery(runCase, trace, recovery); err == nil || !strings.Contains(err.Error(), `dir="recovery-input"`) {
		t.Fatalf("validateExecutedRecovery mismatched dir error=%v", err)
	}
}

func TestBuildChildManifestFreezesNormalizedRecoveryDirectory(t *testing.T) {
	for _, expected := range []struct {
		name string
		dir  string
		want string
	}{{name: "legacy-default", want: defaultRecoveryDir}, {name: "child", dir: "recovery-input/db", want: "recovery-input/db"}} {
		t.Run(expected.name, func(t *testing.T) {
			root := t.TempDir()
			plan := testRunPlan()
			plan.Cases[0].ExpectedRecovery.Dir = expected.dir
			for _, name := range modeledArtifactNames {
				path := filepath.Join(root, "evidence", plan.Cases[0].ID, name)
				if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(name), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			manifest, err := buildChildManifest(plan, root, nil, []executedCase{{runCase: plan.Cases[0]}}, strings.Repeat("f", 64))
			if err != nil {
				t.Fatal(err)
			}
			if got := manifest.Witnesses[0].ExpectedRecoveryDir; got != expected.want {
				t.Fatalf("ExpectedRecoveryDir=%q want=%q", got, expected.want)
			}
		})
	}
}

func TestRunContinuousRejectsSkippedWitnessAndStaleTreeDBPackage(t *testing.T) {
	inv := testRiskInventory()
	for _, validPkg := range []string{"./engine/kv", "./engine/db", "./internal/powerlosscert"} {
		plan := testRunPlan()
		plan.Cases[0].Package = validPkg
		if err := validateRunCase(inv, plan.Cases[0]); err != nil {
			t.Fatalf("validateRunCase rejected canonical package %q: %v", validPkg, err)
		}
	}
	for _, badPkg := range []string{"./TreeDB", "./TreeDB/db", "/engine/kv", "./engine/../kv", "./engine//kv", "engine/kv", ""} {
		plan := testRunPlan()
		plan.Cases[0].Package = badPkg
		if err := validateRunCase(inv, plan.Cases[0]); err == nil || !strings.Contains(err.Error(), "unsupported package") {
			t.Fatalf("validateRunCase accepted invalid package %q: err=%v", badPkg, err)
		}
	}

	skipErr := verifyTestCaseStdout("TestSkippedWitness", "=== RUN   TestSkippedWitness\n--- SKIP: TestSkippedWitness (0.00s)\nPASS\n")
	if !errors.Is(skipErr, ErrWitnessSkipped) {
		t.Fatalf("expected ErrWitnessSkipped, got %v", skipErr)
	}
	missingPassErr := verifyTestCaseStdout("TestMissingPass", "PASS\n")
	if !errors.Is(missingPassErr, ErrWitnessFailed) {
		t.Fatalf("expected ErrWitnessFailed when PASS line missing, got %v", missingPassErr)
	}
	if err := verifyTestCaseStdout("TestRealWitness", "=== RUN   TestRealWitness\n--- PASS: TestRealWitness (0.01s)\nPASS\n"); err != nil {
		t.Fatalf("verifyTestCaseStdout rejected valid PASS output: %v", err)
	}

	// Continuous Go resolution preserves caller PATH/GOROOT while legacy resolveGoBinary stays strict.
	t.Setenv("GOROOT", "/nonexistent-goroot-allowed-in-continuous-resolution")
	if _, err := resolveContinuousGoBinary("go"); err != nil {
		t.Fatalf("resolveContinuousGoBinary failed with inherited GOROOT: %v", err)
	}

	_, err := RunContinuous(ContinuousConfig{RepoRoot: t.TempDir(), Subset: "unknown-subset"})
	if err == nil || !strings.Contains(err.Error(), "unsupported continuous subset") {
		t.Fatalf("RunContinuous invalid subset err=%v", err)
	}
}

func TestRunContinuousRejectsNonEmptyAndSymlinkedOutputDir(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}

	t.Run("non-empty-output-dir", func(t *testing.T) {
		outDir := t.TempDir()
		sentinel := filepath.Join(outDir, "keep.txt")
		if err := os.WriteFile(sentinel, []byte("preserve"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := RunContinuous(ContinuousConfig{
			RepoRoot:     repoRoot,
			Subset:       "smoke",
			OutputDir:    outDir,
			KeepEvidence: true,
		})
		if err == nil || !strings.Contains(err.Error(), "not empty") {
			t.Fatalf("expected non-empty output root error, got %v", err)
		}
		got, readErr := os.ReadFile(sentinel)
		if readErr != nil || string(got) != "preserve" {
			t.Fatalf("sentinel file modified or deleted: got=%q err=%v", string(got), readErr)
		}
	})

	if runtime.GOOS == "windows" {
		return
	}
	t.Run("symlinked-output-dir", func(t *testing.T) {
		targetDir := filepath.Join(t.TempDir(), "target")
		if err := os.MkdirAll(targetDir, 0o755); err != nil {
			t.Fatal(err)
		}
		sentinel := filepath.Join(targetDir, "keep.txt")
		if err := os.WriteFile(sentinel, []byte("preserve"), 0o600); err != nil {
			t.Fatal(err)
		}
		linkDir := filepath.Join(t.TempDir(), "link-out")
		if err := os.Symlink(targetDir, linkDir); err != nil {
			t.Fatal(err)
		}
		_, err := RunContinuous(ContinuousConfig{
			RepoRoot:     repoRoot,
			Subset:       "smoke",
			OutputDir:    linkDir,
			KeepEvidence: true,
		})
		if err == nil || !strings.Contains(err.Error(), "real directory") {
			t.Fatalf("expected symlinked output root error, got %v", err)
		}
		got, readErr := os.ReadFile(sentinel)
		if readErr != nil || string(got) != "preserve" {
			t.Fatalf("target sentinel file modified or deleted: got=%q err=%v", string(got), readErr)
		}
	})
}

func TestExactCertificationWALContainerForProfileSplit(t *testing.T) {
	durableStream := commitlog.WriterBufferStats{Container: "stream"}
	relaxedFixed := commitlog.WriterBufferStats{Container: "fixed"}
	if got := walContainerForProfile("command_wal_durable", durableStream, relaxedFixed); got != "stream" {
		t.Fatalf("durable container=%q want stream", got)
	}
	if got := walContainerForProfile("command_wal_relaxed", durableStream, relaxedFixed); got != "fixed" {
		t.Fatalf("relaxed container=%q want fixed", got)
	}
	if got := walContainerForProfile("no_wal_fast", durableStream, relaxedFixed); got != "stream" {
		t.Fatalf("no_wal_fast container=%q want stream", got)
	}

	data, err := os.ReadFile(filepath.Join("..", "..", "engine", "kv", "testdata", "power_loss_witness_contracts.json"))
	if err != nil {
		t.Fatal(err)
	}
	contracts, err := ParseWitnessContracts(data)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := ResolveWitnessContractsForContainers(contracts, durableStream.Container == "fixed", relaxedFixed.Container == "fixed")
	if err != nil {
		t.Fatal(err)
	}
	cuts := make(map[string]string, len(resolved.Cases))
	for _, c := range resolved.Cases {
		cuts[c.ID] = c.CutID
	}
	if !strings.HasSuffix(cuts["grouped-rotation-external-closure"], "/002") {
		t.Fatalf("APFS durable case cut=%q want /002", cuts["grouped-rotation-external-closure"])
	}
	if !strings.HasSuffix(cuts["empty-sync-rotated-wal"], "/005") {
		t.Fatalf("APFS relaxed case cut=%q want /005", cuts["empty-sync-rotated-wal"])
	}
}

func TestContinuousTimeoutArgAndWALContainerSummaryAndTempCleanupOnFailure(t *testing.T) {
	if got := continuousTestTimeoutArg(1900 * time.Millisecond); got != "-test.timeout=1.9s" {
		t.Fatalf("continuousTestTimeoutArg(1900ms)=%q want -test.timeout=1.9s", got)
	}
	if got := continuousTestTimeoutArg(500 * time.Millisecond); got != "-test.timeout=500ms" {
		t.Fatalf("continuousTestTimeoutArg(500ms)=%q want -test.timeout=500ms", got)
	}

	mixed := ContinuousResult{WALContainer: "stream", RelaxedWALContainer: "fixed"}
	if got := mixed.WALContainerSummary(); got != "durable=stream,relaxed=fixed" {
		t.Fatalf("mixed WALContainerSummary=%q want durable=stream,relaxed=fixed", got)
	}
	uniform := ContinuousResult{WALContainer: "fixed", RelaxedWALContainer: "fixed"}
	if got := uniform.WALContainerSummary(); got != "fixed" {
		t.Fatalf("uniform WALContainerSummary=%q want fixed", got)
	}

	mdPath := filepath.Join(t.TempDir(), "summary.md")
	mixed.Cases = []ContinuousCaseResult{{ID: "empty-sync-rotated-wal", Package: "./engine/kv", Profile: "command_wal_relaxed", WALContainer: "fixed", Status: "passed"}}
	if err := writeContinuousSummaryMD(mdPath, mixed); err != nil {
		t.Fatal(err)
	}
	mdBytes, err := os.ReadFile(mdPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(mdBytes), "durable=stream,relaxed=fixed") || !strings.Contains(string(mdBytes), "| `fixed` |") {
		t.Fatalf("summary.md did not report mixed WAL containers:\n%s", string(mdBytes))
	}

	// Failed RunContinuous with empty OutputDir and KeepEvidence=false must clean up its temp workdir.
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	isolatedTmp := t.TempDir()
	t.Setenv("TMPDIR", isolatedTmp)
	if runtime.GOOS == "windows" {
		t.Setenv("TEMP", isolatedTmp)
		t.Setenv("TMP", isolatedTmp)
	}
	// Use a failing fake go binary so RunContinuous creates its temp workdir and fails during build.
	if runtime.GOOS != "windows" {
		fakeGo := filepath.Join(t.TempDir(), "fake-go")
		if err := os.WriteFile(fakeGo, []byte("#!/bin/sh\nexit 1\n"), 0o700); err != nil {
			t.Fatal(err)
		}
		_, runErr := RunContinuous(ContinuousConfig{
			RepoRoot:     repoRoot,
			Subset:       "smoke",
			KeepEvidence: false,
			GoBinary:     fakeGo,
		})
		if runErr == nil {
			t.Fatal("expected RunContinuous to fail with fake go binary")
		}
		entries, readErr := os.ReadDir(isolatedTmp)
		if readErr != nil {
			t.Fatal(readErr)
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), "treedb-powerloss-continuous-") {
				t.Fatalf("failed RunContinuous leaked temp workdir %q", entry.Name())
			}
		}

		// Explicitly supplied OutputDir with KeepEvidence=false must also clean up
		// runner-created subdirs (binaries, evidence, inputs) on failure while
		// preserving the caller-owned OutputDir and allowing a clean retry.
		explicitOut := filepath.Join(t.TempDir(), "explicit-out")
		if err := os.MkdirAll(explicitOut, 0o755); err != nil {
			t.Fatal(err)
		}
		_, runErr = RunContinuous(ContinuousConfig{
			RepoRoot:     repoRoot,
			Subset:       "smoke",
			OutputDir:    explicitOut,
			KeepEvidence: false,
			GoBinary:     fakeGo,
		})
		if runErr == nil {
			t.Fatal("expected RunContinuous with explicit OutputDir to fail with fake go binary")
		}
		if _, statErr := os.Stat(explicitOut); statErr != nil {
			t.Fatalf("caller-owned OutputDir was removed: %v", statErr)
		}
		outEntries, readErr := os.ReadDir(explicitOut)
		if readErr != nil {
			t.Fatal(readErr)
		}
		if len(outEntries) != 0 {
			t.Fatalf("explicit OutputDir with KeepEvidence=false retained %d entries after failure: %v", len(outEntries), outEntries)
		}
		// Retry on the same OutputDir must not be rejected by requireEmptyOutputRoot.
		if err := requireEmptyOutputRoot(explicitOut); err != nil {
			t.Fatalf("explicit OutputDir not reusable after KeepEvidence=false cleanup: %v", err)
		}
	}
}

func TestValidateContinuousSummaryPathsRejectsOverlapsAndConflicts(t *testing.T) {
	workDir := t.TempDir()
	for _, sub := range []string{"binaries", "evidence", "inputs"} {
		if err := os.MkdirAll(filepath.Join(workDir, sub), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	realWorkDir, err := filepath.EvalSymlinks(workDir)
	if err != nil {
		t.Fatal(err)
	}

	// Valid distinct summary paths directly under workDir are accepted.
	gotJSON, gotMD, err := validateContinuousSummaryPaths(workDir, realWorkDir, filepath.Join(workDir, "summary.json"), filepath.Join(workDir, "summary.md"), true)
	if err != nil {
		t.Fatalf("valid summary paths rejected: %v", err)
	}
	if gotJSON != filepath.Join(realWorkDir, "summary.json") || gotMD != filepath.Join(realWorkDir, "summary.md") {
		t.Fatalf("resolved summary paths=(%q,%q) want under %q", gotJSON, gotMD, realWorkDir)
	}

	// Identical JSON and MD paths are rejected.
	samePath := filepath.Join(workDir, "summary.out")
	if _, _, err := validateContinuousSummaryPaths(workDir, realWorkDir, samePath, samePath, false); err == nil || !strings.Contains(err.Error(), "same path") {
		t.Fatalf("identical summary paths err=%v", err)
	}

	// Summary paths inside binaries/, evidence/, or inputs/ are rejected.
	for _, sub := range []string{"binaries", "evidence", "inputs"} {
		badJSON := filepath.Join(workDir, sub, "summary.json")
		if _, _, err := validateContinuousSummaryPaths(workDir, realWorkDir, badJSON, "", true); err == nil || !strings.Contains(err.Error(), "overlaps runner-managed") {
			t.Fatalf("summary-json in %s err=%v", sub, err)
		}
		badMD := filepath.Join(workDir, sub, "case", "operation_trace.json")
		if _, _, err := validateContinuousSummaryPaths(workDir, realWorkDir, "", badMD, true); err == nil || !strings.Contains(err.Error(), "overlaps runner-managed") {
			t.Fatalf("summary-md in %s err=%v", sub, err)
		}
	}

	// SummaryMDPath conflicting with pinned continuous_summary.json when KeepEvidence=true is rejected.
	if _, _, err := validateContinuousSummaryPaths(workDir, realWorkDir, "", filepath.Join(workDir, "continuous_summary.json"), true); err == nil || !strings.Contains(err.Error(), "continuous_summary.json") {
		t.Fatalf("summary-md colliding with continuous_summary.json err=%v", err)
	}

	if runtime.GOOS != "windows" {
		linkToEvidence := filepath.Join(t.TempDir(), "ev-link")
		if err := os.Symlink(filepath.Join(workDir, "evidence"), linkToEvidence); err != nil {
			t.Fatal(err)
		}
		if _, _, err := validateContinuousSummaryPaths(workDir, realWorkDir, filepath.Join(linkToEvidence, "summary.json"), "", true); err == nil || !strings.Contains(err.Error(), "overlaps runner-managed") {
			t.Fatalf("symlinked summary-json into evidence err=%v", err)
		}
		// Symlink-plus-".." path attempting to escape into continuous_summary.json or evidence/.
		symlinkDotDot := linkToEvidence + "/../continuous_summary.json"
		if _, _, err := validateContinuousSummaryPaths(workDir, realWorkDir, "", symlinkDotDot, true); err == nil || !strings.Contains(err.Error(), `".."`) {
			t.Fatalf("symlink-plus-dotdot summary-md err=%v", err)
		}
		danglingMD := filepath.Join(t.TempDir(), "dangling-summary.md")
		if err := os.Symlink(filepath.Join(workDir, "continuous_summary.json"), danglingMD); err != nil {
			t.Fatal(err)
		}
		if _, _, err := validateContinuousSummaryPaths(workDir, realWorkDir, "", danglingMD, true); err == nil || !strings.Contains(err.Error(), "symlink") {
			t.Fatalf("dangling symlink summary-md to continuous_summary.json err=%v", err)
		}
	}

	// Rejected summary path in RunContinuous must leave caller's empty OutputDir untouched.
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	cleanOut := filepath.Join(t.TempDir(), "clean-out")
	if err := os.MkdirAll(cleanOut, 0o755); err != nil {
		t.Fatal(err)
	}
	_, err = RunContinuous(ContinuousConfig{
		RepoRoot:      repoRoot,
		Subset:        "smoke",
		OutputDir:     cleanOut,
		KeepEvidence:  true,
		SummaryMDPath: filepath.Join(cleanOut, "evidence", "summary.md"),
	})
	if err == nil || !strings.Contains(err.Error(), "overlaps runner-managed") {
		t.Fatalf("expected overlapping summary-md rejection in RunContinuous, got err=%v", err)
	}
	entries, readErr := os.ReadDir(cleanOut)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if len(entries) != 0 {
		t.Fatalf("rejected summary path dirtied empty OutputDir with %d entries: %v", len(entries), entries)
	}
}
