package proofs

import (
	"bytes"
	"encoding/json"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// fatalCaptureTB wraps a *testing.T to intercept Fatalf/Fatal/Skipf/Skip calls
// without failing the outer test, allowing us to prove fail-closed behavior.
type fatalCaptureTB struct {
	testing.TB
	fatalCalled bool
	skipCalled  bool
	fatalMsg    string
}

type fatalSentinel struct{}

func (f *fatalCaptureTB) Helper() {}

func (f *fatalCaptureTB) Logf(format string, args ...any) {}

func (f *fatalCaptureTB) Fatal(args ...any) {
	f.fatalCalled = true
	f.fatalMsg = strings.TrimSpace(formatArgs(args...))
	panic(fatalSentinel{})
}

func (f *fatalCaptureTB) Fatalf(format string, args ...any) {
	f.fatalCalled = true
	f.fatalMsg = formatSprintf(format, args...)
	panic(fatalSentinel{})
}

func (f *fatalCaptureTB) Skip(args ...any) {
	f.skipCalled = true
	panic(fatalSentinel{})
}

func (f *fatalCaptureTB) Skipf(format string, args ...any) {
	f.skipCalled = true
	panic(fatalSentinel{})
}

func (f *fatalCaptureTB) Cleanup(fn func()) {
	f.TB.Cleanup(fn)
}

func formatArgs(args ...any) string {
	b, _ := json.Marshal(args)
	return string(b)
}

func formatSprintf(format string, args ...any) string {
	// Keep helper minimal; testing.TB already receives formatted messages in real runs.
	if len(args) == 0 {
		return format
	}
	return format
}

func TestOracleBridgeFailClosedWhenRequired(t *testing.T) {
	t.Setenv("TREEDB_LEAN_ORACLE", filepath.Join(t.TempDir(), "does-not-exist-oracle"))
	t.Setenv("TREEDB_REQUIRE_LEAN_ORACLE", "1")

	capTB := &fatalCaptureTB{TB: t}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(fatalSentinel); !ok {
					panic(r)
				}
			}
		}()
		_ = OpenOracle(capTB)
	}()

	if capTB.skipCalled {
		t.Fatalf("OpenOracle skipped instead of failing closed when TREEDB_REQUIRE_LEAN_ORACLE=1")
	}
	if !capTB.fatalCalled {
		t.Fatalf("OpenOracle did not call Fatal/Fatalf when TREEDB_REQUIRE_LEAN_ORACLE=1 and binary is missing")
	}
}

func TestOracleBridgeZeroLeanFallbackWhenNotRequired(t *testing.T) {
	t.Setenv("TREEDB_LEAN_ORACLE", filepath.Join(t.TempDir(), "does-not-exist-oracle"))
	t.Setenv("TREEDB_REQUIRE_LEAN_ORACLE", "")

	client := OpenOracle(t)
	if client != nil {
		t.Fatalf("expected nil OracleClient when binary is absent and TREEDB_REQUIRE_LEAN_ORACLE is unset, got %v", client)
	}
}

func TestOracleBridgePingAndRoundTrip(t *testing.T) {
	client := OpenOracle(t)
	if client == nil {
		t.Logf("live Lean oracle binary absent and TREEDB_REQUIRE_LEAN_ORACLE unset; verifying fallback path only")
		return
	}

	ping, err := client.Ping()
	if err != nil {
		t.Fatalf("Ping failed: %v", err)
	}
	if ping.Protocol != "treedb-lean-oracle/v1" {
		t.Fatalf("unexpected protocol %q, want %q", ping.Protocol, "treedb-lean-oracle/v1")
	}
	if strings.TrimSpace(ping.LeanVersion) == "" {
		t.Fatalf("expected non-empty lean_version in ping response")
	}

	// Unknown domain/op must return an error without crashing the persistent server loop.
	if _, err := client.CallRaw("ping", "nope", json.RawMessage(`{}`)); err == nil {
		t.Fatalf("expected error for unsupported ping op 'nope', got nil")
	}
	if _, err := client.Call("crc", "nonexistent_op", map[string]any{"x": 1}); err == nil {
		t.Fatalf("expected error for unsupported crc op, got nil")
	}
	if _, err := client.Call("unknown_domain", "noop", nil); err == nil {
		t.Fatalf("expected error for unknown domain, got nil")
	}

	// Malformed JSON line must return ok=false without crashing the persistent server loop.
	malformedResp, err := client.sendRawLine([]byte("{not valid json"))
	if err != nil {
		t.Fatalf("sendRawLine on malformed JSON failed transport: %v", err)
	}
	if malformedResp.OK || malformedResp.Error == "" {
		t.Fatalf("expected ok=false with error message for malformed JSON, got %+v", malformedResp)
	}

	// Verify server survived protocol errors and meets >= 1,000 round-trips/sec throughput.
	const rounds = 200
	start := time.Now()
	for i := 0; i < rounds; i++ {
		res, err := client.Ping()
		if err != nil {
			t.Fatalf("Ping round %d failed after error recovery: %v", i, err)
		}
		if res.Protocol != "treedb-lean-oracle/v1" {
			t.Fatalf("unexpected protocol on round %d: %q", i, res.Protocol)
		}
	}
	elapsed := time.Since(start)
	rps := float64(rounds) / elapsed.Seconds()
	t.Logf("Lean NDJSON oracle throughput: %d pings in %v (%.0f round-trips/sec)", rounds, elapsed, rps)
	if rps < 1000 {
		t.Fatalf("Lean NDJSON oracle throughput %.0f round-trips/sec is below 1,000 round-trips/sec floor", rps)
	}
}

func TestShrinkCounterexampleDeterministic(t *testing.T) {
	initial := []int{1, 2, 3, 4, 5, 6, 7, 8}
	next := func(s []int) [][]int {
		if len(s) <= 1 {
			return nil
		}
		out := make([][]int, 0, len(s))
		for i := range s {
			c := make([]int, 0, len(s)-1)
			c = append(c, s[:i]...)
			c = append(c, s[i+1:]...)
			out = append(out, c)
		}
		return out
	}
	stillFails := func(s []int) bool {
		has3, has7 := false, false
		for _, v := range s {
			if v == 3 {
				has3 = true
			}
			if v == 7 {
				has7 = true
			}
		}
		return has3 && has7
	}

	min1, steps1 := Shrink(initial, next, stillFails, 64)
	min2, steps2 := Shrink(initial, next, stillFails, 64)

	if len(min1) != 2 || min1[0] != 3 || min1[1] != 7 {
		t.Fatalf("unexpected minimal counterexample: %v (want [3 7])", min1)
	}
	if steps1 != 6 || steps2 != steps1 || len(min2) != len(min1) {
		t.Fatalf("shrinker not deterministic: run1=(%v,%d) run2=(%v,%d)", min1, steps1, min2, steps2)
	}

	scaffold := FormatCounterexampleScaffold(
		"command_wal",
		"classify",
		[]byte(`{"frames":[3,7]}`),
		[]byte(`{"ok":true}`),
		[]byte(`{"ok":false}`),
	)
	for _, want := range []string{
		"command_wal",
		"classify",
		"func TestRegression_",
		"theorem counterexample_command_wal_",
	} {
		if !strings.Contains(scaffold, want) {
			t.Fatalf("scaffold missing expected snippet %q:\n%s", want, scaffold)
		}
	}
}

func TestProofContractGuardDetectsOrphanGoSymbol(t *testing.T) {
	// Disable required-Lean mode for this synthetic Go-AST/JSON-schema test dir
	// (real Lean compiler verification is tested in TestProofContractGuardWithLiveLeanCompiler).
	t.Setenv(EnvRequireLeanOracle, "")
	root := t.TempDir()

	// Create minimal Lean module file on disk.
	leanDir := filepath.Join(root, "internal", "proofs", "TreedbProofs")
	if err := os.MkdirAll(leanDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte("namespace TreeDBProofs\nend TreeDBProofs\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Create minimal Go package with known symbols and test functions.
	pkgDir := filepath.Join(root, "internal", "sample")
	if err := os.MkdirAll(pkgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	goSrc := `package sample

type Foo struct{}

func (f *Foo) Bar() {}
`
	if err := os.WriteFile(filepath.Join(pkgDir, "sample.go"), []byte(goSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	goTestSrc := `package sample

import ` + "`testing`" + `

func TestSampleDiff(t *testing.T) {}

func Testhelper(t *testing.T) {}

func helperNotATest() {}

func TestBadSig(x int) {}
`
	if err := os.WriteFile(filepath.Join(pkgDir, "sample_test.go"), []byte(goTestSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	disabledTestSrc := `package sample

import "testing"

func TestDisabled(t *testing.T) {}
`
	if err := os.WriteFile(filepath.Join(pkgDir, "_disabled_test.go"), []byte(disabledTestSrc), 0o644); err != nil {
		t.Fatal(err)
	}

	contractsDir := filepath.Join(root, "internal", "proofs", "contracts")
	if err := os.MkdirAll(contractsDir, 0o755); err != nil {
		t.Fatal(err)
	}

	validContract := ProofContract{
		Domain:     "sample",
		LeanModule: "Sample",
		Theorems:   []string{"TreeDBProofs.sample_thm"},
		GoSymbols: []ContractGoSymbol{
			{File: "internal/sample/sample.go", Symbol: "Foo.Bar"},
		},
		DiffTests: []ContractDiffTest{
			{Package: "internal/sample", TestName: "TestSampleDiff"},
		},
	}
	writeContract := func(c ProofContract) {
		b, err := json.MarshalIndent(c, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(contractsDir, "sample.json"), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Valid contract passes Go AST + file-existence checks.
	writeContract(validContract)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected valid contract to pass, got error: %v", err)
	}

	// 2. Orphan Go symbol must be rejected.
	badGo := validContract
	badGo.GoSymbols = []ContractGoSymbol{
		{File: "internal/sample/sample.go", Symbol: "Foo.MissingMethod"},
	}
	writeContract(badGo)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject orphan Go symbol Foo.MissingMethod")
	}

	// 3. Missing Lean module file must be rejected.
	badMod := validContract
	badMod.LeanModule = "DoesNotExist"
	writeContract(badMod)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject missing Lean module file DoesNotExist.lean")
	}

	// 4. Dotted Lean module names (TreedbProofs.Nested.Test) must resolve to nested path segments.
	nestedLeanDir := filepath.Join(leanDir, "Nested")
	if err := os.MkdirAll(nestedLeanDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(nestedLeanDir, "Test.lean"), []byte("namespace TreeDBProofs.Nested\nend TreeDBProofs.Nested\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	writeContract(validContract)
	nestedModContract := validContract
	nestedModContract.Domain = "nested"
	nestedModContract.LeanModule = "TreedbProofs.Nested.Test"
	nestedBytes, err := json.MarshalIndent(nestedModContract, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	nestedContractPath := filepath.Join(contractsDir, "nested.json")
	if err := os.WriteFile(nestedContractPath, nestedBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to resolve dotted Lean module TreedbProofs.Nested.Test: %v", err)
	}
	if err := os.Remove(nestedContractPath); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(nestedLeanDir); err != nil {
		t.Fatal(err)
	}

	// 5. Missing, non-Test, wrong-signature, lowercase-after-Test, and _disabled diff_tests must be rejected.
	for _, badTest := range []string{"TestDoesNotExist", "helperNotATest", "TestBadSig", "Testhelper", "TestDisabled"} {
		badDiff := validContract
		badDiff.DiffTests = []ContractDiffTest{
			{Package: "internal/sample", TestName: badTest},
		}
		writeContract(badDiff)
		if err := verifyProofContracts(root, contractsDir); err == nil {
			t.Fatalf("expected contract guard to reject diff test %q", badTest)
		}
	}

	// 6. Missing mutation_tests must be rejected; valid mutation_tests must pass.
	badMut := validContract
	badMut.MutationTests = []string{"TestDoesNotExist"}
	writeContract(badMut)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject missing mutation test TestDoesNotExist")
	}
	goodMut := validContract
	goodMut.MutationTests = []string{"TestSampleDiff"}
	writeContract(goodMut)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to accept valid mutation test TestSampleDiff: %v", err)
	}

	// 7. Unknown JSON keys, exact duplicate keys, case-insensitive and Unicode case-folding duplicate keys must fail closed.
	for name, badJSON := range map[string]string{
		"unknown_key": `{
  "domain": "sample",
  "lean_module": "Sample",
  "theorems": [],
  "go_symbols": [{"file": "internal/sample/sample.go", "symbol": "Foo.Bar"}],
  "diff_test": [{"package": "internal/sample", "test_name": "TestSampleDiff"}]
}`,
		"exact_dup": `{
  "domain": "sample",
  "domain": "sample",
  "lean_module": "Sample",
  "theorems": [],
  "go_symbols": [{"file": "internal/sample/sample.go", "symbol": "Foo.Bar"}],
  "diff_tests": [{"package": "internal/sample", "test_name": "TestSampleDiff"}]
}`,
		"case_dup": `{
  "domain": "sample",
  "lean_module": "Sample",
  "theorems": [],
  "THEOREMS": [],
  "go_symbols": [{"file": "internal/sample/sample.go", "symbol": "Foo.Bar"}],
  "diff_tests": [{"package": "internal/sample", "test_name": "TestSampleDiff"}]
}`,
		"unicode_fold_dup": `{
  "domain": "sample",
  "lean_module": "Sample",
  "theorems": [],
  "theoremſ": [],
  "go_symbols": [{"file": "internal/sample/sample.go", "symbol": "Foo.Bar"}],
  "diff_tests": [{"package": "internal/sample", "test_name": "TestSampleDiff"}]
}`,
	} {
		if err := os.WriteFile(filepath.Join(contractsDir, "sample.json"), []byte(badJSON), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := verifyProofContracts(root, contractsDir); err == nil {
			t.Fatalf("expected contract guard to reject %s JSON", name)
		}
	}

	// 8. Missing or empty contracts directory must fail closed.
	if err := verifyProofContracts(root, filepath.Join(root, "does-not-exist-contracts")); err == nil {
		t.Fatalf("expected contract guard to fail closed on missing contracts directory")
	}
	emptyContractsDir := filepath.Join(root, "empty-contracts")
	if err := os.MkdirAll(emptyContractsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := verifyProofContracts(root, emptyContractsDir); err == nil {
		t.Fatalf("expected contract guard to fail closed on empty contracts directory")
	}

	// 9. Lean `#print axioms` output regex and guillemet normalization unit checks.
	if m := reLeanAxiomLine.FindStringSubmatch("'TreeDBProofs.foo'' depends on axioms: [propext]"); m == nil || m[1] != "TreeDBProofs.foo'" {
		t.Fatalf("expected reLeanAxiomLine to extract TreeDBProofs.foo', got %v", m)
	}
	if m := reLeanAxiomLine.FindStringSubmatch("'TreeDBProofs.foo'' does not depend on any axioms"); m == nil || m[1] != "TreeDBProofs.foo'" {
		t.Fatalf("expected reLeanAxiomLine to extract TreeDBProofs.foo' (no axioms), got %v", m)
	}
	if got := normalizeLeanIdent("TreeDBProofs.«exampleName»"); got != "TreeDBProofs.exampleName" {
		t.Fatalf("normalizeLeanIdent(«exampleName») = %q, want TreeDBProofs.exampleName", got)
	}
	if got := normalizeLeanIdent("TreeDBProofs.«a.b»"); got != "TreeDBProofs.«a.b»" {
		t.Fatalf("normalizeLeanIdent(«a.b») = %q, want TreeDBProofs.«a.b»", got)
	}

	// 10. Negative controls for reverse completeness and unique domain enforcement.
	writeContract(validContract)
	t.Run("uncovered_lean_module", func(t *testing.T) {
		extraLean := filepath.Join(leanDir, "Uncovered.lean")
		if err := os.WriteFile(extraLean, []byte("namespace TreeDBProofs\nend TreeDBProofs\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Remove(extraLean) })
		err := verifyProofContracts(root, contractsDir)
		if err == nil {
			t.Fatalf("expected contract guard to reject uncovered Lean module Uncovered.lean")
		}
		if !strings.Contains(err.Error(), "uncovered Lean module") || !strings.Contains(err.Error(), "Uncovered.lean") {
			t.Fatalf("expected uncovered Lean module error naming Uncovered.lean, got: %v", err)
		}
	})

	t.Run("duplicate_domain", func(t *testing.T) {
		extraLean := filepath.Join(leanDir, "DuplicateDomain.lean")
		if err := os.WriteFile(extraLean, []byte("namespace TreeDBProofs\nend TreeDBProofs\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Remove(extraLean) })
		dupContract := validContract
		dupContract.LeanModule = "TreedbProofs.DuplicateDomain"
		b, err := json.MarshalIndent(dupContract, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		dupPath := filepath.Join(contractsDir, "sample_dup.json")
		if err := os.WriteFile(dupPath, b, 0o644); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Remove(dupPath) })
		err = verifyProofContracts(root, contractsDir)
		if err == nil {
			t.Fatalf("expected contract guard to reject duplicate domain %q", dupContract.Domain)
		}
		if !strings.Contains(err.Error(), "duplicate domain") {
			t.Fatalf("expected duplicate domain error, got: %v", err)
		}
	})
}

func TestProofContractGuardWithLiveLeanCompiler(t *testing.T) {
	required := envBool(EnvRequireLeanOracle)
	repoRoot, err := findRepoRoot()
	if err != nil {
		t.Fatal(err)
	}
	lakeBin := findLakeBinary(filepath.Join(repoRoot, "internal", "proofs"))
	if lakeBin == "" {
		if required {
			t.Fatalf("%s=1: 'lake' not found for live Lean compiler contract test", EnvRequireLeanOracle)
		}
		t.Logf("lake binary absent and %s unset; skipping live Lean compiler contract test", EnvRequireLeanOracle)
		return
	}
	if !required {
		_, oracleExists := ResolveOracleBinary()
		oleanInfo, oleanErr := os.Stat(filepath.Join(repoRoot, "internal", "proofs", ".lake", "build", "lib", "lean"))
		if !oracleExists || oleanErr != nil || !oleanInfo.IsDir() {
			t.Logf("prebuilt Lean workspace/oracle absent and %s unset; skipping live Lean compiler contract test", EnvRequireLeanOracle)
			return
		}
	}
	toolchainBytes, err := os.ReadFile(filepath.Join(repoRoot, "internal", "proofs", "lean-toolchain"))
	if err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	proofsDir := filepath.Join(root, "internal", "proofs")
	leanDir := filepath.Join(proofsDir, "TreedbProofs")
	contractsDir := filepath.Join(proofsDir, "contracts")
	if err := os.MkdirAll(leanDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(contractsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(proofsDir, "lean-toolchain"), toolchainBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	lakefile := `name = "treedb_proofs_test"
defaultTargets = ["TreedbProofs"]

[[lean_lib]]
name = "TreedbProofs"
`
	if err := os.WriteFile(filepath.Join(proofsDir, "lakefile.toml"), []byte(lakefile), 0o644); err != nil {
		t.Fatal(err)
	}

	t.Setenv(EnvRequireLeanOracle, "1")
	writeContract := func(theorems []string) {
		c := ProofContract{
			Domain:     "sample",
			LeanModule: "Sample",
			Theorems:   theorems,
		}
		b, err := json.MarshalIndent(c, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(contractsDir, "sample.json"), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Valid Lean theorem with #print axioms must pass via real Lean compiler.
	validLean := `namespace TreeDBProofs
theorem sample_thm : True := trivial
end TreeDBProofs
#print axioms TreeDBProofs.sample_thm
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(validLean), 0o644); err != nil {
		t.Fatal(err)
	}
	writeContract([]string{"TreeDBProofs.sample_thm"})
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected live Lean compiler contract check to pass, got: %v", err)
	}

	// 2. Missing #print axioms must be caught by real Lean compiler.
	noAuditLean := `namespace TreeDBProofs
theorem sample_thm : True := trivial
end TreeDBProofs
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(noAuditLean), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected live Lean compiler contract check to reject theorem missing #print axioms")
	}

	// 3. Renamed theorem (sample_thm₂) must fail closed for contract expecting TreeDBProofs.sample_thm.
	renamedLean := `namespace TreeDBProofs
theorem sample_thm₂ : True := trivial
end TreeDBProofs
#print axioms TreeDBProofs.sample_thm₂
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(renamedLean), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected live Lean compiler contract check to reject renamed theorem sample_thm₂")
	}

	// 4. Reverse theorem completeness: unlisted exported theorem must be rejected
	// both when contract lists other theorems AND when contract has `theorems: []`.
	t.Run("unlisted_exported_theorem", func(t *testing.T) {
		twoThmLean := `namespace TreeDBProofs
theorem sample_thm : True := trivial
theorem unlisted_thm : True := trivial
end TreeDBProofs
#print axioms TreeDBProofs.sample_thm
#print axioms TreeDBProofs.unlisted_thm
`
		if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(twoThmLean), 0o644); err != nil {
			t.Fatal(err)
		}
		writeContract([]string{"TreeDBProofs.sample_thm"})
		err := verifyProofContracts(root, contractsDir)
		if err == nil {
			t.Fatalf("expected live Lean compiler contract check to reject unlisted exported theorem unlisted_thm")
		}
		if !strings.Contains(err.Error(), "TreeDBProofs.unlisted_thm") || !strings.Contains(err.Error(), "not listed in contract") {
			t.Fatalf("expected unlisted theorem error naming TreeDBProofs.unlisted_thm, got: %v", err)
		}
	})

	t.Run("unlisted_exported_theorem_with_empty_contract_theorems", func(t *testing.T) {
		if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(validLean), 0o644); err != nil {
			t.Fatal(err)
		}
		writeContract([]string{})
		err := verifyProofContracts(root, contractsDir)
		if err == nil {
			t.Fatalf("expected live Lean compiler contract check to reject unlisted theorem even when contract 'theorems' is empty")
		}
		if !strings.Contains(err.Error(), "TreeDBProofs.sample_thm") || !strings.Contains(err.Error(), "not listed in contract") {
			t.Fatalf("expected unlisted theorem error naming TreeDBProofs.sample_thm, got: %v", err)
		}
	})

	t.Run("empty_contract_theorems_passes_for_helper_only_module", func(t *testing.T) {
		helperOnlyLean := `namespace TreeDBProofs
def helperOnly : Nat := 1
end TreeDBProofs
`
		if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(helperOnlyLean), 0o644); err != nil {
			t.Fatal(err)
		}
		writeContract([]string{})
		if err := verifyProofContracts(root, contractsDir); err != nil {
			t.Fatalf("expected helper-only Lean module with empty theorems array to pass, got: %v", err)
		}
	})
}
func TestCheckOrUpdateVectorsLifecycle(t *testing.T) {
	client := OpenOracle(t)
	vecPath := filepath.Join(t.TempDir(), "ping_vectors.json")
	seeds := []GoldenVector{
		{
			Name:  "ping_basic",
			Op:    "",
			Input: json.RawMessage(`{}`),
		},
	}

	if client == nil {
		// In zero-Lean fallback mode, write a golden vector file and verify it loads cleanly.
		raw := `{"domain":"ping","vectors":[{"name":"ping_basic","op":"","input":{},"expected":{"lean_version":"4.22.0-rc2","protocol":"treedb-lean-oracle/v1"}}]}`
		if err := os.WriteFile(vecPath, []byte(raw), 0o644); err != nil {
			t.Fatal(err)
		}
		loaded := CheckOrUpdateVectorsAt(t, nil, vecPath, "ping", seeds)
		if len(loaded) != 1 || loaded[0].Name != "ping_basic" {
			t.Fatalf("unexpected fallback vectors: %+v", loaded)
		}

		// Explicitly encoded JSON null expected value must still be accepted in fallback mode.
		rawNull := `{"domain":"ping","vectors":[{"name":"ping_basic","op":"","input":{},"expected":null}]}`
		if err := os.WriteFile(vecPath, []byte(rawNull), 0o644); err != nil {
			t.Fatal(err)
		}
		loadedNull := CheckOrUpdateVectorsAt(t, nil, vecPath, "ping", seeds)
		if len(loadedNull) != 1 || string(loadedNull[0].Expected) != "null" {
			t.Fatalf("expected explicit null to be accepted, got %+v", loadedNull)
		}

		// Missing/omitted expected field must fail closed in fallback mode.
		rawMissing := `{"domain":"ping","vectors":[{"name":"ping_basic","op":"","input":{}}]}`
		if err := os.WriteFile(vecPath, []byte(rawMissing), 0o644); err != nil {
			t.Fatal(err)
		}
		capMissing := &fatalCaptureTB{TB: t}
		func() {
			defer func() {
				if r := recover(); r != nil {
					if _, ok := r.(fatalSentinel); !ok {
						panic(r)
					}
				}
			}()
			_ = CheckOrUpdateVectorsAt(capMissing, nil, vecPath, "ping", seeds)
		}()
		if !capMissing.fatalCalled {
			t.Fatalf("expected CheckOrUpdateVectorsAt to reject missing 'expected' field in fallback mode")
		}
		return
	}

	// 1. Update golden vectors from live Lean oracle.
	t.Setenv(EnvUpdateLeanVectors, "1")
	updated := CheckOrUpdateVectorsAt(t, client, vecPath, "ping", seeds)
	if len(updated) != 1 {
		t.Fatalf("expected 1 updated vector, got %d", len(updated))
	}

	// 2. Verify golden vectors against live Lean oracle.
	t.Setenv(EnvUpdateLeanVectors, "")
	verified := CheckOrUpdateVectorsAt(t, client, vecPath, "ping", seeds)
	if len(verified) != 1 {
		t.Fatalf("expected 1 verified vector, got %d", len(verified))
	}
	gotCanon, err := canonicalJSON(verified[0].Expected)
	if err != nil {
		t.Fatalf("canonicalize verified expected: %v", err)
	}
	if string(gotCanon) != string(updated[0].Expected) {
		t.Fatalf("verified vectors mismatch: got %s, want %s", string(gotCanon), string(updated[0].Expected))
	}

	// 3. Corrupt expected output and verify CheckOrUpdateVectorsAt fails immediately.
	corrupt := GoldenVectorFile{
		Domain: "ping",
		Vectors: []GoldenVector{
			{
				Name:     "ping_basic",
				Op:       "",
				Input:    json.RawMessage(`{}`),
				Expected: json.RawMessage(`{"protocol":"wrong-protocol"}`),
			},
		},
	}
	b, err := json.MarshalIndent(corrupt, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(vecPath, b, 0o644); err != nil {
		t.Fatal(err)
	}

	capTB := &fatalCaptureTB{TB: t}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(fatalSentinel); !ok {
					panic(r)
				}
			}
		}()
		_ = CheckOrUpdateVectorsAt(capTB, client, vecPath, "ping", seeds)
	}()
	if !capTB.fatalCalled {
		t.Fatalf("expected CheckOrUpdateVectorsAt to fail on drifted golden vector when live Lean oracle is active")
	}

	// 4. Drift op/input on disk while keeping vector name and verify seed drift is rejected.
	seedDrift := GoldenVectorFile{
		Domain: "ping",
		Vectors: []GoldenVector{
			{
				Name:     "ping_basic",
				Op:       "echo",
				Input:    json.RawMessage(`{"changed":true}`),
				Expected: json.RawMessage(`{"changed":true}`),
			},
		},
	}
	sb, err := json.MarshalIndent(seedDrift, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(vecPath, sb, 0o644); err != nil {
		t.Fatal(err)
	}

	capSeedTB := &fatalCaptureTB{TB: t}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(fatalSentinel); !ok {
					panic(r)
				}
			}
		}()
		_ = CheckOrUpdateVectorsAt(capSeedTB, client, vecPath, "ping", seeds)
	}()
	if !capSeedTB.fatalCalled {
		t.Fatalf("expected CheckOrUpdateVectorsAt to fail on seed op/input drift")
	}

	// 5. Missing/omitted 'expected' field must fail closed in live-Lean mode too.
	rawMissingLive := `{"domain":"ping","vectors":[{"name":"ping_basic","op":"","input":{}}]}`
	if err := os.WriteFile(vecPath, []byte(rawMissingLive), 0o644); err != nil {
		t.Fatal(err)
	}
	capMissingLive := &fatalCaptureTB{TB: t}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(fatalSentinel); !ok {
					panic(r)
				}
			}
		}()
		_ = CheckOrUpdateVectorsAt(capMissingLive, client, vecPath, "ping", seeds)
	}()
	if !capMissingLive.fatalCalled {
		t.Fatalf("expected CheckOrUpdateVectorsAt to reject missing 'expected' field in live-Lean mode")
	}

	// 6. Duplicate JSON object keys must be rejected in both update and verification modes.
	dupSeeds := []GoldenVector{
		{
			Name:  "dup_key_seed",
			Op:    "echo",
			Input: json.RawMessage(`{"n":1,"n":2}`),
		},
	}
	t.Setenv(EnvUpdateLeanVectors, "1")
	capDupUpdate := &fatalCaptureTB{TB: t}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(fatalSentinel); !ok {
					panic(r)
				}
			}
		}()
		_ = CheckOrUpdateVectorsAt(capDupUpdate, client, vecPath, "ping", dupSeeds)
	}()
	if !capDupUpdate.fatalCalled {
		t.Fatalf("expected CheckOrUpdateVectorsAt to reject duplicate JSON object keys in update mode")
	}

	t.Setenv(EnvUpdateLeanVectors, "")
	rawDupVerify := `{"domain":"ping","vectors":[{"name":"ping_basic","op":"","input":{"n":1,"n":2},"expected":{"lean_version":"4.22.0-rc2","protocol":"treedb-lean-oracle/v1"}}]}`
	if err := os.WriteFile(vecPath, []byte(rawDupVerify), 0o644); err != nil {
		t.Fatal(err)
	}
	capDupVerify := &fatalCaptureTB{TB: t}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(fatalSentinel); !ok {
					panic(r)
				}
			}
		}()
		_ = CheckOrUpdateVectorsAt(capDupVerify, client, vecPath, "ping", nil)
	}()
	if !capDupVerify.fatalCalled {
		t.Fatalf("expected CheckOrUpdateVectorsAt to reject duplicate JSON object keys in verification mode")
	}

	// 7. Duplicate top-level/vector-entry keys in the golden vector file itself must fail closed.
	rawDupEnvelope := `{"domain":"ping","domain":"ping","vectors":[{"name":"ping_basic","op":"","input":{},"expected":{"lean_version":"4.22.0-rc2","protocol":"treedb-lean-oracle/v1"}}]}`
	if err := os.WriteFile(vecPath, []byte(rawDupEnvelope), 0o644); err != nil {
		t.Fatal(err)
	}
	capDupEnv := &fatalCaptureTB{TB: t}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(fatalSentinel); !ok {
					panic(r)
				}
			}
		}()
		_ = CheckOrUpdateVectorsAt(capDupEnv, client, vecPath, "ping", nil)
	}()
	if !capDupEnv.fatalCalled {
		t.Fatalf("expected CheckOrUpdateVectorsAt to reject duplicate top-level keys in golden vector file")
	}

	// 8. Unpaired UTF-16 surrogates in golden vector JSON must be rejected before encoding/json replaces them with U+FFFD.
	rawLoneSurrogate := `{"domain":"ping","vectors":[{"name":"ping_basic","op":"echo","input":{"bad":"\ud83d"},"expected":{"bad":"\ud83d"}}]}`
	if err := os.WriteFile(vecPath, []byte(rawLoneSurrogate), 0o644); err != nil {
		t.Fatal(err)
	}
	capSurr := &fatalCaptureTB{TB: t}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(fatalSentinel); !ok {
					panic(r)
				}
			}
		}()
		_ = CheckOrUpdateVectorsAt(capSurr, client, vecPath, "ping", nil)
	}()
	if !capSurr.fatalCalled {
		t.Fatalf("expected CheckOrUpdateVectorsAt to reject unpaired UTF-16 surrogate in golden vector file")
	}

	// 9. Case-insensitive duplicate schema keys ("vectors" + "VECTORS") must fail closed,
	// while distinct-case keys inside input/expected payloads ({"k":1,"K":2}) remain valid.
	rawCaseSchemaDup := `{"domain":"ping","vectors":[{"name":"ping_basic","op":"","input":{},"expected":{"lean_version":"4.22.0-rc2","protocol":"treedb-lean-oracle/v1"}}],"VECTORS":[]}`
	if err := os.WriteFile(vecPath, []byte(rawCaseSchemaDup), 0o644); err != nil {
		t.Fatal(err)
	}
	capCaseSchema := &fatalCaptureTB{TB: t}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(fatalSentinel); !ok {
					panic(r)
				}
			}
		}()
		_ = CheckOrUpdateVectorsAt(capCaseSchema, client, vecPath, "ping", nil)
	}()
	if !capCaseSchema.fatalCalled {
		t.Fatalf("expected CheckOrUpdateVectorsAt to reject case-insensitive duplicate schema keys 'vectors' and 'VECTORS'")
	}

	rawDistinctPayloadCase := `{"domain":"ping","vectors":[{"name":"distinct_case","op":"echo","input":{"k":1,"K":2},"expected":{"k":1,"K":2}}]}`
	if err := os.WriteFile(vecPath, []byte(rawDistinctPayloadCase), 0o644); err != nil {
		t.Fatal(err)
	}
	loadedDistinct := CheckOrUpdateVectorsAt(t, client, vecPath, "ping", nil)
	if len(loadedDistinct) != 1 || loadedDistinct[0].Name != "distinct_case" {
		t.Fatalf("expected distinct-case payload keys to be accepted, got %+v", loadedDistinct)
	}

	// 10. Invalid UTF-8 bytes in golden vector JSON must be rejected before encoding/json replaces them with U+FFFD.
	rawInvalidUTF8 := append([]byte(`{"domain":"ping","vectors":[{"name":"ping_basic","op":"echo","input":{"bad":"`), 0xff)
	rawInvalidUTF8 = append(rawInvalidUTF8, []byte(`"},"expected":{"bad":"x"}}]}`)...)
	if err := os.WriteFile(vecPath, rawInvalidUTF8, 0o644); err != nil {
		t.Fatal(err)
	}
	capUTF8 := &fatalCaptureTB{TB: t}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(fatalSentinel); !ok {
					panic(r)
				}
			}
		}()
		_ = CheckOrUpdateVectorsAt(capUTF8, client, vecPath, "ping", nil)
	}()
	if !capUTF8.fatalCalled {
		t.Fatalf("expected CheckOrUpdateVectorsAt to reject invalid UTF-8 bytes in golden vector file")
	}

	// 11. Seedless regeneration (TREEDB_UPDATE_LEAN_VECTORS=1 with empty seedVectors)
	// must fail closed and preserve the existing golden vector file untouched.
	sentinelContent := `{"domain":"ping","vectors":[{"name":"keep_me","op":"","input":{},"expected":{"protocol":"treedb-lean-oracle/v1"}}]}`
	if err := os.WriteFile(vecPath, []byte(sentinelContent), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv(EnvUpdateLeanVectors, "1")
	capSeedless := &fatalCaptureTB{TB: t}
	func() {
		defer func() {
			if r := recover(); r != nil {
				if _, ok := r.(fatalSentinel); !ok {
					panic(r)
				}
			}
		}()
		_ = CheckOrUpdateVectorsAt(capSeedless, client, vecPath, "ping", nil)
	}()
	if !capSeedless.fatalCalled {
		t.Fatalf("expected CheckOrUpdateVectorsAt to fail closed on TREEDB_UPDATE_LEAN_VECTORS=1 with empty seedVectors")
	}
	afterRaw, err := os.ReadFile(vecPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(afterRaw) != sentinelContent {
		t.Fatalf("seedless update modified existing golden vector file: got %q", string(afterRaw))
	}

	// 12. Missing or empty 'vectors' collection must fail closed even during seedless verification.
	t.Setenv(EnvUpdateLeanVectors, "")
	for _, emptyVecJSON := range []string{
		`{"domain":"ping"}`,
		`{"domain":"ping","vectors":[]}`,
	} {
		if err := os.WriteFile(vecPath, []byte(emptyVecJSON), 0o644); err != nil {
			t.Fatal(err)
		}
		capEmpty := &fatalCaptureTB{TB: t}
		func() {
			defer func() {
				if r := recover(); r != nil {
					if _, ok := r.(fatalSentinel); !ok {
						panic(r)
					}
				}
			}()
			_ = CheckOrUpdateVectorsAt(capEmpty, client, vecPath, "ping", nil)
		}()
		if !capEmpty.fatalCalled {
			t.Fatalf("expected CheckOrUpdateVectorsAt to reject empty/missing vectors in %s", emptyVecJSON)
		}
	}
}

func TestProofsNonTestFilesStdlibOnly(t *testing.T) {
	root, err := findRepoRoot()
	if err != nil {
		t.Fatal(err)
	}
	proofsDir := filepath.Join(root, "internal", "proofs")
	entries, err := os.ReadDir(proofsDir)
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(proofsDir, e.Name()), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", e.Name(), err)
		}
		for _, imp := range file.Imports {
			path := strings.Trim(imp.Path.Value, `"`)
			if strings.Contains(path, ".") {
				t.Fatalf("non-test file %s imports non-stdlib package %q (must import Go stdlib only to prevent import cycles)", e.Name(), path)
			}
		}
	}
}

func TestCommittedPingGoldenVectors(t *testing.T) {
	client := OpenOracle(t)
	seeds := []GoldenVector{
		{
			Name:  "ping_handshake",
			Op:    "",
			Input: json.RawMessage(`{}`),
		},
	}
	vecs := CheckOrUpdateVectors(t, client, "ping", seeds)
	if len(vecs) != 1 || vecs[0].Name != "ping_handshake" {
		t.Fatalf("unexpected committed ping golden vectors: %+v", vecs)
	}
}

func TestOracleJSONSurrogatePairsAndRFC8259Numbers(t *testing.T) {
	client := OpenOracle(t)
	if client == nil {
		t.Logf("live Lean oracle binary absent and TREEDB_REQUIRE_LEAN_ORACLE unset; skipping live JSON edge-case test")
		return
	}

	// 1. UTF-16 surrogate pair "\ud83d\ude00" must decode identically to literal "😀".
	surrogateResp, err := client.sendRawLine([]byte(`{"id":101,"domain":"ping","op":"echo","payload":{"emoji":"\ud83d\ude00"}}`))
	if err != nil {
		t.Fatalf("surrogate pair request failed: %v", err)
	}
	if !surrogateResp.OK {
		t.Fatalf("surrogate pair request returned error: %s", surrogateResp.Error)
	}
	var gotSurrogate struct {
		Emoji string `json:"emoji"`
	}
	if err := json.Unmarshal(surrogateResp.Result, &gotSurrogate); err != nil {
		t.Fatalf("decode surrogate echo result: %v", err)
	}
	if gotSurrogate.Emoji != "😀" {
		t.Fatalf("surrogate pair decoded to %q, want %q", gotSurrogate.Emoji, "😀")
	}

	// 2. Unpaired high/low surrogates must be rejected cleanly without crashing the server.
	for _, bad := range []string{
		`{"id":102,"domain":"ping","op":"echo","payload":{"bad":"\ud83d"}}`,
		`{"id":103,"domain":"ping","op":"echo","payload":{"bad":"\ude00"}}`,
		`{"id":104,"domain":"ping","op":"echo","payload":{"bad":"\ud83d\u0041"}}`,
	} {
		resp, err := client.sendRawLine([]byte(bad))
		if err != nil {
			t.Fatalf("unpaired surrogate transport failed for %s: %v", bad, err)
		}
		if resp.OK {
			t.Fatalf("expected unpaired surrogate %s to be rejected, got ok=true", bad)
		}
	}

	// 3. RFC 8259 decimal and exponent numbers (1.5, 1e3) must parse and round-trip cleanly.
	if _, err := client.CallRaw("ping", "", json.RawMessage(`{"x":1.5,"y":1e3}`)); err != nil {
		t.Fatalf("ping with RFC 8259 decimal/exponent numbers failed: %v", err)
	}
	echoNum, err := client.CallRaw("ping", "echo", json.RawMessage(`{"x":1.5,"y":1e3,"z":-2.5e-2}`))
	if err != nil {
		t.Fatalf("echo with RFC 8259 decimal/exponent numbers failed: %v", err)
	}
	var nums map[string]float64
	if err := json.Unmarshal(echoNum, &nums); err != nil {
		t.Fatalf("decode echoed RFC 8259 numbers %s: %v", string(echoNum), err)
	}
	if nums["x"] != 1.5 || nums["y"] != 1000 || nums["z"] != -0.025 {
		t.Fatalf("unexpected echoed numbers: %+v", nums)
	}

	// 4. Leading zeros in JSON numbers (01, 01.5, -01) must be rejected per RFC 8259.
	for _, bad := range []string{
		`{"id":105,"domain":"ping","op":"echo","payload":{"n":01}}`,
		`{"id":106,"domain":"ping","op":"echo","payload":{"n":01.5}}`,
		`{"id":107,"domain":"ping","op":"echo","payload":{"n":-01}}`,
	} {
		resp, err := client.sendRawLine([]byte(bad))
		if err != nil {
			t.Fatalf("leading-zero transport failed for %s: %v", bad, err)
		}
		if resp.OK {
			t.Fatalf("expected leading-zero number %s to be rejected, got ok=true", bad)
		}
	}

	// 5. Deeply nested JSON (200k open brackets) must return ok=false without crashing the server,
	// and a subsequent Ping must still succeed.
	deepResp, err := client.sendRawLine([]byte(strings.Repeat("[", 200000)))
	if err != nil {
		t.Fatalf("deeply nested JSON transport failed: %v", err)
	}
	if deepResp.OK || !strings.Contains(deepResp.Error, "nesting depth") {
		t.Fatalf("expected ok=false with nesting depth error, got %+v", deepResp)
	}
	if _, err := client.Ping(); err != nil {
		t.Fatalf("Ping failed after deeply nested JSON rejection: %v", err)
	}

	// 6. Duplicate JSON object keys must be rejected by OracleJSON.lean as well.
	dupResp, err := client.sendRawLine([]byte(`{"id":108,"domain":"ping","op":"echo","payload":{"n":1,"n":2}}`))
	if err != nil {
		t.Fatalf("duplicate key transport failed: %v", err)
	}
	if dupResp.OK || !strings.Contains(dupResp.Error, "duplicate") {
		t.Fatalf("expected ok=false with duplicate key error, got %+v", dupResp)
	}

	// 7. Negative zero (-0) must round-trip faithfully without normalizing to 0.
	negZeroRes, err := client.CallRaw("ping", "echo", json.RawMessage(`{"nz":-0}`))
	if err != nil {
		t.Fatalf("negative zero echo failed: %v", err)
	}
	if string(negZeroRes) != `{"nz":-0}` {
		t.Fatalf("expected negative zero to round-trip as {\"nz\":-0}, got %s", string(negZeroRes))
	}
}

func TestOracleBridgeSleepHelper(t *testing.T) {
	if os.Getenv("TREEDB_TEST_SLEEP_HELPER") != "1" {
		return
	}
	// Never read stdin; sleep until killed by parent timeout teardown.
	time.Sleep(30 * time.Second)
}

func TestOracleBridgeTimeoutDuringLargeWrite(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestOracleBridgeSleepHelper$")
	cmd.Env = append(os.Environ(), "TREEDB_TEST_SLEEP_HELPER=1")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		t.Fatalf("stdout pipe: %v", err)
	}
	client := &OracleClient{
		binPath: os.Args[0],
		cmd:     cmd,
		stdin:   stdin,
		stdout:  stdout,
		respCh:  make(chan readLineResult, 1),
		timeout: 50 * time.Millisecond,
	}
	cmd.Stderr = &client.stderr
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		t.Fatalf("start sleep helper: %v", err)
	}
	client.wg.Add(1)
	go client.readLoop()
	t.Cleanup(func() {
		_ = client.Close()
	})

	// 2 MiB payload exceeds OS pipe buffers, forcing stdin.Write to block on the non-reading child.
	bigPayload := bytes.Repeat([]byte("a"), 2<<20)
	rawJSON := append(append([]byte(`{"blob":"`), bigPayload...), []byte(`"}`)...)

	start := time.Now()
	_, err = client.CallRaw("ping", "", json.RawMessage(rawJSON))
	elapsed := time.Since(start)

	if err == nil {
		t.Fatalf("expected timeout error during large write to non-reading oracle, got nil")
	}
	if !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected timeout error message, got: %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("write timeout took too long: %v (want < 2s)", elapsed)
	}
}

type discardWriteCloser struct{}

func (discardWriteCloser) Write(p []byte) (int, error) { return len(p), nil }
func (discardWriteCloser) Close() error                { return nil }

func TestOracleBridgeCallRawResultPresence(t *testing.T) {
	c := &OracleClient{
		stdin:   discardWriteCloser{},
		respCh:  make(chan readLineResult, 2),
		timeout: time.Second,
	}

	// 1. ok=true with omitted 'result' field must be rejected.
	c.respCh <- readLineResult{line: []byte(`{"id":1,"ok":true}`)}
	if _, err := c.CallRaw("ping", "", json.RawMessage(`{}`)); err == nil || !strings.Contains(err.Error(), "missing required 'result'") {
		t.Fatalf("expected missing-result error for {\"id\":1,\"ok\":true}, got: %v", err)
	}

	// 2. ok=true with explicit '"result": null' must be accepted.
	c.respCh <- readLineResult{line: []byte(`{"id":2,"ok":true,"result":null}`)}
	got, err := c.CallRaw("ping", "", json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("expected explicit null result to be accepted, got error: %v", err)
	}
	if string(got) != "null" {
		t.Fatalf("expected result \"null\", got %q", string(got))
	}
}

func TestOracleBridgeBareRelativeEnvOverride(t *testing.T) {
	origPath, exists := ResolveOracleBinary()
	tmpDir := t.TempDir()
	bareName := "oracle-local"
	target := filepath.Join(tmpDir, bareName)

	if exists {
		if err := os.Symlink(origPath, target); err != nil {
			t.Fatalf("symlink oracle binary: %v", err)
		}
	} else {
		if err := os.WriteFile(target, []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatalf("write dummy oracle file: %v", err)
		}
	}

	t.Chdir(tmpDir)
	t.Setenv(EnvLeanOracle, bareName)

	resolved, ok := ResolveOracleBinary()
	if !ok {
		t.Fatalf("expected ResolveOracleBinary to find bare relative %q in cwd", bareName)
	}
	if !filepath.IsAbs(resolved) {
		t.Fatalf("expected ResolveOracleBinary to return absolute path, got %q", resolved)
	}

	if exists {
		client := OpenOracle(t)
		if client == nil {
			t.Fatalf("expected OpenOracle to launch bare relative %q", bareName)
		}
		ping, err := client.Ping()
		if err != nil {
			t.Fatalf("Ping via bare relative %q failed: %v", bareName, err)
		}
		if ping.Protocol != OracleProtocolVersion {
			t.Fatalf("unexpected protocol %q", ping.Protocol)
		}
	}
}
