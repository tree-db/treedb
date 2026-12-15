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
	root := t.TempDir()

	// Create minimal valid Lean module with theorem + #print axioms.
	leanDir := filepath.Join(root, "internal", "proofs", "TreedbProofs")
	if err := os.MkdirAll(leanDir, 0o755); err != nil {
		t.Fatal(err)
	}
	leanSrc := `namespace TreeDBProofs
theorem sample_thm : True := trivial
end TreeDBProofs
#print axioms TreeDBProofs.sample_thm
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanSrc), 0o644); err != nil {
		t.Fatal(err)
	}

	// Create minimal Go package with a known symbol and diff test.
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

	// 1. Valid contract should pass.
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

	writeContract(validContract)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected valid contract to pass, got error: %v", err)
	}

	// 2. Orphan Go symbol must be detected.
	badGo := validContract
	badGo.GoSymbols = []ContractGoSymbol{
		{File: "internal/sample/sample.go", Symbol: "Foo.MissingMethod"},
	}
	writeContract(badGo)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject orphan Go symbol Foo.MissingMethod")
	}

	// 3. Missing #print axioms must be detected.
	leanNoAudit := `namespace TreeDBProofs
theorem sample_thm : True := trivial
end TreeDBProofs
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanNoAudit), 0o644); err != nil {
		t.Fatal(err)
	}
	writeContract(validContract)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject theorem missing #print axioms")
	}
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanSrc), 0o644); err != nil {
		t.Fatal(err)
	}

	// 4. Missing diff test must be detected.
	badDiff := validContract
	badDiff.DiffTests = []ContractDiffTest{
		{Package: "internal/sample", TestName: "TestDoesNotExist"},
	}
	writeContract(badDiff)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject missing diff test TestDoesNotExist")
	}

	// 5. Non-Test helper function and wrong-signature Test function must be rejected.
	badHelper := validContract
	badHelper.DiffTests = []ContractDiffTest{
		{Package: "internal/sample", TestName: "helperNotATest"},
	}
	writeContract(badHelper)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject non-Test helper function helperNotATest")
	}

	badSig := validContract
	badSig.DiffTests = []ContractDiffTest{
		{Package: "internal/sample", TestName: "TestBadSig"},
	}
	writeContract(badSig)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject wrong-signature TestBadSig(x int)")
	}

	// 5b. Lowercase-after-Test (Testhelper) and _disabled_test.go must be rejected.
	badLower := validContract
	badLower.DiffTests = []ContractDiffTest{
		{Package: "internal/sample", TestName: "Testhelper"},
	}
	writeContract(badLower)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject Testhelper (lowercase rune after Test)")
	}

	badDisabled := validContract
	badDisabled.DiffTests = []ContractDiffTest{
		{Package: "internal/sample", TestName: "TestDisabled"},
	}
	writeContract(badDisabled)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to ignore _disabled_test.go")
	}

	// 6. Multiline Lean string literals containing theorem / #print axioms must not spoof contracts,
	// and Lean char literals like '\"' must not desynchronize string stripping.
	leanSpoof := `namespace TreeDBProofs
def quoteChar : Char := '\"'
def spoof : String := "
theorem spoofed_thm : True := trivial
#print axioms TreeDBProofs.spoofed_thm
"
theorem real_after_char : True := trivial
end TreeDBProofs
#print axioms TreeDBProofs.real_after_char
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanSpoof), 0o644); err != nil {
		t.Fatal(err)
	}
	spoofContract := validContract
	spoofContract.Theorems = []string{"TreeDBProofs.spoofed_thm"}
	writeContract(spoofContract)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to ignore theorem/#print axioms inside Lean string literals")
	}
	charContract := validContract
	charContract.Theorems = []string{"TreeDBProofs.real_after_char"}
	writeContract(charContract)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to recognize theorem after Lean char literal '\"': %v", err)
	}

	// 7. Renaming a theorem with a Unicode suffix (sample_thm -> sample_thm₂) must fail closed
	// for a contract still referencing TreeDBProofs.sample_thm.
	leanUnicodeSuffix := `namespace TreeDBProofs
theorem sample_thm₂ : True := trivial
end TreeDBProofs
#print axioms TreeDBProofs.sample_thm₂
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanUnicodeSuffix), 0o644); err != nil {
		t.Fatal(err)
	}
	writeContract(validContract)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject TreeDBProofs.sample_thm when Lean only declares sample_thm₂")
	}

	// 8. Identifier containing internal primes (sample_thm'a') must not be stripped as a char literal.
	leanInternalPrime := `namespace TreeDBProofs
theorem sample_thm'a' : True := trivial
end TreeDBProofs
#print axioms TreeDBProofs.sample_thm'a'
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanInternalPrime), 0o644); err != nil {
		t.Fatal(err)
	}
	writeContract(validContract)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject TreeDBProofs.sample_thm when Lean only declares sample_thm'a'")
	}

	// 9. Strict-implicit binder ⦃...⦄ attached to theorem name must still extract sample_thm cleanly.
	leanStrictImplicit := `namespace TreeDBProofs
theorem sample_thm⦃x : Nat⦄ : x = x := rfl
end TreeDBProofs
#print axioms TreeDBProofs.sample_thm
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanStrictImplicit), 0o644); err != nil {
		t.Fatal(err)
	}
	writeContract(validContract)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to extract sample_thm before strict-implicit binder ⦃...⦄: %v", err)
	}

	// 10. Unescaped '"' char literal immediately after an identifier/command (#check'"')
	// must be treated as a char literal and not desynchronize string stripping.
	leanCheckQuote := `namespace TreeDBProofs
#check'"'
theorem sample_thm : True := trivial
end TreeDBProofs
#print axioms TreeDBProofs.sample_thm
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanCheckQuote), 0o644); err != nil {
		t.Fatal(err)
	}
	writeContract(validContract)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to handle #check'\"' before theorem: %v", err)
	}

	// 11. Lean raw string literals (r#"..."#) containing embedded quotes, theorem, and #print axioms
	// must not spoof contracts.
	leanRawStringSpoof := `namespace TreeDBProofs
def rawSpoof : String := r#" "
theorem ghost : True := trivial
#print axioms TreeDBProofs.ghost
"#
end TreeDBProofs
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanRawStringSpoof), 0o644); err != nil {
		t.Fatal(err)
	}
	ghostContract := validContract
	ghostContract.Theorems = []string{"TreeDBProofs.ghost"}
	writeContract(ghostContract)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to ignore theorem/#print axioms inside Lean raw string literal")
	}

	// 12. Theorem declared inside an enclosing namespace (Outer / TreeDBProofs.sample) has full
	// name Outer.TreeDBProofs.sample and must NOT satisfy a contract expecting TreeDBProofs.sample.
	leanNestedNS := `namespace Outer
theorem TreeDBProofs.sample : True := trivial
#print axioms TreeDBProofs.sample
end Outer
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanNestedNS), 0o644); err != nil {
		t.Fatal(err)
	}
	nestedContract := validContract
	nestedContract.Theorems = []string{"TreeDBProofs.sample"}
	writeContract(nestedContract)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject TreeDBProofs.sample when declared inside namespace Outer")
	}
	nestedFullContract := validContract
	nestedFullContract.Theorems = []string{"Outer.TreeDBProofs.sample"}
	writeContract(nestedFullContract)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to accept Outer.TreeDBProofs.sample: %v", err)
	}

	// 12b. Dotted namespace partial close (namespace A.B ... end B) and unnamed end (namespace Outer ... end).
	leanDottedAndUnnamedEnd := `namespace A.B
section Helpers
end
end B
theorem in_a : True := trivial
end A

namespace Outer
end
theorem at_root : True := trivial

#print axioms A.in_a
#print axioms at_root
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanDottedAndUnnamedEnd), 0o644); err != nil {
		t.Fatal(err)
	}
	dottedContract := validContract
	dottedContract.Theorems = []string{"A.in_a", "at_root"}
	writeContract(dottedContract)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to handle dotted namespace partial end and unnamed end: %v", err)
	}
	wrongDotted := validContract
	wrongDotted.Theorems = []string{"A.B.in_a"}
	writeContract(wrongDotted)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject A.B.in_a after 'end B'")
	}
	wrongOuter := validContract
	wrongOuter.Theorems = []string{"Outer.at_root"}
	writeContract(wrongOuter)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject Outer.at_root after unnamed 'end'")
	}

	// 12c. mutual ... end inside namespace Outer must pop mutual, not Outer.
	leanMutualInNS := `namespace Outer
mutual
  def f : Nat := 0
end
theorem sample : True := trivial
end Outer
#print axioms Outer.sample
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanMutualInNS), 0o644); err != nil {
		t.Fatal(err)
	}
	mutualGood := validContract
	mutualGood.Theorems = []string{"Outer.sample"}
	writeContract(mutualGood)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to preserve Outer after mutual ... end: %v", err)
	}
	mutualBad := validContract
	mutualBad.Theorems = []string{"sample"}
	writeContract(mutualBad)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject bare 'sample' when declared inside namespace Outer after mutual ... end")
	}

	// 12d. Dotted Lean module names (TreedbProofs.Nested.Test) must resolve to nested path segments.
	nestedLeanDir := filepath.Join(leanDir, "Nested")
	if err := os.MkdirAll(nestedLeanDir, 0o755); err != nil {
		t.Fatal(err)
	}
	nestedModSrc := `namespace TreeDBProofs.Nested
theorem nested_thm : True := trivial
end TreeDBProofs.Nested
#print axioms TreeDBProofs.Nested.nested_thm
`
	if err := os.WriteFile(filepath.Join(nestedLeanDir, "Test.lean"), []byte(nestedModSrc), 0o644); err != nil {
		t.Fatal(err)
	}
	nestedModContract := validContract
	nestedModContract.LeanModule = "TreedbProofs.Nested.Test"
	nestedModContract.Theorems = []string{"TreeDBProofs.Nested.nested_thm"}
	writeContract(nestedModContract)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to resolve dotted Lean module TreedbProofs.Nested.Test: %v", err)
	}

	// 12e. Multiline 'private\ntheorem sample_thm' must NOT be collected as an exported theorem.
	leanMultilinePrivate := `namespace TreeDBProofs
private
theorem sample_thm : True := trivial
end TreeDBProofs
#print axioms TreeDBProofs.sample_thm
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanMultilinePrivate), 0o644); err != nil {
		t.Fatal(err)
	}
	writeContract(validContract)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject multiline private theorem sample_thm")
	}

	// 12f. Missing mutation test must fail closed; valid mutation test must pass.
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanSrc), 0o644); err != nil {
		t.Fatal(err)
	}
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

	// 12g. Leading _root_. must resolve from the root namespace, ignoring enclosing namespaces.
	leanRootQualified := `namespace A
theorem _root_.TreeDBProofs.sample : True := trivial
#print axioms _root_.TreeDBProofs.sample
end A
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanRootQualified), 0o644); err != nil {
		t.Fatal(err)
	}
	rootGood := validContract
	rootGood.Theorems = []string{"TreeDBProofs.sample"}
	writeContract(rootGood)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to accept _root_.TreeDBProofs.sample as TreeDBProofs.sample: %v", err)
	}
	rootBad := validContract
	rootBad.Theorems = []string{"A.TreeDBProofs.sample"}
	writeContract(rootBad)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject A.TreeDBProofs.sample for _root_-qualified theorem")
	}

	// 12h. Guillemet-escaped identifiers («exampleName») must normalize to match unescaped
	// #print axioms targets and contract theorem entries.
	leanGuillemet := `namespace «TreeDBProofs»
theorem «exampleName» : True := trivial
end TreeDBProofs
#print axioms TreeDBProofs.exampleName
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanGuillemet), 0o644); err != nil {
		t.Fatal(err)
	}
	guilContract := validContract
	guilContract.Theorems = []string{"TreeDBProofs.exampleName"}
	writeContract(guilContract)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to match «exampleName» with TreeDBProofs.exampleName: %v", err)
	}
	guilEscapedContract := validContract
	guilEscapedContract.Theorems = []string{"TreeDBProofs.«exampleName»"}
	writeContract(guilEscapedContract)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to match escaped contract TreeDBProofs.«exampleName»: %v", err)
	}

	// 12i. Guillemet-escaped component containing '.' («a.b») must NOT collide with hierarchical a.b.
	leanDotInGuillemet := `namespace TreeDBProofs
theorem «a.b» : True := trivial
end TreeDBProofs
#print axioms TreeDBProofs.«a.b»
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanDotInGuillemet), 0o644); err != nil {
		t.Fatal(err)
	}
	dotBadContract := validContract
	dotBadContract.Theorems = []string{"TreeDBProofs.a.b"}
	writeContract(dotBadContract)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject TreeDBProofs.a.b when Lean declares TreeDBProofs.«a.b»")
	}
	dotGoodContract := validContract
	dotGoodContract.Theorems = []string{"TreeDBProofs.«a.b»"}
	writeContract(dotGoodContract)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to accept TreeDBProofs.«a.b»: %v", err)
	}

	// 12j. `open TreeDBProofs` (scoped to enclosing section and `open ... in`) must resolve `#print axioms sample`.
	leanOpenScope := `namespace TreeDBProofs
theorem sample_a : True := trivial
theorem sample_b : True := trivial
end TreeDBProofs

section
open TreeDBProofs
#print axioms sample_a
end

open TreeDBProofs in
#print axioms sample_b
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanOpenScope), 0o644); err != nil {
		t.Fatal(err)
	}
	openGood := validContract
	openGood.Theorems = []string{"TreeDBProofs.sample_a", "TreeDBProofs.sample_b"}
	writeContract(openGood)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to resolve opened namespaces for #print axioms: %v", err)
	}

	leanOpenClosed := `namespace TreeDBProofs
theorem sample_a : True := trivial
end TreeDBProofs

section
open TreeDBProofs
end
#print axioms sample_a
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanOpenClosed), 0o644); err != nil {
		t.Fatal(err)
	}
	openClosedBad := validContract
	openClosedBad.Theorems = []string{"TreeDBProofs.sample_a"}
	writeContract(openClosedBad)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to stop resolving open TreeDBProofs after enclosing section ends")
	}

	// 12k. `open scoped TreeDBProofs` must NOT open TreeDBProofs as a theorem namespace,
	// and multiline `end\n  B` must peel only B from `namespace A.B`.
	leanOpenScoped := `namespace TreeDBProofs
theorem sample_a : True := trivial
end TreeDBProofs

open scoped TreeDBProofs
#print axioms sample_a
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanOpenScoped), 0o644); err != nil {
		t.Fatal(err)
	}
	openScopedBad := validContract
	openScopedBad.Theorems = []string{"TreeDBProofs.sample_a"}
	writeContract(openScopedBad)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to ignore 'open scoped TreeDBProofs' for theorem name resolution")
	}

	leanMultilineEnd := `namespace A.B
end
  B
theorem in_a : True := trivial
end A
#print axioms A.in_a
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanMultilineEnd), 0o644); err != nil {
		t.Fatal(err)
	}
	mlEndGood := validContract
	mlEndGood.Theorems = []string{"A.in_a"}
	writeContract(mlEndGood)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to handle multiline 'end\\n  B': %v", err)
	}
	mlEndBad := validContract
	mlEndBad.Theorems = []string{"A.B.in_a"}
	writeContract(mlEndBad)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject A.B.in_a after multiline 'end\\n  B'")
	}

	// 12l. Lean `#print axioms` output regex must parse theorem names containing apostrophes (foo').
	if m := reLeanAxiomLine.FindStringSubmatch("'TreeDBProofs.foo'' depends on axioms: [propext]"); m == nil || m[1] != "TreeDBProofs.foo'" {
		t.Fatalf("expected reLeanAxiomLine to extract TreeDBProofs.foo', got %v", m)
	}
	if m := reLeanAxiomLine.FindStringSubmatch("'TreeDBProofs.foo'' does not depend on any axioms"); m == nil || m[1] != "TreeDBProofs.foo'" {
		t.Fatalf("expected reLeanAxiomLine to extract TreeDBProofs.foo' (no axioms), got %v", m)
	}

	// 12m. `open TreeDBProofs hiding (sample_a)` must NOT resolve hidden sample_a,
	// while still resolving non-hidden sample_b.
	leanOpenHiding := `namespace TreeDBProofs
theorem sample_a : True := trivial
theorem sample_b : True := trivial
end TreeDBProofs

open TreeDBProofs hiding (sample_a)
#print axioms sample_a
#print axioms sample_b
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanOpenHiding), 0o644); err != nil {
		t.Fatal(err)
	}
	hidingBad := validContract
	hidingBad.Theorems = []string{"TreeDBProofs.sample_a"}
	writeContract(hidingBad)
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject hidden theorem sample_a under 'open TreeDBProofs hiding (sample_a)'")
	}
	hidingGood := validContract
	hidingGood.Theorems = []string{"TreeDBProofs.sample_b"}
	writeContract(hidingGood)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to accept non-hidden theorem sample_b: %v", err)
	}

	// 12n. Two open namespaces declaring the same short theorem name must both be audited
	// when `#print axioms shared` resolves across open namespaces.
	leanTwoOpenNS := `namespace NS1
theorem shared : True := trivial
end NS1
namespace NS2
theorem shared : True := trivial
end NS2

open NS1 NS2
#print axioms shared
`
	if err := os.WriteFile(filepath.Join(leanDir, "Sample.lean"), []byte(leanTwoOpenNS), 0o644); err != nil {
		t.Fatal(err)
	}
	twoOpenGood := validContract
	twoOpenGood.Theorems = []string{"NS1.shared", "NS2.shared"}
	writeContract(twoOpenGood)
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("expected contract guard to record both NS1.shared and NS2.shared across open namespaces: %v", err)
	}

	// 13. Misspelled/unknown JSON keys (e.g. "diff_test") must fail closed.
	unknownKeyJSON := `{
  "domain": "sample",
  "lean_module": "Sample",
  "theorems": ["Outer.TreeDBProofs.sample"],
  "go_symbols": [{"file": "internal/sample/sample.go", "symbol": "Foo.Bar"}],
  "diff_test": [{"package": "internal/sample", "test_name": "TestSampleDiff"}]
}`
	if err := os.WriteFile(filepath.Join(contractsDir, "sample.json"), []byte(unknownKeyJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject unknown JSON key 'diff_test'")
	}

	// 13b. Duplicate JSON keys in contract files must fail closed.
	dupKeyContractJSON := `{
  "domain": "sample",
  "domain": "sample",
  "lean_module": "Sample",
  "theorems": ["TreeDBProofs.sample"],
  "go_symbols": [{"file": "internal/sample/sample.go", "symbol": "Foo.Bar"}],
  "diff_tests": [{"package": "internal/sample", "test_name": "TestSampleDiff"}]
}`
	if err := os.WriteFile(filepath.Join(contractsDir, "sample.json"), []byte(dupKeyContractJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject duplicate JSON keys in contract file")
	}

	// 13c. Case-insensitive duplicate JSON keys ("theorems" + "THEOREMS") must fail closed.
	caseDupContractJSON := `{
  "domain": "sample",
  "lean_module": "Sample",
  "theorems": ["TreeDBProofs.sample"],
  "THEOREMS": [],
  "go_symbols": [{"file": "internal/sample/sample.go", "symbol": "Foo.Bar"}],
  "diff_tests": [{"package": "internal/sample", "test_name": "TestSampleDiff"}]
}`
	if err := os.WriteFile(filepath.Join(contractsDir, "sample.json"), []byte(caseDupContractJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject case-insensitive duplicate keys 'theorems' and 'THEOREMS'")
	}

	// 13d. Unicode case-folding duplicate JSON keys ("theorems" + "theoremſ") must fail closed.
	unicodeFoldContractJSON := `{
  "domain": "sample",
  "lean_module": "Sample",
  "theorems": ["TreeDBProofs.sample"],
  "theoremſ": [],
  "go_symbols": [{"file": "internal/sample/sample.go", "symbol": "Foo.Bar"}],
  "diff_tests": [{"package": "internal/sample", "test_name": "TestSampleDiff"}]
}`
	if err := os.WriteFile(filepath.Join(contractsDir, "sample.json"), []byte(unicodeFoldContractJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := verifyProofContracts(root, contractsDir); err == nil {
		t.Fatalf("expected contract guard to reject Unicode case-folding duplicate keys 'theorems' and 'theoremſ'")
	}

	// 14. Missing or empty contracts directory must fail closed.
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



