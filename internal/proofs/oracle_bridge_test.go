package proofs

import (
	"encoding/json"
	"go/parser"
	"go/token"
	"os"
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

import "testing"

func TestSampleDiff(t *testing.T) {}
`
	if err := os.WriteFile(filepath.Join(pkgDir, "sample_test.go"), []byte(goTestSrc), 0o644); err != nil {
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


