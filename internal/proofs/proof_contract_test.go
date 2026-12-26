package proofs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// ProofContract describes the drift-checked contract linking a Lean 4 proof
// module, Go implementation symbols, and differential / mutation tests.
type ProofContract struct {
	Domain        string             `json:"domain"`
	LeanModule    string             `json:"lean_module"`
	Theorems      []string           `json:"theorems"`
	GoSymbols     []ContractGoSymbol `json:"go_symbols"`
	DiffTests     []ContractDiffTest `json:"diff_tests"`
	MutationTests []string           `json:"mutation_tests,omitempty"`
}

// ContractGoSymbol identifies a Go declaration (top-level symbol or Type.Method)
// in a repo-relative Go source file.
type ContractGoSymbol struct {
	File   string `json:"file"`
	Symbol string `json:"symbol"`
}

// ContractDiffTest identifies a differential test function in a repo-relative Go package.
type ContractDiffTest struct {
	Package  string `json:"package"`
	TestName string `json:"test_name"`
}

func TestProofContracts(t *testing.T) {
	root, err := findRepoRoot()
	if err != nil {
		t.Fatalf("locate repo root: %v", err)
	}
	contractsDir := filepath.Join(root, "internal", "proofs", "contracts")
	if err := verifyProofContractsWithLog(root, contractsDir, t.Logf); err != nil {
		t.Fatalf("proof contract drift detected:\n%v", err)
	}
}

func verifyProofContracts(repoRoot, contractsDir string) error {
	return verifyProofContractsWithLog(repoRoot, contractsDir, nil)
}

func verifyProofContractsWithLog(repoRoot, contractsDir string, logf func(string, ...any)) error {
	entries, err := os.ReadDir(contractsDir)
	if err != nil {
		return fmt.Errorf("read contracts dir %q: %w", contractsDir, err)
	}

	var contractFiles []string
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		contractFiles = append(contractFiles, filepath.Join(contractsDir, e.Name()))
	}
	sort.Strings(contractFiles)
	if len(contractFiles) == 0 {
		return fmt.Errorf("no proof contract files (*.json) found in %q", contractsDir)
	}

	var errs []string
	seenDomains := make(map[string]string, len(contractFiles))
	contractedLeanFiles := make(map[string]bool, len(contractFiles))
	for _, path := range contractFiles {
		raw, err := os.ReadFile(path)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: read error: %v", path, err))
			continue
		}
		if err := rejectDuplicateJSONKeysCaseInsensitive(raw); err != nil {
			errs = append(errs, fmt.Sprintf("%s: invalid JSON: %v", path, err))
			continue
		}
		var c ProofContract
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&c); err != nil {
			errs = append(errs, fmt.Sprintf("%s: invalid JSON: %v", path, err))
			continue
		}
		if err := dec.Decode(&struct{}{}); err != io.EOF {
			errs = append(errs, fmt.Sprintf("%s: unexpected trailing JSON content", path))
			continue
		}
		domain := strings.TrimSpace(c.Domain)
		if domain == "" {
			errs = append(errs, fmt.Sprintf("%s: missing 'domain'", path))
			continue
		}
		if prevFile, dup := seenDomains[domain]; dup {
			errs = append(errs, fmt.Sprintf("%s (%s): duplicate domain already declared in %s", filepath.Base(path), domain, prevFile))
		} else {
			seenDomains[domain] = filepath.Base(path)
		}
		if strings.TrimSpace(c.LeanModule) == "" {
			errs = append(errs, fmt.Sprintf("%s: missing 'lean_module'", path))
			continue
		}

		// 1. Verify Go symbols via go/parser + go/ast.
		for _, gs := range c.GoSymbols {
			goPath := filepath.Join(repoRoot, filepath.FromSlash(gs.File))
			syms, err := collectGoFileSymbols(goPath)
			if err != nil {
				errs = append(errs, fmt.Sprintf("%s (%s): parse Go file %q: %v", filepath.Base(path), c.Domain, gs.File, err))
				continue
			}
			if !syms[gs.Symbol] {
				errs = append(errs, fmt.Sprintf("%s (%s): orphan Go symbol %q not found in %s", filepath.Base(path), c.Domain, gs.Symbol, gs.File))
			}
		}

		// 2. Verify Lean module exists on disk, and verify theorems + #print axioms
		// via Lean's authoritative compiler when available (or fail-closed when required).
		modName := strings.TrimPrefix(c.LeanModule, "TreedbProofs.")
		modName = strings.TrimSuffix(modName, ".lean")
		modParts := strings.Split(modName, ".")
		leanPath := filepath.Join(append([]string{repoRoot, "internal", "proofs", "TreedbProofs"}, modParts...)...) + ".lean"
		if info, statErr := os.Stat(leanPath); statErr != nil || info.IsDir() {
			errs = append(errs, fmt.Sprintf("%s (%s): Lean module file %q not found", filepath.Base(path), c.Domain, leanPath))
		} else {
			contractedLeanFiles[filepath.Clean(leanPath)] = true
			declaredThms, printedAxioms, checked, err := collectLeanTheoremsAndAxioms(repoRoot, modName, leanPath)
			if err != nil {
				errs = append(errs, fmt.Sprintf("%s (%s): inspect Lean module %q: %v", filepath.Base(path), c.Domain, leanPath, err))
			} else if !checked {
				if logf != nil {
					logf("skipping Lean compiler theorem/axiom audit for %s (%s): lake workspace not built and %s unset",
						filepath.Base(path), c.Domain, EnvRequireLeanOracle)
				}
			} else {
				contractedThms := make(map[string]bool, len(c.Theorems))
				for _, thm := range c.Theorems {
					normThm := normalizeLeanIdent(thm)
					contractedThms[normThm] = true
					if !declaredThms[normThm] {
						errs = append(errs, fmt.Sprintf("%s (%s): theorem %q not declared in %s", filepath.Base(path), c.Domain, thm, leanPath))
					}
					if !printedAxioms[normThm] {
						errs = append(errs, fmt.Sprintf("%s (%s): theorem %q missing '#print axioms' in %s", filepath.Base(path), c.Domain, thm, leanPath))
					}
				}
				var unlisted []string
				for declThm := range declaredThms {
					if !contractedThms[declThm] {
						unlisted = append(unlisted, declThm)
					}
				}
				sort.Strings(unlisted)
				for _, declThm := range unlisted {
					errs = append(errs, fmt.Sprintf("%s (%s): exported theorem %q in %s is not listed in contract 'theorems'", filepath.Base(path), c.Domain, declThm, leanPath))
				}
			}
		}

		// 3. Verify declared diff_tests exist in *_test.go of each package.
		pkgTestsCache := make(map[string]map[string]bool)
		loadPkgTests := func(pkg string) (map[string]bool, error) {
			relPkg := strings.TrimPrefix(pkg, "treedb.dev/")
			if cached, ok := pkgTestsCache[relPkg]; ok {
				return cached, nil
			}
			pkgDir := filepath.Join(repoRoot, filepath.FromSlash(relPkg))
			tests, err := collectPackageTestFuncs(pkgDir)
			if err != nil {
				return nil, err
			}
			pkgTestsCache[relPkg] = tests
			return tests, nil
		}

		var candidatePkgs []string
		seenPkg := make(map[string]bool)
		for _, dt := range c.DiffTests {
			relPkg := strings.TrimPrefix(dt.Package, "treedb.dev/")
			if !seenPkg[relPkg] {
				seenPkg[relPkg] = true
				candidatePkgs = append(candidatePkgs, relPkg)
			}
			tests, err := loadPkgTests(dt.Package)
			if err != nil {
				errs = append(errs, fmt.Sprintf("%s (%s): parse test files in package %q: %v", filepath.Base(path), c.Domain, dt.Package, err))
				continue
			}
			if !tests[dt.TestName] {
				errs = append(errs, fmt.Sprintf("%s (%s): diff test %q not found in package %s", filepath.Base(path), c.Domain, dt.TestName, dt.Package))
			}
		}

		// 4. Verify declared mutation_tests exist as runnable Go Test* functions.
		if len(c.MutationTests) > 0 {
			if len(candidatePkgs) == 0 {
				candidatePkgs = []string{"internal/proofs"}
			}
			for _, mt := range c.MutationTests {
				if pkg, testName, hasColon := strings.Cut(mt, ":"); hasColon {
					tests, err := loadPkgTests(pkg)
					if err != nil {
						errs = append(errs, fmt.Sprintf("%s (%s): parse test files for mutation test %q: %v", filepath.Base(path), c.Domain, mt, err))
						continue
					}
					if !tests[testName] {
						errs = append(errs, fmt.Sprintf("%s (%s): mutation test %q not found in package %s", filepath.Base(path), c.Domain, testName, pkg))
					}
					continue
				}
				found := false
				for _, pkg := range candidatePkgs {
					tests, err := loadPkgTests(pkg)
					if err != nil {
						continue
					}
					if tests[mt] {
						found = true
						break
					}
				}
				if !found {
					errs = append(errs, fmt.Sprintf("%s (%s): mutation test %q not found in packages %v", filepath.Base(path), c.Domain, mt, candidatePkgs))
				}
			}
		}
	}

	// 5. Reverse completeness: every Lean submodule under TreedbProofs/ must be covered by a contract.
	leanRoot := filepath.Join(repoRoot, "internal", "proofs", "TreedbProofs")
	var discoveredLean []string
	walkErr := filepath.WalkDir(leanRoot, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".lean") {
			return nil
		}
		discoveredLean = append(discoveredLean, filepath.Clean(p))
		return nil
	})
	if walkErr != nil {
		errs = append(errs, fmt.Sprintf("walk Lean submodules under %q: %v", leanRoot, walkErr))
	} else {
		sort.Strings(discoveredLean)
		for _, p := range discoveredLean {
			if !contractedLeanFiles[p] {
				rel, relErr := filepath.Rel(repoRoot, p)
				if relErr != nil {
					rel = p
				}
				errs = append(errs, fmt.Sprintf("uncovered Lean module %q has no corresponding proof contract in %s", filepath.ToSlash(rel), contractsDir))
			}
		}
	}

	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "\n"))
	}
	return nil
}

func collectGoFileSymbols(goPath string) (map[string]bool, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, goPath, nil, 0)
	if err != nil {
		return nil, err
	}
	syms := make(map[string]bool)
	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			if d.Recv == nil || len(d.Recv.List) == 0 {
				syms[d.Name.Name] = true
			} else if recvName := receiverTypeName(d.Recv.List[0].Type); recvName != "" {
				syms[recvName+"."+d.Name.Name] = true
			}
		case *ast.GenDecl:
			for _, spec := range d.Specs {
				switch s := spec.(type) {
				case *ast.TypeSpec:
					syms[s.Name.Name] = true
				case *ast.ValueSpec:
					for _, name := range s.Names {
						syms[name.Name] = true
					}
				}
			}
		}
	}
	return syms, nil
}

func receiverTypeName(expr ast.Expr) string {
	switch t := expr.(type) {
	case *ast.StarExpr:
		return receiverTypeName(t.X)
	case *ast.IndexExpr:
		return receiverTypeName(t.X)
	case *ast.IndexListExpr:
		return receiverTypeName(t.X)
	case *ast.Ident:
		return t.Name
	default:
		return ""
	}
}

func collectPackageTestFuncs(pkgDir string) (map[string]bool, error) {
	entries, err := os.ReadDir(pkgDir)
	if err != nil {
		return nil, err
	}
	fset := token.NewFileSet()
	funcs := make(map[string]bool)
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, "_test.go") || strings.HasPrefix(name, "_") || strings.HasPrefix(name, ".") {
			continue
		}
		matched, err := build.Default.MatchFile(pkgDir, name)
		if err != nil {
			return nil, err
		}
		if !matched {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(pkgDir, name), nil, 0)
		if err != nil {
			return nil, err
		}
		testingAlias := testingImportAlias(file)
		if testingAlias == "" {
			continue
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil {
				continue
			}
			if isRunnableGoTestFunc(fn, testingAlias) {
				funcs[fn.Name.Name] = true
			}
		}
	}
	return funcs, nil
}

func testingImportAlias(file *ast.File) string {
	for _, imp := range file.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil || path != "testing" {
			continue
		}
		if imp.Name != nil {
			if imp.Name.Name == "_" {
				continue
			}
			return imp.Name.Name
		}
		return "testing"
	}
	return ""
}

func isRunnableGoTestFunc(fn *ast.FuncDecl, testingAlias string) bool {
	name := fn.Name.Name
	if !strings.HasPrefix(name, "Test") {
		return false
	}
	if len(name) > len("Test") {
		r, _ := utf8.DecodeRuneInString(name[len("Test"):])
		if unicode.IsLower(r) {
			return false
		}
	}
	if fn.Type == nil {
		return false
	}
	if fn.Type.Results != nil && len(fn.Type.Results.List) != 0 {
		return false
	}
	if fn.Type.Params == nil || len(fn.Type.Params.List) != 1 {
		return false
	}
	param := fn.Type.Params.List[0]
	if len(param.Names) > 1 {
		return false
	}
	star, ok := param.Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	if testingAlias == "." {
		ident, ok := star.X.(*ast.Ident)
		return ok && ident.Name == "T"
	}
	sel, ok := star.X.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "T" {
		return false
	}
	pkgIdent, ok := sel.X.(*ast.Ident)
	return ok && pkgIdent.Name == testingAlias
}

var reLeanAxiomLine = regexp.MustCompile(`^'(.+)' (?:depends on axioms: \[[^\]]*\]|does not depend on any axioms)$`)

func elanToolchainDirName(spec string) (string, bool) {
	const asciiSpace = " \t\r\n\v\f"
	trimmed := strings.Trim(spec, asciiSpace)
	if trimmed == "" {
		return "", false
	}
	for i := 0; i < len(trimmed); i++ {
		b := trimmed[i]
		if b <= 0x20 || b >= 0x7f || b == '\\' {
			return "", false
		}
	}
	if strings.Contains(trimmed, "..") {
		return "", false
	}
	encoded := strings.ReplaceAll(trimmed, "/", "--")
	encoded = strings.ReplaceAll(encoded, ":", "---")
	if encoded == "" || encoded == "." || encoded == ".." || filepath.Base(encoded) != encoded {
		return "", false
	}
	return encoded, true
}

func isExecutableFile(path string) bool {
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		return false
	}
	if runtime.GOOS != "windows" && info.Mode()&0o111 == 0 {
		return false
	}
	return true
}

func findLakeBinary(proofsDir string) string {
	if p, err := exec.LookPath("lake"); err == nil {
		return p
	}
	lakeExe, leanExe := "lake", "lean"
	if runtime.GOOS == "windows" {
		lakeExe, leanExe = "lake.exe", "lean.exe"
	}
	home, homeErr := os.UserHomeDir()
	var candidates []string
	if homeErr == nil && home != "" {
		candidates = append(candidates, filepath.Join(home, ".elan", "bin", lakeExe))
	}
	if runtime.GOOS != "windows" {
		candidates = append(candidates, "/opt/homebrew/bin/lake")
	}
	for _, c := range candidates {
		if isExecutableFile(c) {
			return c
		}
	}
	if homeErr == nil && home != "" && proofsDir != "" {
		if rawSpec, err := os.ReadFile(filepath.Join(proofsDir, "lean-toolchain")); err == nil {
			if encoded, ok := elanToolchainDirName(string(rawSpec)); ok {
				binDir := filepath.Join(home, ".elan", "toolchains", encoded, "bin")
				lakeCand := filepath.Join(binDir, lakeExe)
				leanCand := filepath.Join(binDir, leanExe)
				if isExecutableFile(lakeCand) && isExecutableFile(leanCand) {
					return lakeCand
				}
			}
		}
	}
	return ""
}

func envWithPrependedPathDir(baseEnv []string, dir string) []string {
	out := make([]string, 0, len(baseEnv)+1)
	if dir == "" {
		return append(out, baseEnv...)
	}
	cleanDir := filepath.Clean(dir)
	isPathKey := func(k string) bool {
		if runtime.GOOS == "windows" {
			return strings.EqualFold(k, "PATH")
		}
		return k == "PATH"
	}
	sameDir := func(a, b string) bool {
		if runtime.GOOS == "windows" {
			return strings.EqualFold(a, b)
		}
		return a == b
	}

	pathKey := "PATH"
	pathVal := ""
	pathIdx := -1
	for _, kv := range baseEnv {
		k, v, ok := strings.Cut(kv, "=")
		if ok && isPathKey(k) {
			pathKey = k
			pathVal = v
			if pathIdx < 0 {
				pathIdx = len(out)
				out = append(out, "")
			}
			continue
		}
		out = append(out, kv)
	}

	alreadyPresent := false
	for _, entry := range filepath.SplitList(pathVal) {
		if entry != "" && sameDir(filepath.Clean(entry), cleanDir) {
			alreadyPresent = true
			break
		}
	}

	newPath := pathVal
	if !alreadyPresent {
		if pathVal == "" {
			newPath = cleanDir
		} else {
			newPath = cleanDir + string(os.PathListSeparator) + pathVal
		}
	}

	if pathIdx >= 0 {
		out[pathIdx] = pathKey + "=" + newPath
	} else {
		out = append(out, pathKey+"="+newPath)
	}
	return out
}

// collectLeanTheoremsAndAxioms queries Lean's authoritative compiler (`lake build`
// + `lake env lean` + elaborated Environment `findDeclarationRanges?`) whenever
// TREEDB_REQUIRE_LEAN_ORACLE=1 (fail-closed) or a built Lake workspace is present.
// When TREEDB_REQUIRE_LEAN_ORACLE is unset and Lean is not built locally, it
// returns checked=false so Go AST contract checks still run cleanly.
func collectLeanTheoremsAndAxioms(repoRoot, modName, leanPath string) (declared map[string]bool, audited map[string]bool, checked bool, err error) {
	proofsDir := filepath.Join(repoRoot, "internal", "proofs")
	required := envBool(EnvRequireLeanOracle)

	hasLakeWorkspace := false
	if _, statErr := os.Stat(filepath.Join(proofsDir, "lakefile.toml")); statErr == nil {
		hasLakeWorkspace = true
	}
	if !hasLakeWorkspace {
		if required {
			return nil, nil, false, fmt.Errorf("%s=1: missing %s for authoritative Lean contract verification",
				EnvRequireLeanOracle, filepath.Join(proofsDir, "lakefile.toml"))
		}
		return nil, nil, false, nil
	}

	hasPrebuiltOleans := false
	if info, statErr := os.Stat(filepath.Join(proofsDir, ".lake", "build", "lib", "lean")); statErr == nil && info.IsDir() {
		hasPrebuiltOleans = true
	}
	if !required && !hasPrebuiltOleans {
		return nil, nil, false, nil
	}

	lakeBin := findLakeBinary(proofsDir)
	if lakeBin == "" {
		if required {
			return nil, nil, false, fmt.Errorf("%s=1: 'lake' not found on PATH for authoritative Lean contract verification", EnvRequireLeanOracle)
		}
		return nil, nil, false, nil
	}

	declared, audited, err = collectLeanTheoremsAndAxiomsWithLean(lakeBin, proofsDir, modName, leanPath)
	if err != nil {
		return nil, nil, false, err
	}
	return declared, audited, true, nil
}

func collectLeanTheoremsAndAxiomsWithLean(lakeBin, proofsDir, modName, leanPath string) (declared map[string]bool, audited map[string]bool, err error) {
	fullMod := "TreedbProofs." + modName
	cmdEnv := envWithPrependedPathDir(os.Environ(), filepath.Dir(lakeBin))

	// 0. Refresh compiled `.olean` for `fullMod` (incremental no-op when unchanged)
	// so `lake env lean --stdin` importing `fullMod` never reads a stale `.olean`.
	buildCmd := exec.Command(lakeBin, "build", fullMod)
	buildCmd.Dir = proofsDir
	buildCmd.Env = cmdEnv
	if buildOut, err := buildCmd.CombinedOutput(); err != nil {
		return nil, nil, fmt.Errorf("lake build %s failed: %w\n%s", fullMod, err, string(buildOut))
	}

	// 1. Run `lake env lean <leanPath>` to collect authoritative `#print axioms` output.
	axCmd := exec.Command(lakeBin, "env", "lean", leanPath)
	axCmd.Dir = proofsDir
	axCmd.Env = cmdEnv
	axOut, err := axCmd.CombinedOutput()
	if err != nil {
		return nil, nil, fmt.Errorf("lake env lean %s failed: %w\n%s", leanPath, err, string(axOut))
	}
	audited = make(map[string]bool)
	for _, line := range strings.Split(string(axOut), "\n") {
		if m := reLeanAxiomLine.FindStringSubmatch(strings.TrimSpace(line)); m != nil {
			audited[normalizeLeanIdent(m[1])] = true
		}
	}

	// 2. Query Lean's elaborated Environment for exported user-declared theorems in `fullMod`.
	query := fmt.Sprintf(`import Lean
import %s
open Lean

#eval show CoreM Unit from do
  let env ← getEnv
  for idx in [:env.header.moduleNames.size] do
    if env.header.moduleNames[idx]!.toString == %q then
      for cname in env.header.moduleData[idx]!.constNames do
        if let some (.thmInfo _) := env.find? cname then
          if !isPrivateName cname && !cname.hasMacroScopes && (← Lean.findDeclarationRanges? cname).isSome then
            IO.println s!"USER_THM={cname.toString}"
`, fullMod, fullMod)

	envCmd := exec.Command(lakeBin, "env", "lean", "--stdin")
	envCmd.Dir = proofsDir
	envCmd.Env = cmdEnv
	envCmd.Stdin = strings.NewReader(query)
	envOut, err := envCmd.CombinedOutput()
	if err != nil {
		return nil, nil, fmt.Errorf("lake env lean elaborated query for %s failed: %w\n%s", fullMod, err, string(envOut))
	}
	declared = make(map[string]bool)
	for _, line := range strings.Split(string(envOut), "\n") {
		if name, ok := strings.CutPrefix(strings.TrimSpace(line), "USER_THM="); ok && name != "" {
			declared[normalizeLeanIdent(name)] = true
		}
	}
	return declared, audited, nil
}

func normalizeLeanComponent(comp string) string {
	if strings.HasPrefix(comp, "«") && strings.HasSuffix(comp, "»") {
		inner := strings.TrimSuffix(strings.TrimPrefix(comp, "«"), "»")
		// Preserve guillemets when a single component itself contains '.' so
		// `«a.b»` never collides with the two-component hierarchical name `a.b`.
		if !strings.Contains(inner, ".") {
			return inner
		}
	}
	return comp
}

func normalizeLeanIdent(ident string) string {
	var parts []string
	var cur strings.Builder
	inGuillemet := false
	for _, r := range ident {
		switch r {
		case '«':
			inGuillemet = true
			cur.WriteRune(r)
		case '»':
			inGuillemet = false
			cur.WriteRune(r)
		case '.':
			if !inGuillemet {
				if cur.Len() > 0 {
					parts = append(parts, normalizeLeanComponent(cur.String()))
					cur.Reset()
				}
				continue
			}
			cur.WriteRune(r)
		default:
			cur.WriteRune(r)
		}
	}
	if cur.Len() > 0 {
		parts = append(parts, normalizeLeanComponent(cur.String()))
	}
	return strings.Join(parts, ".")
}
