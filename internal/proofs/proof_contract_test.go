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
	if err := verifyProofContracts(root, contractsDir); err != nil {
		t.Fatalf("proof contract drift detected:\n%v", err)
	}
}

func verifyProofContracts(repoRoot, contractsDir string) error {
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
		if strings.TrimSpace(c.Domain) == "" {
			errs = append(errs, fmt.Sprintf("%s: missing 'domain'", path))
			continue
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

		// 2. Verify Lean theorems and matching #print axioms in TreedbProofs/<Module>.lean.
		modName := strings.TrimPrefix(c.LeanModule, "TreedbProofs.")
		modName = strings.TrimSuffix(modName, ".lean")
		modParts := strings.Split(modName, ".")
		leanPath := filepath.Join(append([]string{repoRoot, "internal", "proofs", "TreedbProofs"}, modParts...)...) + ".lean"
		declaredThms, printedAxioms, err := collectLeanTheoremsAndAxioms(repoRoot, modName, leanPath)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s (%s): inspect Lean module %q: %v", filepath.Base(path), c.Domain, leanPath, err))
		} else {
			for _, thm := range c.Theorems {
				normThm := normalizeLeanIdent(thm)
				if !declaredThms[normThm] {
					errs = append(errs, fmt.Sprintf("%s (%s): theorem %q not declared in %s", filepath.Base(path), c.Domain, thm, leanPath))
				}
				if !printedAxioms[normThm] {
					errs = append(errs, fmt.Sprintf("%s (%s): theorem %q missing '#print axioms' in %s", filepath.Base(path), c.Domain, thm, leanPath))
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

var (
	reLeanNamespace   = regexp.MustCompile(`^\s*namespace\s+((?:«[^»]+»|[^\s:(){}\[\]⦃⦄,=])+)(?:\s|$)`)
	reLeanSection     = regexp.MustCompile(`^\s*section(?:\s+((?:«[^»]+»|[^\s:(){}\[\]⦃⦄,=])+))?(?:\s|$)`)
	reLeanMutual      = regexp.MustCompile(`^\s*mutual(?:\s|$)`)
	reLeanOpen        = regexp.MustCompile(`^\s*open\s+(.+?)\s*$`)
	reLeanEnd         = regexp.MustCompile(`^\s*end(?:\s+((?:«[^»]+»|[^\s:(){}\[\]⦃⦄,=])+))?(?:\s|$)`)
	reLeanAttrOnly    = regexp.MustCompile(`^\s*(?:@\[[^\]]*\]\s*)+$`)
	reLeanPrivateOnly = regexp.MustCompile(`^\s*(?:@\[[^\]]*\]\s*)*private(?:\s+@\[[^\]]*\])*\s*$`)
	reLeanSingleIdent = regexp.MustCompile(`^\s*((?:«[^»]+»|[^\s:(){}\[\]⦃⦄,=])+)\s*$`)
	reLeanTheorem     = regexp.MustCompile(`^\s*(?:@\[[^\]]*\]\s*)*(?:(private|protected)\s+)?theorem\s+((?:«[^»]+»|[^\s:(){}\[\]⦃⦄,=])+)(?:[\s:({\[⦃,=]|$)`)
	reLeanPrintAxioms = regexp.MustCompile(`^\s*#print\s+axioms\s+((?:«[^»]+»|[^\s:(){}\[\]⦃⦄,=])+)(?:\s|$)`)
	reLeanAxiomLine   = regexp.MustCompile(`^'(.+)' (?:depends on axioms: \[[^\]]*\]|does not depend on any axioms)$`)
)

func findLakeBinary() string {
	if p, err := exec.LookPath("lake"); err == nil {
		return p
	}
	candidates := []string{"/opt/homebrew/bin/lake"}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		candidates = append([]string{filepath.Join(home, ".elan", "bin", "lake")}, candidates...)
	}
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && !info.IsDir() {
			return c
		}
	}
	return ""
}

func collectLeanTheoremsAndAxioms(repoRoot, modName, leanPath string) (declared map[string]bool, audited map[string]bool, err error) {
	proofsDir := filepath.Join(repoRoot, "internal", "proofs")
	hasLakeWorkspace := false
	if _, statErr := os.Stat(filepath.Join(proofsDir, "lakefile.toml")); statErr == nil {
		hasLakeWorkspace = true
	}
	if hasLakeWorkspace {
		required := envBool(EnvRequireLeanOracle)
		hasPrebuiltOleans := false
		if info, statErr := os.Stat(filepath.Join(proofsDir, ".lake", "build", "lib", "lean")); statErr == nil && info.IsDir() {
			hasPrebuiltOleans = true
		}
		if required || hasPrebuiltOleans {
			lakeBin := findLakeBinary()
			if lakeBin != "" {
				return collectLeanTheoremsAndAxiomsWithLean(lakeBin, proofsDir, modName, leanPath)
			}
			if required {
				return nil, nil, fmt.Errorf("%s=1: 'lake' not found on PATH for authoritative Lean contract verification", EnvRequireLeanOracle)
			}
		}
	}
	return collectLeanTheoremsAndAxiomsFallback(leanPath)
}

func collectLeanTheoremsAndAxiomsWithLean(lakeBin, proofsDir, modName, leanPath string) (declared map[string]bool, audited map[string]bool, err error) {
	fullMod := "TreedbProofs." + modName

	// 0. Refresh compiled `.olean` for `fullMod` (incremental no-op when unchanged)
	// so `lake env lean --stdin` importing `fullMod` never reads a stale `.olean`.
	buildCmd := exec.Command(lakeBin, "build", fullMod)
	buildCmd.Dir = proofsDir
	if buildOut, err := buildCmd.CombinedOutput(); err != nil {
		return nil, nil, fmt.Errorf("lake build %s failed: %w\n%s", fullMod, err, string(buildOut))
	}

	// 1. Run `lake env lean <leanPath>` to collect authoritative `#print axioms` output.
	axCmd := exec.Command(lakeBin, "env", "lean", leanPath)
	axCmd.Dir = proofsDir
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

type leanOpenEntry struct {
	ns     []string
	only   map[string]bool
	hidden map[string]bool
}

type leanScopeFrame struct {
	isNamespace bool
	components  []string
	opens       []leanOpenEntry
}

func parseLeanOpenNameList(s string) (names []string, rest string) {
	s = strings.TrimSpace(s)
	if strings.HasPrefix(s, "(") {
		if closeIdx := strings.IndexByte(s, ')'); closeIdx >= 0 {
			inner := s[1:closeIdx]
			for _, tok := range strings.Fields(inner) {
				if n := normalizeLeanIdent(tok); n != "" {
					names = append(names, n)
				}
			}
			return names, strings.TrimSpace(s[closeIdx+1:])
		}
	}
	fields := strings.Fields(s)
	for i, tok := range fields {
		if tok == "in" {
			return names, strings.Join(fields[i:], " ")
		}
		if n := normalizeLeanIdent(tok); n != "" {
			names = append(names, n)
		}
	}
	return names, ""
}

func parseLeanOpenDirective(rest string) (entries []leanOpenEntry, isScoped bool, remainder string) {
	trimmed := strings.TrimSpace(rest)
	if strings.HasPrefix(trimmed, "scoped ") || trimmed == "scoped" {
		// `open scoped Foo` opens scoped notations/attributes/instances only,
		// never theorem namespaces; still preserve any trailing `in <cmd>`.
		fields := strings.Fields(trimmed)
		for j := 1; j < len(fields); j++ {
			if fields[j] == "in" {
				isScoped = true
				if j+1 < len(fields) {
					remainder = strings.Join(fields[j+1:], " ")
				}
				break
			}
		}
		return nil, isScoped, remainder
	}

	cur := trimmed
	for len(cur) > 0 {
		cur = strings.TrimSpace(cur)
		if cur == "" {
			break
		}
		if cur == "in" || strings.HasPrefix(cur, "in ") || strings.HasPrefix(cur, "in\t") {
			isScoped = true
			remainder = strings.TrimSpace(cur[2:])
			break
		}
		if strings.HasPrefix(cur, "hiding ") || strings.HasPrefix(cur, "hiding\t") || strings.HasPrefix(cur, "hiding(") {
			after := strings.TrimSpace(cur[len("hiding"):])
			names, next := parseLeanOpenNameList(after)
			if len(entries) > 0 {
				if entries[len(entries)-1].hidden == nil {
					entries[len(entries)-1].hidden = make(map[string]bool)
				}
				for _, n := range names {
					entries[len(entries)-1].hidden[n] = true
				}
			}
			cur = next
			continue
		}
		if strings.HasPrefix(cur, "renaming ") || strings.HasPrefix(cur, "renaming\t") {
			// Drop the preceding namespace from unqualified opens since renaming aliases it.
			if len(entries) > 0 {
				entries = entries[:len(entries)-1]
			}
			fields := strings.Fields(cur)
			for j := 1; j < len(fields); j++ {
				if fields[j] == "in" {
					isScoped = true
					if j+1 < len(fields) {
						remainder = strings.Join(fields[j+1:], " ")
					}
					break
				}
			}
			break
		}
		if strings.HasPrefix(cur, "(") {
			names, next := parseLeanOpenNameList(cur)
			if len(entries) > 0 {
				if entries[len(entries)-1].only == nil {
					entries[len(entries)-1].only = make(map[string]bool)
				}
				for _, n := range names {
					entries[len(entries)-1].only[n] = true
				}
			}
			cur = next
			continue
		}
		// Read next whitespace/paren-delimited namespace token.
		end := strings.IndexAny(cur, " \t(")
		var tok string
		if end < 0 {
			tok = cur
			cur = ""
		} else {
			tok = cur[:end]
			cur = cur[end:]
		}
		if comps := splitLeanIdent(tok); len(comps) > 0 {
			entries = append(entries, leanOpenEntry{ns: comps})
		}
	}
	return entries, isScoped, remainder
}

func activeLeanOpens(rootOpens []leanOpenEntry, stack []leanScopeFrame, scopedOpens []leanOpenEntry) []leanOpenEntry {
	var out []leanOpenEntry
	// Innermost first: scopedOpens, then stack top-to-bottom, then rootOpens.
	for i := len(scopedOpens) - 1; i >= 0; i-- {
		out = append(out, scopedOpens[i])
	}
	for i := len(stack) - 1; i >= 0; i-- {
		for j := len(stack[i].opens) - 1; j >= 0; j-- {
			out = append(out, stack[i].opens[j])
		}
	}
	for i := len(rootOpens) - 1; i >= 0; i-- {
		out = append(out, rootOpens[i])
	}
	return out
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
	parts := splitLeanIdent(ident)
	return strings.Join(parts, ".")
}

func splitLeanIdent(ident string) []string {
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
	return parts
}

func activeNamespaceComponents(stack []leanScopeFrame) []string {
	var out []string
	for _, f := range stack {
		if f.isNamespace {
			out = append(out, f.components...)
		}
	}
	return out
}

func popLeanScope(stack []leanScopeFrame, endName string) []leanScopeFrame {
	if len(stack) == 0 {
		return stack
	}
	if endName == "" {
		return stack[:len(stack)-1]
	}
	target := splitLeanIdent(endName)
	for t := len(target) - 1; t >= 0 && len(stack) > 0; t-- {
		top := &stack[len(stack)-1]
		if len(top.components) == 0 || top.components[len(top.components)-1] != target[t] {
			break
		}
		top.components = top.components[:len(top.components)-1]
		if len(top.components) == 0 {
			stack = stack[:len(stack)-1]
		}
	}
	return stack
}

func scopeTopMatchesEnd(stack []leanScopeFrame, endName string) bool {
	if len(stack) == 0 || endName == "" {
		return false
	}
	target := splitLeanIdent(endName)
	if len(target) == 0 {
		return false
	}
	// Check that every component of target matches the trailing components on stack.
	si := len(stack) - 1
	ci := len(stack[si].components) - 1
	for t := len(target) - 1; t >= 0; t-- {
		for si >= 0 && ci < 0 {
			si--
			if si >= 0 {
				ci = len(stack[si].components) - 1
			}
		}
		if si < 0 || stack[si].components[ci] != target[t] {
			return false
		}
		ci--
	}
	return true
}

func collectLeanTheoremsAndAxiomsFallback(leanPath string) (declared map[string]bool, audited map[string]bool, err error) {
	raw, err := os.ReadFile(leanPath)
	if err != nil {
		return nil, nil, err
	}
	stripped := stripLeanComments(string(raw))
	declared = make(map[string]bool)
	audited = make(map[string]bool)

	var scopeStack []leanScopeFrame
	var rootOpens []leanOpenEntry
	var scopedOpens []leanOpenEntry
	pendingPrivate := false
	lines := strings.Split(stripped, "\n")
	for idx := 0; idx < len(lines); idx++ {
		line := lines[idx]
		if strings.TrimSpace(line) == "" {
			continue
		}
		if reLeanAttrOnly.MatchString(line) {
			continue
		}
		if reLeanPrivateOnly.MatchString(line) {
			pendingPrivate = true
			continue
		}
		if m := reLeanOpen.FindStringSubmatch(line); m != nil {
			pendingPrivate = false
			opened, isScoped, rem := parseLeanOpenDirective(m[1])
			if isScoped {
				scopedOpens = append(scopedOpens, opened...)
				if rem == "" {
					continue
				}
				line = rem
			} else {
				if len(scopeStack) > 0 {
					scopeStack[len(scopeStack)-1].opens = append(scopeStack[len(scopeStack)-1].opens, opened...)
				} else {
					rootOpens = append(rootOpens, opened...)
				}
				continue
			}
		}
		if m := reLeanNamespace.FindStringSubmatch(line); m != nil {
			pendingPrivate = false
			scopedOpens = nil
			scopeStack = append(scopeStack, leanScopeFrame{
				isNamespace: true,
				components:  splitLeanIdent(m[1]),
			})
			continue
		}
		if m := reLeanSection.FindStringSubmatch(line); m != nil {
			pendingPrivate = false
			scopedOpens = nil
			var comps []string
			if m[1] != "" {
				comps = splitLeanIdent(m[1])
			}
			scopeStack = append(scopeStack, leanScopeFrame{
				isNamespace: false,
				components:  comps,
			})
			continue
		}
		if reLeanMutual.MatchString(line) {
			pendingPrivate = false
			scopedOpens = nil
			scopeStack = append(scopeStack, leanScopeFrame{
				isNamespace: false,
			})
			continue
		}
		if m := reLeanEnd.FindStringSubmatch(line); m != nil {
			pendingPrivate = false
			scopedOpens = nil
			endTarget := m[1]
			if endTarget == "" {
				// Look ahead for multiline `end\n  Name` where the next non-empty
				// line is a single identifier matching the top of the scope stack.
				for nextIdx := idx + 1; nextIdx < len(lines); nextIdx++ {
					if strings.TrimSpace(lines[nextIdx]) == "" {
						continue
					}
					if sm := reLeanSingleIdent.FindStringSubmatch(lines[nextIdx]); sm != nil && scopeTopMatchesEnd(scopeStack, sm[1]) {
						endTarget = sm[1]
						idx = nextIdx
					}
					break
				}
			}
			scopeStack = popLeanScope(scopeStack, endTarget)
			continue
		}
		nsComps := activeNamespaceComponents(scopeStack)
		if m := reLeanTheorem.FindStringSubmatch(line); m != nil {
			isPrivate := m[1] == "private" || pendingPrivate
			pendingPrivate = false
			scopedOpens = nil
			if isPrivate {
				continue
			}
			name := normalizeLeanIdent(m[2])
			if rootName, isRoot := strings.CutPrefix(name, "_root_."); isRoot {
				declared[rootName] = true
			} else if len(nsComps) > 0 {
				declared[strings.Join(nsComps, ".")+"."+name] = true
			} else {
				declared[name] = true
			}
			continue
		}
		pendingPrivate = false
		if m := reLeanPrintAxioms.FindStringSubmatch(line); m != nil {
			name := normalizeLeanIdent(m[1])
			if rootName, isRoot := strings.CutPrefix(name, "_root_."); isRoot {
				audited[rootName] = true
				scopedOpens = nil
				continue
			}
			matched := false
			for k := len(nsComps); k >= 1; k-- {
				cand := strings.Join(nsComps[:k], ".") + "." + name
				if declared[cand] {
					audited[cand] = true
					matched = true
					break
				}
			}
			if !matched {
				for _, op := range activeLeanOpens(rootOpens, scopeStack, scopedOpens) {
					if op.only != nil && !op.only[name] {
						continue
					}
					if op.hidden != nil && op.hidden[name] {
						continue
					}
					cand := strings.Join(op.ns, ".") + "." + name
					if declared[cand] {
						audited[cand] = true
						matched = true
						break
					}
				}
			}
			if !matched {
				if declared[name] || len(nsComps) == 0 {
					audited[name] = true
				} else {
					audited[strings.Join(nsComps, ".")+"."+name] = true
				}
			}
			scopedOpens = nil
			continue
		}
		scopedOpens = nil
	}
	return declared, audited, nil
}

func stripLeanComments(src string) string {
	var out strings.Builder
	out.Grow(len(src))
	blockDepth := 0
	inStr := false
	for i := 0; i < len(src); {
		if inStr {
			if src[i] == '\\' && i+1 < len(src) {
				if src[i+1] == '\n' {
					out.WriteString(" \n")
				} else {
					out.WriteString("  ")
				}
				i += 2
			} else if src[i] == '"' {
				inStr = false
				out.WriteByte(' ')
				i++
			} else if src[i] == '\n' {
				out.WriteByte('\n')
				i++
			} else {
				out.WriteByte(' ')
				i++
			}
		} else if blockDepth > 0 {
			if i+1 < len(src) && src[i] == '/' && src[i+1] == '-' {
				blockDepth++
				out.WriteString("  ")
				i += 2
			} else if i+1 < len(src) && src[i] == '-' && src[i+1] == '/' {
				blockDepth--
				out.WriteString("  ")
				i += 2
			} else if src[i] == '\n' {
				out.WriteByte('\n')
				i++
			} else {
				out.WriteByte(' ')
				i++
			}
		} else {
			if i+1 < len(src) && src[i] == '/' && src[i+1] == '-' {
				blockDepth = 1
				out.WriteString("  ")
				i += 2
			} else if i+1 < len(src) && src[i] == '-' && src[i+1] == '-' {
				for i < len(src) && src[i] != '\n' {
					out.WriteByte(' ')
					i++
				}
			} else if src[i] == '\'' {
				if i+2 < len(src) && src[i+1] == '"' && src[i+2] == '\'' {
					out.WriteString("   ")
					i += 3
					continue
				}
				if !isPrecededByLeanIdentChar(src, i) {
					if n := leanCharLiteralLen(src[i:]); n > 0 {
						for k := 0; k < n; k++ {
							out.WriteByte(' ')
						}
						i += n
						continue
					}
				}
				out.WriteByte(src[i])
				i++
			} else if src[i] == 'r' && !isPrecededByLeanIdentChar(src, i) {
				if hashes, ok := leanRawStringOpen(src[i:]); ok {
					openLen := 1 + hashes + 1 // 'r' + k*'#' + '"'
					for k := 0; k < openLen; k++ {
						out.WriteByte(' ')
					}
					i += openLen
					for i < len(src) {
						if src[i] == '"' && hasExactHashes(src[i+1:], hashes) {
							closeLen := 1 + hashes
							for k := 0; k < closeLen; k++ {
								out.WriteByte(' ')
							}
							i += closeLen
							break
						}
						if src[i] == '\n' {
							out.WriteByte('\n')
						} else {
							out.WriteByte(' ')
						}
						i++
					}
					continue
				}
				out.WriteByte(src[i])
				i++
			} else if src[i] == '"' {
				inStr = true
				out.WriteByte(' ')
				i++
			} else {
				out.WriteByte(src[i])
				i++
			}
		}
	}
	return out.String()
}

// leanRawStringOpen checks whether s starts with a Lean raw string opener
// r#*" (r followed by k >= 0 '#' characters and '"') and returns k.
func leanRawStringOpen(s string) (int, bool) {
	if len(s) < 2 || s[0] != 'r' {
		return 0, false
	}
	j := 1
	for j < len(s) && s[j] == '#' {
		j++
	}
	if j < len(s) && s[j] == '"' {
		return j - 1, true
	}
	return 0, false
}

func hasExactHashes(s string, count int) bool {
	if len(s) < count {
		return false
	}
	for i := 0; i < count; i++ {
		if s[i] != '#' {
			return false
		}
	}
	return true
}

// isPrecededByLeanIdentChar reports whether the byte at index i is immediately
// preceded by a Lean identifier character, in which case '\'' is part of an
// identifier (e.g. sample_thm'a') rather than the start of a character literal.
func isPrecededByLeanIdentChar(src string, i int) bool {
	if i <= 0 {
		return false
	}
	r, _ := utf8.DecodeLastRuneInString(src[:i])
	return unicode.IsLetter(r) || unicode.IsDigit(r) ||
		r == '_' || r == '\'' || r == '!' || r == '?' || r == '»'
}

// leanCharLiteralLen returns the byte length of a Lean character literal
// starting at s[0] == '\'' (e.g. 'x', '\"', '\\', '\n', '\x41', '\u0041'),
// or 0 if s[0] is a prime suffix on an identifier (e.g. foo').
func leanCharLiteralLen(s string) int {
	if len(s) < 3 || s[0] != '\'' {
		return 0
	}
	if s[1] == '\\' {
		// Escaped char literal: '\n', '\"', '\\', '\'', '\xHH', '\uHHHH'
		if len(s) >= 4 && s[3] == '\'' {
			return 4
		}
		if len(s) >= 6 && s[2] == 'x' && s[5] == '\'' {
			return 6
		}
		if len(s) >= 8 && s[2] == 'u' && s[7] == '\'' {
			return 8
		}
		return 0
	}
	if s[1] == '\'' || s[1] == '\n' {
		return 0
	}
	_, size := utf8.DecodeRuneInString(s[1:])
	if size > 0 && 1+size < len(s) && s[1+size] == '\'' {
		return 1 + size + 1
	}
	return 0
}
