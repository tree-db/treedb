package proofs

import (
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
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
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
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
		return nil
	}

	var errs []string
	for _, path := range contractFiles {
		raw, err := os.ReadFile(path)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: read error: %v", path, err))
			continue
		}
		var c ProofContract
		if err := json.Unmarshal(raw, &c); err != nil {
			errs = append(errs, fmt.Sprintf("%s: invalid JSON: %v", path, err))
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
		leanPath := filepath.Join(repoRoot, "internal", "proofs", "TreedbProofs", modName+".lean")
		declaredThms, printedAxioms, err := collectLeanTheoremsAndAxioms(leanPath)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s (%s): inspect Lean module %q: %v", filepath.Base(path), c.Domain, leanPath, err))
		} else {
			for _, thm := range c.Theorems {
				if !declaredThms[thm] {
					errs = append(errs, fmt.Sprintf("%s (%s): theorem %q not declared in %s", filepath.Base(path), c.Domain, thm, leanPath))
				}
				if !printedAxioms[thm] {
					errs = append(errs, fmt.Sprintf("%s (%s): theorem %q missing '#print axioms' in %s", filepath.Base(path), c.Domain, thm, leanPath))
				}
			}
		}

		// 3. Verify declared diff_tests exist in *_test.go of each package.
		for _, dt := range c.DiffTests {
			relPkg := strings.TrimPrefix(dt.Package, "treedb.dev/")
			pkgDir := filepath.Join(repoRoot, filepath.FromSlash(relPkg))
			tests, err := collectPackageTestFuncs(pkgDir)
			if err != nil {
				errs = append(errs, fmt.Sprintf("%s (%s): parse test files in package %q: %v", filepath.Base(path), c.Domain, dt.Package, err))
				continue
			}
			if !tests[dt.TestName] {
				errs = append(errs, fmt.Sprintf("%s (%s): diff test %q not found in package %s", filepath.Base(path), c.Domain, dt.TestName, dt.Package))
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
		if e.IsDir() || !strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(pkgDir, e.Name()), nil, 0)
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
		if strings.Trim(imp.Path.Value, `"`) != "testing" {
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
	if !strings.HasPrefix(fn.Name.Name, "Test") || len(fn.Name.Name) <= len("Test") {
		return false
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
	reLeanNamespace   = regexp.MustCompile(`^\s*namespace\s+([A-Za-z_][A-Za-z0-9_.]*)`)
	reLeanEnd         = regexp.MustCompile(`^\s*end\s+([A-Za-z_][A-Za-z0-9_.]*)`)
	reLeanTheorem     = regexp.MustCompile(`^\s*(?:@\[[^\]]*\]\s*)*(?:(private|protected)\s+)?theorem\s+([A-Za-z_][A-Za-z0-9_.']*)`)
	reLeanPrintAxioms = regexp.MustCompile(`^\s*#print\s+axioms\s+([A-Za-z_][A-Za-z0-9_.']*)`)
)

func collectLeanTheoremsAndAxioms(leanPath string) (declared map[string]bool, audited map[string]bool, err error) {
	raw, err := os.ReadFile(leanPath)
	if err != nil {
		return nil, nil, err
	}
	stripped := stripLeanComments(string(raw))
	declared = make(map[string]bool)
	audited = make(map[string]bool)

	var nsStack []string
	for _, line := range strings.Split(stripped, "\n") {
		if m := reLeanNamespace.FindStringSubmatch(line); m != nil {
			nsStack = append(nsStack, m[1])
			continue
		}
		if m := reLeanEnd.FindStringSubmatch(line); m != nil {
			if len(nsStack) > 0 && nsStack[len(nsStack)-1] == m[1] {
				nsStack = nsStack[:len(nsStack)-1]
			}
			continue
		}
		if m := reLeanTheorem.FindStringSubmatch(line); m != nil {
			if m[1] == "private" {
				continue
			}
			name := m[2]
			declared[name] = true
			if len(nsStack) > 0 {
				full := strings.Join(nsStack, ".") + "." + name
				declared[full] = true
			}
			continue
		}
		if m := reLeanPrintAxioms.FindStringSubmatch(line); m != nil {
			name := m[1]
			audited[name] = true
			if len(nsStack) > 0 && !strings.Contains(name, ".") {
				audited[strings.Join(nsStack, ".")+"."+name] = true
			}
		}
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
