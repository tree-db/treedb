package repoguards

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	root := filepath.Clean(filepath.Join("..", ".."))
	info, err := os.Stat(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatalf("resolve repo root %q: stat go.mod: %v", root, err)
	}
	if info.IsDir() {
		t.Fatalf("resolve repo root %q: go.mod is a directory", root)
	}
	return root
}

func TestGoModAndArtifactHygiene(t *testing.T) {
	root := repoRoot(t)
	data, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}
	modText := string(data)
	if !strings.HasPrefix(modText, "module treedb.dev\n") {
		t.Fatalf("go.mod must declare module treedb.dev")
	}
	for _, line := range strings.Split(modText, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "replace ") || trimmed == "replace (" {
			t.Fatalf("go.mod must not contain replace directives: %s", trimmed)
		}
	}
	if strings.Contains(modText, "github.com/snissn/") {
		t.Fatalf("go.mod must not depend on github.com/snissn/* modules")
	}

	// Guard against bulky files, benchmark/report dumps, and oversized docs in tracked git files.
	// os.Stat handles both standard clones (.git directory) and git worktrees (.git file).
	if _, err := os.Stat(filepath.Join(root, ".git")); err == nil {
		cmd := exec.Command("git", "ls-files")
		cmd.Dir = root
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("git ls-files: %v", err)
		}
		bannedPrefixes := []string{
			"benchmarks/",
			"docs/benchmarks/",
			"docs/performance/",
			"docs/evidence/",
			"docs/reports/",
			"artifacts/",
		}
		bannedExtOutsideTestdata := []string{
			".pprof", ".prof", ".out", ".parquet", ".csv",
			".tar", ".tar.gz", ".tgz", ".zip", ".gz", ".zst",
			".raw.txt", ".raw.jsonl",
		}
		var totalDocsBytes int64
		for _, rel := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			if rel == "" {
				continue
			}
			slash := filepath.ToSlash(rel)
			for _, bp := range bannedPrefixes {
				if strings.HasPrefix(slash, bp) {
					t.Fatalf("tracked file in banned benchmark/report directory %q: %s", bp, slash)
				}
			}
			if strings.Contains(slash, "/testdata/benchmarks/") || strings.HasPrefix(slash, "testdata/benchmarks/") {
				t.Fatalf("tracked benchmark artifact banned under testdata/benchmarks/: %s", slash)
			}
			inTestdata := strings.HasPrefix(slash, "testdata/") || strings.Contains(slash, "/testdata/")
			if !inTestdata {
				lower := strings.ToLower(slash)
				for _, ext := range bannedExtOutsideTestdata {
					if strings.HasSuffix(lower, ext) {
						t.Fatalf("tracked bulky/report file %q banned outside testdata/", slash)
					}
				}
			}
			info, err := os.Stat(filepath.Join(root, filepath.FromSlash(rel)))
			if err != nil {
				continue
			}
			if strings.HasPrefix(slash, "docs/") {
				totalDocsBytes += info.Size()
			}
			if inTestdata && info.Size() > 128<<10 {
				t.Fatalf("tracked testdata file exceeds 128 KiB: %s (%d bytes)", slash, info.Size())
			}
			if !strings.HasSuffix(slash, ".go") && info.Size() > 512<<10 {
				t.Fatalf("tracked non-.go file exceeds 512 KiB: %s (%d bytes)", slash, info.Size())
			}
		}
		if totalDocsBytes > (384 << 10) {
			t.Fatalf("tracked docs/ total size exceeds 384 KiB budget: %d bytes", totalDocsBytes)
		}
	}
}

func TestLightweightLayerDependencies(t *testing.T) {
	root := repoRoot(t)
	cmd := exec.Command("go", "list", "-deps", ".", "./engine/kv", "./engine/db", "./engine/caching", "./readonly")
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list -deps failed: %v\n%s", err, string(out))
	}
	forbidden := []string{
		"github.com/tree-db/raft",
		"go.etcd.io/bbolt",
		"go.mongodb.org/mongo-driver/v2/mongo",
	}
	for _, line := range strings.Split(string(out), "\n") {
		pkg := strings.TrimSpace(line)
		for _, bad := range forbidden {
			if pkg == bad || strings.HasPrefix(pkg, bad+"/") {
				t.Fatalf("lightweight KV/readonly layer must not transitively import %q (found %q)", bad, pkg)
			}
		}
	}
}

func TestRootDirectoryLayout(t *testing.T) {
	root := repoRoot(t)
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatalf("readdir %s: %v", root, err)
	}
	allowedDirs := map[string]bool{
		".git":        true,
		".github":     true,
		"cmd":         true,
		"collections": true,
		"docs":        true,
		"engine":      true,
		"examples":    true,
		"internal":    true,
		"objstore":    true,
		"protocol":    true,
		"query":       true,
		"readonly":    true,
		"replication": true,
		"sql":         true,
	}
	var rootGoFiles []string
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() {
			if !allowedDirs[name] {
				t.Errorf("unexpected top-level directory %q; keep repo root clean under engine/, internal/, protocol/, collections/, etc.", name)
			}
			continue
		}
		if strings.HasSuffix(name, ".go") {
			rootGoFiles = append(rootGoFiles, name)
		}
	}
	slices.Sort(rootGoFiles)
	wantGoFiles := []string{"doc.go", "example_test.go", "treedb.go"}
	if !slices.Equal(rootGoFiles, wantGoFiles) {
		t.Fatalf("root directory .go files = %v, want %v; place implementation and tests in engine/kv/ or internal/", rootGoFiles, wantGoFiles)
	}
}

func TestRootFacadeExportsMatchEngineKV(t *testing.T) {
	root := repoRoot(t)
	collect := func(dir string) (types, consts, vars, funcs []string) {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("readdir %s: %v", dir, err)
		}
		fset := token.NewFileSet()
		for _, e := range entries {
			name := e.Name()
			if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				continue
			}
			f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
			if err != nil {
				t.Fatalf("parse %s: %v", filepath.Join(dir, name), err)
			}
			for _, decl := range f.Decls {
				switch d := decl.(type) {
				case *ast.GenDecl:
					for _, spec := range d.Specs {
						switch s := spec.(type) {
						case *ast.TypeSpec:
							if ast.IsExported(s.Name.Name) {
								types = append(types, s.Name.Name)
							}
						case *ast.ValueSpec:
							for _, id := range s.Names {
								if !ast.IsExported(id.Name) {
									continue
								}
								if d.Tok == token.CONST {
									consts = append(consts, id.Name)
								} else if d.Tok == token.VAR {
									vars = append(vars, id.Name)
								}
							}
						}
					}
				case *ast.FuncDecl:
					if d.Recv == nil && ast.IsExported(d.Name.Name) {
						funcs = append(funcs, d.Name.Name)
					}
				}
			}
		}
		slices.Sort(types)
		slices.Sort(consts)
		slices.Sort(vars)
		slices.Sort(funcs)
		return types, consts, vars, funcs
	}

	rootTypes, rootConsts, rootVars, rootFuncs := collect(root)
	kvTypes, kvConsts, kvVars, kvFuncs := collect(filepath.Join(root, "engine", "kv"))

	if !slices.Equal(rootTypes, kvTypes) {
		t.Errorf("root exported types mismatch engine/kv\nroot=%v\n  kv=%v", rootTypes, kvTypes)
	}
	if !slices.Equal(rootConsts, kvConsts) {
		t.Errorf("root exported consts mismatch engine/kv\nroot=%v\n  kv=%v", rootConsts, kvConsts)
	}
	if !slices.Equal(rootVars, kvVars) {
		t.Errorf("root exported vars mismatch engine/kv\nroot=%v\n  kv=%v", rootVars, kvVars)
	}
	if !slices.Equal(rootFuncs, kvFuncs) {
		t.Errorf("root exported funcs mismatch engine/kv\nroot=%v\n  kv=%v", rootFuncs, kvFuncs)
	}
	for _, v := range kvVars {
		if !strings.HasPrefix(v, "Err") && !strings.HasPrefix(v, "New") {
			t.Errorf("exported var %q in engine/kv is not an Err* sentinel or New* constructor; review root facade alias safety", v)
		}
	}
}

func TestNoLegacyConsensusOrMPLDependencies(t *testing.T) {
	root := repoRoot(t)
	forbidden := []string{
		"github.com/tree-db/raft",
		"github.com/hashicorp/raft",
		"github.com/tree-db/raft-boltdb",
		"github.com/hashicorp/raft-boltdb",
		"github.com/hashicorp/go-msgpack",
		"github.com/hashicorp/go-hclog",
		"github.com/hashicorp/go-immutable-radix",
		"github.com/hashicorp/go-metrics",
		"github.com/hashicorp/golang-lru",
		"github.com/armon/go-metrics",
		"go.etcd.io/bbolt",
		"github.com/boltdb/bolt",
		"go.etcd.io/raft",
		"github.com/lni/dragonboat",
	}

	modBytes, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}
	for _, line := range strings.Split(string(modBytes), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "//") {
			continue
		}
		fields := strings.Fields(trimmed)
		for _, field := range fields {
			for _, bad := range forbidden {
				if field == bad || strings.HasPrefix(field, bad+"/") {
					t.Errorf("go.mod must not depend on forbidden consensus/MPL/BoltDB module %q (found %q)", bad, trimmed)
				}
			}
		}
	}

	cmd := exec.Command("go", "list", "-deps", "./...")
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list -deps ./... failed: %v\n%s", err, string(out))
	}
	for _, line := range strings.Split(string(out), "\n") {
		pkg := strings.TrimSpace(line)
		if pkg == "" {
			continue
		}
		for _, bad := range forbidden {
			if pkg == bad || strings.HasPrefix(pkg, bad+"/") {
				t.Errorf("repository packages must not import forbidden consensus/MPL/BoltDB package %q (found %q)", bad, pkg)
			}
		}
	}
}

func TestReplicationImportFirewall(t *testing.T) {
	root := repoRoot(t)
	listImports := func(format string) []string {
		t.Helper()
		cmd := exec.Command("go", "list", "-f", format, "./replication")
		cmd.Dir = root
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("go list ./replication failed: %v\n%s", err, string(out))
		}
		var imports []string
		for _, line := range strings.Split(string(out), "\n") {
			if p := strings.TrimSpace(line); p != "" {
				imports = append(imports, p)
			}
		}
		return imports
	}

	allowedNonStd := map[string]bool{
		"treedb.dev":          true,
		"treedb.dev/objstore": true,
	}
	checkImports := func(label string, imports []string, allowSelf bool) {
		t.Helper()
		var stdCandidates []string
		for _, imp := range imports {
			if allowedNonStd[imp] {
				continue
			}
			if allowSelf && imp == "treedb.dev/replication" {
				continue
			}
			if strings.HasPrefix(imp, "treedb.dev/") || strings.Contains(strings.Split(imp, "/")[0], ".") {
				t.Errorf("treedb.dev/replication %s must only import Go stdlib, treedb.dev, and treedb.dev/objstore (forbidden import %q)", label, imp)
				continue
			}
			stdCandidates = append(stdCandidates, imp)
		}
		if len(stdCandidates) == 0 {
			return
		}
		args := append([]string{"list", "-f", "{{.ImportPath}}={{.Standard}}"}, stdCandidates...)
		cmd := exec.Command("go", args...)
		cmd.Dir = root
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("verify stdlib imports for ./replication %s failed: %v\n%s", label, err, string(out))
		}
		for _, line := range strings.Split(string(out), "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			pkg, isStd, ok := strings.Cut(line, "=")
			if !ok || isStd != "true" {
				t.Errorf("treedb.dev/replication %s imported non-stdlib package %q", label, pkg)
			}
		}
	}

	checkImports("production imports", listImports(`{{range .Imports}}{{.}}{{"\n"}}{{end}}`), false)
	checkImports("test imports", listImports(`{{range .TestImports}}{{.}}{{"\n"}}{{end}}{{range .XTestImports}}{{.}}{{"\n"}}{{end}}`), true)
}

func TestNoUnpairedAMD64Assembly(t *testing.T) {
	root := repoRoot(t)

	// Narrow explicit allowlist for *_amd64.s files without a matching *_arm64.s peer.
	// Any entry whose *_arm64.s peer now exists fails this test so stale entries are
	// removed immediately.
	allowlist := map[string]string{
		"internal/vectorops/dot_amd64.s":              "ARM64 uses internal/vectorops/dot_arm64.go via simd-go",
		"internal/tree/internal_route_search_amd64.s": "B-tree point-lookup route helper",
		"internal/typedcolumn/avo_kernels_amd64.s":    "tracked by tree-db/treedb#1882",
	}
	seenAllowlist := make(map[string]bool, len(allowlist))

	isX86ISAExtension := func(name string) bool {
		return strings.Contains(name, "_avx512") || strings.HasSuffix(name, "_vnni.s") || strings.Contains(name, "_vnni_")
	}

	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			if path != root && (name == "vendor" || strings.HasPrefix(name, ".")) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(name, "_amd64.s") || isX86ISAExtension(name) {
			return nil
		}

		relOS, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel := filepath.ToSlash(relOS)
		arm64Rel := strings.TrimSuffix(rel, "_amd64.s") + "_arm64.s"
		_, statErr := os.Stat(filepath.Join(root, filepath.FromSlash(arm64Rel)))
		if statErr != nil && !os.IsNotExist(statErr) {
			return statErr
		}
		hasArm64 := statErr == nil

		if reason, allowed := allowlist[rel]; allowed {
			seenAllowlist[rel] = true
			if hasArm64 {
				t.Errorf("allowlisted %s now has ARM64 peer %s; remove stale entry from allowlist (was: %s)", rel, arm64Rel, reason)
			}
			return nil
		}
		if !hasArm64 {
			t.Errorf("unpaired AMD64 assembly file %s is missing ARM64 peer %s (add %s or justify in allowlist)", rel, arm64Rel, arm64Rel)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk repo root %s: %v", root, err)
	}

	for rel := range allowlist {
		if !seenAllowlist[rel] {
			t.Errorf("stale allowlist entry %s: file does not exist", rel)
		}
	}
}
