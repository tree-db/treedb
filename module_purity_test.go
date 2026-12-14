package treedb

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestModulePurity_GoModAndTrackedSize(t *testing.T) {
	data, err := os.ReadFile("go.mod")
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

	banned := []string{
		"github.com/cockroachdb/pebble",
		"github.com/dgraph-io/badger",
		"github.com/glycerine/yogadb",
		"github.com/mattn/go-sqlite3",
		"github.com/unum-cloud/usearch",
		"github.com/bmatsuo/lmdb-go",
		"github.com/nutsdb/nutsdb",
		"github.com/akrylysov/pogreb",
		"github.com/tidwall/buntdb",
		"github.com/syndtr/goleveldb",
		"github.com/edsrzf/mmap-go",
		"github.com/ethereum/go-ethereum",
		"gonum.org/v1/plot",
		"github.com/tidwall/redcon",
		"github.com/ajroetker/go-highway",
	}
	for _, dep := range banned {
		if strings.Contains(modText, dep) {
			t.Fatalf("go.mod must not contain banned comparator/CGO/heavy dependency %q", dep)
		}
	}

	// Guard against bulky files, benchmark/report dumps, and oversized docs in tracked git files.
	if _, err := os.Stat(".git"); err == nil {
		out, err := exec.Command("git", "ls-files").Output()
		if err != nil {
			t.Fatalf("git ls-files: %v", err)
		}
		bannedPrefixes := []string{
			"benchmarks/",
			"docs/benchmarks/",
			"docs/performance/",
			"docs/evidence/",
			"docs/reports/",
			"docs/spec/",
			"artifacts/",
			"experiments/",
			"worklog/",
			"review-prompts/",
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
			lower := strings.ToLower(slash)
			if strings.Contains(slash, "/testdata/benchmarks/") || strings.HasPrefix(slash, "testdata/benchmarks/") {
				t.Fatalf("tracked benchmark artifact banned under testdata/benchmarks/: %s", slash)
			}
			inTestdata := strings.HasPrefix(slash, "testdata/") || strings.Contains(slash, "/testdata/")
			if !inTestdata {
				for _, ext := range bannedExtOutsideTestdata {
					if strings.HasSuffix(lower, ext) {
						t.Fatalf("tracked bulky/report file %q banned outside testdata/", slash)
					}
				}
				if strings.Contains(lower, "bench-results") || strings.Contains(lower, "deep_report") {
					t.Fatalf("tracked benchmark report artifact banned in tree-db/treedb: %s", slash)
				}
			}
			info, err := os.Stat(filepath.Clean(rel))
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

func TestModulePurity_LightweightLayerDeps(t *testing.T) {
	cmd := exec.Command("go", "list", "-deps", ".", "./engine/kv", "./engine/db", "./engine/caching", "./readonly")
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

func TestRootDirectoryLayout_CleanTopLevel(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("readdir .: %v", err)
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
	if len(rootGoFiles) > 4 {
		t.Fatalf("root directory has %d .go files (%v); keep at most 4 facade/purity files at / and place implementation/tests in engine/kv/", len(rootGoFiles), rootGoFiles)
	}
}

func TestRootFacadeExportsMatchEngineKV(t *testing.T) {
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

	rootTypes, rootConsts, rootVars, rootFuncs := collect(".")
	kvTypes, kvConsts, kvVars, kvFuncs := collect(filepath.Join("engine", "kv"))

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
