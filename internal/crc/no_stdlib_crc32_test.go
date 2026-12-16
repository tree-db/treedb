package crc

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// TestNoStdlibCRC32InProduction enforces that production Go files under treedb.dev
// route all CRC-32/IEEE and CRC-32C (Castagnoli) computations through
// treedb.dev/internal/crc (backed by go-crc32-asm) instead
// of importing stdlib "hash/crc32" directly.
func TestNoStdlibCRC32InProduction(t *testing.T) {
	t.Parallel()

	// Locate treedb.dev module root relative to internal/crc/.
	moduleRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve treedb.dev root: %v", err)
	}

	// Narrowly scoped allowlist for production files that cannot import
	// treedb.dev/internal/crc due to package import boundaries. Every entry must
	// continue importing "hash/crc32" so stale allowlist entries fail closed.
	allowedStdlibCRC32 := map[string]string{
		// treedb.dev/replication is restricted to Go stdlib, treedb.dev, and
		// treedb.dev/objstore by TestReplicationImportFirewall
		// (internal/repoguards/repo_guards_test.go:311).
		"replication/envelope.go": "TestReplicationImportFirewall (internal/repoguards/repo_guards_test.go:311)",
	}
	seenAllowed := make(map[string]bool, len(allowedStdlibCRC32))

	fset := token.NewFileSet()
	var violations []string
	var filesChecked int

	err = filepath.WalkDir(moduleRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == "vendor" || name == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		name := d.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		f, parseErr := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if parseErr != nil {
			t.Errorf("parse %s: %v", path, parseErr)
			return nil
		}
		filesChecked++
		for _, imp := range f.Imports {
			importPath, unquoteErr := strconv.Unquote(imp.Path.Value)
			if unquoteErr != nil {
				continue
			}
			if importPath == "hash/crc32" {
				rel, relErr := filepath.Rel(moduleRoot, path)
				if relErr != nil {
					rel = path
				}
				relSlash := filepath.ToSlash(rel)
				if _, ok := allowedStdlibCRC32[relSlash]; ok {
					seenAllowed[relSlash] = true
				} else {
					violations = append(violations, relSlash)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", moduleRoot, err)
	}
	if filesChecked == 0 {
		t.Fatalf("expected to inspect production Go files under %s, checked 0", moduleRoot)
	}
	if len(violations) > 0 {
		t.Fatalf("stdlib hash/crc32 import forbidden in treedb.dev production code (use treedb.dev/internal/crc instead): %v", violations)
	}
	var stale []string
	for rel := range allowedStdlibCRC32 {
		if !seenAllowed[rel] {
			stale = append(stale, rel)
		}
	}
	if len(stale) > 0 {
		sort.Strings(stale)
		t.Fatalf("stale stdlib hash/crc32 allowlist entries in treedb.dev (no longer import hash/crc32): %v", stale)
	}
}
