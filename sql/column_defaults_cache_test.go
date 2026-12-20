package sql

import (
	"context"
	"fmt"
	"testing"

	"treedb.dev/collections"
)

func TestColumnDefaultsASTCacheBoundedAndDDLUncached(t *testing.T) {
	columnDefaultASTCacheMu.Lock()
	clear(columnDefaultASTCache)
	columnDefaultASTCacheMu.Unlock()

	// Rejected and accepted DDL validation must not populate the global cache.
	if err := validateColumnDefaultExpr(context.Background(), nil, collections.RowColumnDef{
		Name:        "bad",
		Type:        collections.RowColInt64,
		DefaultExpr: "(TRUE AND FALSE)",
	}, nil); err == nil {
		t.Fatal("expected incompatible compound default to fail DDL validation")
	}
	if err := validateColumnDefaultExpr(context.Background(), nil, collections.RowColumnDef{
		Name:        "ok",
		Type:        collections.RowColInt64,
		DefaultExpr: "42 + 1",
	}, nil); err != nil {
		t.Fatalf("expected valid default to pass DDL validation: %v", err)
	}
	columnDefaultASTCacheMu.Lock()
	afterDDL := len(columnDefaultASTCache)
	columnDefaultASTCacheMu.Unlock()
	if afterDDL != 0 {
		t.Fatalf("expected DDL validation to leave cache empty, got %d entries", afterDDL)
	}

	// Runtime cache must remain strictly bounded.
	for i := 0; i < maxColumnDefaultASTCacheEntries+250; i++ {
		if _, err := parseColumnDefaultExprCached(fmt.Sprintf("%d + 1", i)); err != nil {
			t.Fatalf("parseColumnDefaultExprCached(%d): %v", i, err)
		}
	}
	columnDefaultASTCacheMu.Lock()
	size := len(columnDefaultASTCache)
	columnDefaultASTCacheMu.Unlock()
	if size > maxColumnDefaultASTCacheEntries {
		t.Fatalf("columnDefaultASTCache exceeded bound: got %d > %d", size, maxColumnDefaultASTCacheEntries)
	}
}
