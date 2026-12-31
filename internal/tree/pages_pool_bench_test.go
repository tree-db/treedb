package tree_test

import (
	"fmt"
	"path/filepath"
	"runtime"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/tree"
)

func buildBenchLeafTree(b *testing.B) *tree.Tree {
	b.Helper()
	p, err := pager.Open(filepath.Join(b.TempDir(), "leaf.db"), 65536)
	if err != nil {
		b.Fatalf("pager.Open: %v", err)
	}
	b.Cleanup(func() { _ = p.Close() })

	// Reserve page 0 (meta slot) so rootPageID is non-zero.
	if _, err := p.Alloc(1); err != nil {
		b.Fatalf("Alloc meta: %v", err)
	}
	rootID, err := p.Alloc(1)
	if err != nil {
		b.Fatalf("Alloc: %v", err)
	}
	data, err := p.GetForWrite(rootID)
	if err != nil {
		b.Fatalf("GetForWrite: %v", err)
	}
	nb := node.NewBuilder(data, page.PageTypeLeaf)
	nb.SetPageID(rootID)
	if err := nb.AddLeafEntry([]byte("k0"), []byte("v0"), node.FlagInline, page.ValuePtr{}); err != nil {
		b.Fatalf("AddLeafEntry: %v", err)
	}
	nb.FinishNoNode()
	nb.ReleaseScratch()
	return tree.New(p, nil, rootID)
}

func buildBenchMultiLevelTree(b *testing.B, internalCount, leavesPerInternal int) (*tree.Tree, int) {
	b.Helper()
	p, err := pager.Open(filepath.Join(b.TempDir(), "multi.db"), 65536)
	if err != nil {
		b.Fatalf("pager.Open: %v", err)
	}
	b.Cleanup(func() { _ = p.Close() })

	// Reserve page 0 (meta slot) so all page IDs are non-zero.
	if _, err := p.Alloc(1); err != nil {
		b.Fatalf("Alloc meta: %v", err)
	}

	internalIDs := make([]uint64, internalCount)
	internalMinKeys := make([][]byte, internalCount)
	keySeq := 0
	for i := 0; i < internalCount; i++ {
		leafIDs := make([]uint64, leavesPerInternal)
		leafKeys := make([][]byte, leavesPerInternal)
		for j := 0; j < leavesPerInternal; j++ {
			id, err := p.Alloc(1)
			if err != nil {
				b.Fatalf("Alloc leaf: %v", err)
			}
			data, err := p.GetForWrite(id)
			if err != nil {
				b.Fatalf("GetForWrite leaf: %v", err)
			}
			key := []byte(fmt.Sprintf("k-%06d", keySeq))
			keySeq++
			lb := node.NewBuilder(data, page.PageTypeLeaf)
			lb.SetPageID(id)
			if err := lb.AddLeafEntry(key, []byte("val"), node.FlagInline, page.ValuePtr{}); err != nil {
				b.Fatalf("AddLeafEntry: %v", err)
			}
			lb.FinishNoNode()
			lb.ReleaseScratch()
			leafIDs[j] = id
			leafKeys[j] = key
		}
		internalMinKeys[i] = leafKeys[0]

		midID, err := p.Alloc(1)
		if err != nil {
			b.Fatalf("Alloc mid: %v", err)
		}
		midData, err := p.GetForWrite(midID)
		if err != nil {
			b.Fatalf("GetForWrite mid: %v", err)
		}
		mb := node.NewBuilder(midData, page.PageTypeInternal)
		mb.SetPageID(midID)
		for j := 0; j < leavesPerInternal; j++ {
			if err := mb.AddInternalChildRef(leafKeys[j], page.PageChildRef(leafIDs[j])); err != nil {
				b.Fatalf("AddInternalChildRef mid: %v", err)
			}
		}
		mb.FinishNoNode()
		mb.ReleaseScratch()
		internalIDs[i] = midID
	}

	rootID, err := p.Alloc(1)
	if err != nil {
		b.Fatalf("Alloc root: %v", err)
	}
	rootData, err := p.GetForWrite(rootID)
	if err != nil {
		b.Fatalf("GetForWrite root: %v", err)
	}
	rb := node.NewBuilder(rootData, page.PageTypeInternal)
	rb.SetPageID(rootID)
	for i := 0; i < internalCount; i++ {
		if err := rb.AddInternalChildRef(internalMinKeys[i], page.PageChildRef(internalIDs[i])); err != nil {
			b.Fatalf("AddInternalChildRef root: %v", err)
		}
	}
	rb.FinishNoNode()
	rb.ReleaseScratch()
	totalPages := 1 + internalCount + internalCount*leavesPerInternal
	return tree.New(p, nil, rootID), totalPages
}

func BenchmarkWalkPages_SingleLeaf(b *testing.B) {
	tr := buildBenchLeafTree(b)
	var pages int
	cb := func(uint64, node.Node) error {
		pages++
		return nil
	}
	// Warm once.
	if err := tr.WalkPages(cb); err != nil {
		b.Fatalf("warmup WalkPages: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		pages = 0
		if err := tr.WalkPages(cb); err != nil {
			b.Fatalf("WalkPages: %v", err)
		}
	}
	b.StopTimer()
	if pages != 1 {
		b.Fatalf("visited %d pages, want 1", pages)
	}
}

func BenchmarkWalkPages_MultiLevel(b *testing.B) {
	tr, wantPages := buildBenchMultiLevelTree(b, 16, 16) // 273 pages
	var pages int
	cb := func(uint64, node.Node) error {
		pages++
		return nil
	}
	// Warm steady-state pool once.
	if err := tr.WalkPages(cb); err != nil {
		b.Fatalf("warmup WalkPages: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		pages = 0
		if err := tr.WalkPages(cb); err != nil {
			b.Fatalf("WalkPages: %v", err)
		}
	}
	b.StopTimer()
	if pages != wantPages {
		b.Fatalf("visited %d pages, want %d", pages, wantPages)
	}
}

func BenchmarkWalkPages_MultiLevel_AcrossGC(b *testing.B) {
	tr, wantPages := buildBenchMultiLevelTree(b, 16, 16) // 273 pages
	var pages int
	cb := func(uint64, node.Node) error {
		pages++
		return nil
	}
	// Warm steady-state pool once.
	if err := tr.WalkPages(cb); err != nil {
		b.Fatalf("warmup WalkPages: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		runtime.GC()
		runtime.GC()
		b.StartTimer()
		pages = 0
		if err := tr.WalkPages(cb); err != nil {
			b.Fatalf("WalkPages: %v", err)
		}
	}
	b.StopTimer()
	if pages != wantPages {
		b.Fatalf("visited %d pages, want %d", pages, wantPages)
	}
}
