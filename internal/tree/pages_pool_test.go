package tree

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
)

func buildWalkTestLeafTree(t *testing.T) (*Tree, uint64) {
	t.Helper()
	p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 65536)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })

	// Reserve page 0 (meta slot) so tree rootPageID is non-zero.
	if _, err := p.Alloc(1); err != nil {
		t.Fatalf("Alloc meta: %v", err)
	}
	rootID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("Alloc root: %v", err)
	}
	data, err := p.GetForWrite(rootID)
	if err != nil {
		t.Fatalf("GetForWrite root: %v", err)
	}
	b := node.NewBuilder(data, page.PageTypeLeaf)
	b.SetPageID(rootID)
	if err := b.AddLeafEntry([]byte("k1"), []byte("v1"), node.FlagInline, page.ValuePtr{}); err != nil {
		t.Fatalf("AddLeafEntry: %v", err)
	}
	b.FinishNoNode()
	b.ReleaseScratch()
	return New(p, nil, rootID), rootID
}

// buildWalkTestMultiLevelTree creates a deterministic 3-level tree:
// root -> internalCount internal nodes -> leavesPerInternal leaf pages each.
// Returns the tree and the exact expected DFS visitation order.
func buildWalkTestMultiLevelTree(t *testing.T, internalCount, leavesPerInternal int) (*Tree, []uint64) {
	t.Helper()
	p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 65536)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })

	// Reserve page 0 (meta slot) so all tree page IDs are non-zero.
	if _, err := p.Alloc(1); err != nil {
		t.Fatalf("Alloc meta: %v", err)
	}

	internalIDs := make([]uint64, internalCount)
	internalMinKeys := make([][]byte, internalCount)
	leafGroups := make([][]uint64, internalCount)

	keySeq := 0
	for i := 0; i < internalCount; i++ {
		leafIDs := make([]uint64, leavesPerInternal)
		leafKeys := make([][]byte, leavesPerInternal)
		for j := 0; j < leavesPerInternal; j++ {
			id, err := p.Alloc(1)
			if err != nil {
				t.Fatalf("Alloc leaf(%d,%d): %v", i, j, err)
			}
			data, err := p.GetForWrite(id)
			if err != nil {
				t.Fatalf("GetForWrite leaf(%d,%d): %v", i, j, err)
			}
			key := []byte(fmt.Sprintf("k-%06d", keySeq))
			keySeq++
			b := node.NewBuilder(data, page.PageTypeLeaf)
			b.SetPageID(id)
			if err := b.AddLeafEntry(key, []byte("val"), node.FlagInline, page.ValuePtr{}); err != nil {
				t.Fatalf("AddLeafEntry: %v", err)
			}
			b.FinishNoNode()
			b.ReleaseScratch()
			leafIDs[j] = id
			leafKeys[j] = key
		}
		leafGroups[i] = leafIDs
		internalMinKeys[i] = leafKeys[0]

		midID, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc internal(%d): %v", i, err)
		}
		midData, err := p.GetForWrite(midID)
		if err != nil {
			t.Fatalf("GetForWrite internal(%d): %v", i, err)
		}
		mb := node.NewBuilder(midData, page.PageTypeInternal)
		mb.SetPageID(midID)
		for j := 0; j < leavesPerInternal; j++ {
			if err := mb.AddInternalChildRef(leafKeys[j], page.PageChildRef(leafIDs[j])); err != nil {
				t.Fatalf("AddInternalChildRef mid(%d,%d): %v", i, j, err)
			}
		}
		mb.FinishNoNode()
		mb.ReleaseScratch()
		internalIDs[i] = midID
	}

	rootID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("Alloc root: %v", err)
	}
	rootData, err := p.GetForWrite(rootID)
	if err != nil {
		t.Fatalf("GetForWrite root: %v", err)
	}
	rb := node.NewBuilder(rootData, page.PageTypeInternal)
	rb.SetPageID(rootID)
	for i := 0; i < internalCount; i++ {
		if err := rb.AddInternalChildRef(internalMinKeys[i], page.PageChildRef(internalIDs[i])); err != nil {
			t.Fatalf("AddInternalChildRef root(%d): %v", i, err)
		}
	}
	rb.FinishNoNode()
	rb.ReleaseScratch()

	// WalkInternalChildren appends children in ascending index order onto LIFO stack,
	// so DFS pops children in reverse order.
	expectedOrder := make([]uint64, 0, 1+internalCount+internalCount*leavesPerInternal)
	expectedOrder = append(expectedOrder, rootID)
	for i := internalCount - 1; i >= 0; i-- {
		expectedOrder = append(expectedOrder, internalIDs[i])
		for j := leavesPerInternal - 1; j >= 0; j-- {
			expectedOrder = append(expectedOrder, leafGroups[i][j])
		}
	}

	return New(p, nil, rootID), expectedOrder
}

func TestWalkPagesPool_SingleLeafZeroAllocAndDoubleGCSurvival(t *testing.T) {
	walkPagesScratchPool.drain()
	defer walkPagesScratchPool.drain()

	// 1. Single-page leaf root: 0 pool touches and 0 allocations.
	leafTree, leafRootID := buildWalkTestLeafTree(t)
	var visitedLeaf uint64
	leafVisits := 0
	if err := leafTree.WalkPages(func(pageID uint64, n node.Node) error {
		visitedLeaf = pageID
		leafVisits++
		if n.Type() != page.PageTypeLeaf {
			return fmt.Errorf("unexpected leaf type %v", n.Type())
		}
		return nil
	}); err != nil {
		t.Fatalf("leaf WalkPages: %v", err)
	}
	if leafVisits != 1 || visitedLeaf != leafRootID {
		t.Fatalf("leaf visits=%d visited=%d want (1, %d)", leafVisits, visitedLeaf, leafRootID)
	}
	if count, total := walkPagesScratchPool.stats(); count != 0 || total != 0 {
		t.Fatalf("leaf root WalkPages must not touch pool: count=%d total=%d", count, total)
	}

	var leafNoopCount int
	leafCB := func(uint64, node.Node) error {
		leafNoopCount++
		return nil
	}
	allocs := testing.AllocsPerRun(100, func() {
		if err := leafTree.WalkPages(leafCB); err != nil {
			t.Fatalf("leaf WalkPages: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("single-leaf WalkPages allocs/run = %.2f, want 0", allocs)
	}
	if count, total := walkPagesScratchPool.stats(); count != 0 || total != 0 {
		t.Fatalf("single-leaf WalkPages left pool non-empty: count=%d total=%d", count, total)
	}

	// 2. Multi-level tree: pool survives double GC and achieves 0 steady-state allocs.
	multiTree, expectedOrder := buildWalkTestMultiLevelTree(t, 4, 8) // 1 + 4 + 32 = 37 pages
	got1 := make([]uint64, 0, len(expectedOrder))
	if err := multiTree.WalkPages(func(pageID uint64, _ node.Node) error {
		got1 = append(got1, pageID)
		return nil
	}); err != nil {
		t.Fatalf("multi WalkPages pass 1: %v", err)
	}
	if !reflect.DeepEqual(got1, expectedOrder) {
		t.Fatalf("pass 1 DFS order mismatch:\ngot:  %v\nwant: %v", got1, expectedOrder)
	}
	count1, total1 := walkPagesScratchPool.stats()
	if count1 != 1 || total1 != walkPagesScratchPoolInitVisitedCap {
		t.Fatalf("after pass 1 pool stats=(%d, %d), want (1, %d)", count1, total1, walkPagesScratchPoolInitVisitedCap)
	}

	// Capture pooled pointer, return it, run double GC, and verify exact survival.
	pooled := walkPagesScratchPool.get()
	walkPagesScratchPool.put(pooled)
	runtime.GC()
	runtime.GC()

	countAfterGC, totalAfterGC := walkPagesScratchPool.stats()
	if countAfterGC != 1 || totalAfterGC != total1 {
		t.Fatalf("pool did not survive double GC: stats=(%d, %d) want (1, %d)", countAfterGC, totalAfterGC, total1)
	}

	got2 := make([]uint64, 0, len(expectedOrder))
	if err := multiTree.WalkPages(func(pageID uint64, _ node.Node) error {
		got2 = append(got2, pageID)
		return nil
	}); err != nil {
		t.Fatalf("multi WalkPages pass 2: %v", err)
	}
	if !reflect.DeepEqual(got2, expectedOrder) {
		t.Fatalf("pass 2 DFS order mismatch after GC:\ngot:  %v\nwant: %v", got2, expectedOrder)
	}
	reused := walkPagesScratchPool.get()
	if reused != pooled {
		t.Fatalf("expected pooled scratch reuse across double GC: got=%p want=%p", reused, pooled)
	}
	walkPagesScratchPool.put(reused)

	var multiNoopCount int
	multiCB := func(uint64, node.Node) error {
		multiNoopCount++
		return nil
	}
	multiAllocs := testing.AllocsPerRun(50, func() {
		if err := multiTree.WalkPages(multiCB); err != nil {
			t.Fatalf("multi WalkPages steady-state: %v", err)
		}
	})
	if multiAllocs != 0 {
		t.Fatalf("steady-state multi-level WalkPages allocs/run = %.2f, want 0", multiAllocs)
	}
}

func TestWalkPagesPool_TraversalOrderAndErrorParity(t *testing.T) {
	walkPagesScratchPool.drain()
	defer walkPagesScratchPool.drain()

	// 1. Empty root (0) and nil pager fast paths.
	if err := New(nil, nil, 0).WalkPages(func(uint64, node.Node) error {
		t.Fatal("callback should not run on rootPageID == 0")
		return nil
	}); err != nil {
		t.Fatalf("rootPageID==0: %v", err)
	}
	if err := New(nil, nil, 1).WalkPages(func(uint64, node.Node) error {
		t.Fatal("callback should not run on nil pager")
		return nil
	}); err == nil || err.Error() != "missing pager" {
		t.Fatalf("nil pager error = %v, want missing pager", err)
	}

	// 2. Root callback error: zero pool touches.
	multiTree, _ := buildWalkTestMultiLevelTree(t, 2, 2)
	sentinel := errors.New("stop at root")
	walkPagesScratchPool.drain()
	if err := multiTree.WalkPages(func(pageID uint64, _ node.Node) error {
		if pageID != multiTree.rootPageID {
			t.Fatalf("expected root callback first, got page %d", pageID)
		}
		return sentinel
	}); !errors.Is(err, sentinel) {
		t.Fatalf("root callback error = %v, want %v", err, sentinel)
	}
	if c, tot := walkPagesScratchPool.stats(); c != 0 || tot != 0 {
		t.Fatalf("root callback error touched pool: stats=(%d, %d)", c, tot)
	}

	// 3. Invalid root page type: invokes fn(root) FIRST, returns "invalid page type", 0 pool touches.
	t.Run("invalid_root_page_type", func(t *testing.T) {
		walkPagesScratchPool.drain()
		p, err := pager.Open(filepath.Join(t.TempDir(), "invalid.db"), 65536)
		if err != nil {
			t.Fatalf("pager.Open: %v", err)
		}
		defer func() { _ = p.Close() }()

		if _, err := p.Alloc(1); err != nil {
			t.Fatalf("Alloc meta: %v", err)
		}
		rootID, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc: %v", err)
		}
		data, err := p.GetForWrite(rootID)
		if err != nil {
			t.Fatalf("GetForWrite: %v", err)
		}
		b := node.NewBuilder(data, page.PageType(99))
		b.SetPageID(rootID)
		b.FinishNoNode()
		b.ReleaseScratch()

		tr := New(p, nil, rootID)
		called := false
		err = tr.WalkPages(func(pageID uint64, _ node.Node) error {
			called = true
			if pageID != rootID {
				t.Fatalf("expected rootID=%d, got %d", rootID, pageID)
			}
			return nil
		})
		if !called {
			t.Fatal("expected fn(root) to be called before invalid page type error")
		}
		if err == nil || err.Error() != "invalid page type" {
			t.Fatalf("invalid root page type err = %v, want invalid page type", err)
		}
		if c, tot := walkPagesScratchPool.stats(); c != 0 || tot != 0 {
			t.Fatalf("invalid root page type touched pool: stats=(%d, %d)", c, tot)
		}
	})

	// 4. Primary directory root (base + component + inline absence) and nested primary directory rejection.
	t.Run("primary_directory", func(t *testing.T) {
		walkPagesScratchPool.drain()
		p, err := pager.Open(filepath.Join(t.TempDir(), "primary.db"), 65536)
		if err != nil {
			t.Fatalf("pager.Open: %v", err)
		}
		defer func() { _ = p.Close() }()

		if _, err := p.Alloc(2); err != nil {
			t.Fatalf("Alloc meta pages: %v", err)
		}
		baseID, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc base: %v", err)
		}
		baseData, err := p.GetForWrite(baseID)
		if err != nil {
			t.Fatalf("GetForWrite base: %v", err)
		}
		bb := node.NewBuilder(baseData, page.PageTypeLeaf)
		bb.SetPageID(baseID)
		if err := bb.AddLeafEntry([]byte("k1"), []byte("v1"), node.FlagInline, page.ValuePtr{}); err != nil {
			t.Fatalf("AddLeafEntry base: %v", err)
		}
		bb.FinishNoNode()
		bb.ReleaseScratch()
		baseOp := node.PrimaryOperand{Ref: page.PageChildRef(baseID), Digest: sha256.Sum256(baseData)}

		compID, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc comp: %v", err)
		}
		compData, err := p.GetForWrite(compID)
		if err != nil {
			t.Fatalf("GetForWrite comp: %v", err)
		}
		cb := node.NewBuilder(compData, page.PageTypeLeaf)
		cb.SetPageID(compID)
		if err := cb.AddLeafEntryWithRevision([]byte("k2"), []byte("v2"), node.FlagInline, page.ValuePtr{}, 2); err != nil {
			t.Fatalf("AddLeafEntryWithRevision: %v", err)
		}
		cb.FinishNoNode()
		cb.ReleaseScratch()
		compEntry := node.PrimaryDirectoryEntry{
			Key:      []byte("k2"),
			Revision: 2,
			Kind:     node.PrimaryPut,
			Operand:  node.PrimaryOperand{Ref: page.PageChildRef(compID), Digest: sha256.Sum256(compData)},
		}
		absEntry := node.PrimaryDirectoryEntry{
			Key:       []byte("k3"),
			Revision:  3,
			Kind:      node.PrimaryAbsence,
			ClassSlot: 1,
		}

		rootID, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc primary root: %v", err)
		}
		rootImg, err := p.GetForWrite(rootID)
		if err != nil {
			t.Fatalf("GetForWrite primary root: %v", err)
		}
		if err := node.EncodePrimaryDirectory(rootImg, rootID, 1, baseOp, []node.PrimaryDirectoryEntry{compEntry, absEntry}); err != nil {
			t.Fatalf("EncodePrimaryDirectory: %v", err)
		}

		tr := New(p, nil, rootID)
		var visited []uint64
		if err := tr.WalkPages(func(pageID uint64, _ node.Node) error {
			visited = append(visited, pageID)
			return nil
		}); err != nil {
			t.Fatalf("primary directory WalkPages: %v", err)
		}
		// Base pushed first, component pushed second -> LIFO pops component then base.
		want := []uint64{rootID, compID, baseID}
		if !reflect.DeepEqual(visited, want) {
			t.Fatalf("primary directory order = %v, want %v", visited, want)
		}

		// Nested PrimaryDirectory referenced as a child of an Internal root must fail with ErrPrimaryDirectory.
		outerID, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc outer: %v", err)
		}
		outerData, err := p.GetForWrite(outerID)
		if err != nil {
			t.Fatalf("GetForWrite outer: %v", err)
		}
		ob := node.NewBuilder(outerData, page.PageTypeInternal)
		ob.SetPageID(outerID)
		if err := ob.AddInternalChildRef([]byte("k1"), page.PageChildRef(rootID)); err != nil {
			t.Fatalf("AddInternalChildRef nested primary: %v", err)
		}
		ob.FinishNoNode()
		ob.ReleaseScratch()
		if err := New(p, nil, outerID).WalkPages(func(uint64, node.Node) error { return nil }); !errors.Is(err, node.ErrPrimaryDirectory) {
			t.Fatalf("nested primary directory err = %v, want %v", err, node.ErrPrimaryDirectory)
		}
	})

	// 5. Cycle / duplicate child pointing back to rootPageID must be visited exactly once.
	t.Run("cycle_back_to_root_visited_once", func(t *testing.T) {
		walkPagesScratchPool.drain()
		p, err := pager.Open(filepath.Join(t.TempDir(), "cycle.db"), 65536)
		if err != nil {
			t.Fatalf("pager.Open: %v", err)
		}
		defer func() { _ = p.Close() }()

		if _, err := p.Alloc(1); err != nil {
			t.Fatalf("Alloc meta: %v", err)
		}
		leafID, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc leaf: %v", err)
		}
		leafData, err := p.GetForWrite(leafID)
		if err != nil {
			t.Fatalf("GetForWrite leaf: %v", err)
		}
		lb := node.NewBuilder(leafData, page.PageTypeLeaf)
		lb.SetPageID(leafID)
		if err := lb.AddLeafEntry([]byte("a"), []byte("1"), node.FlagInline, page.ValuePtr{}); err != nil {
			t.Fatalf("AddLeafEntry: %v", err)
		}
		lb.FinishNoNode()
		lb.ReleaseScratch()

		rootID, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc root: %v", err)
		}
		rootData, err := p.GetForWrite(rootID)
		if err != nil {
			t.Fatalf("GetForWrite root: %v", err)
		}
		rb := node.NewBuilder(rootData, page.PageTypeInternal)
		rb.SetPageID(rootID)
		// Duplicate leafID and self-reference back to rootID.
		if err := rb.AddInternalChildRef([]byte("a"), page.PageChildRef(leafID)); err != nil {
			t.Fatalf("AddInternalChildRef(1): %v", err)
		}
		if err := rb.AddInternalChildRef([]byte("b"), page.PageChildRef(rootID)); err != nil {
			t.Fatalf("AddInternalChildRef(2): %v", err)
		}
		if err := rb.AddInternalChildRef([]byte("c"), page.PageChildRef(leafID)); err != nil {
			t.Fatalf("AddInternalChildRef(3): %v", err)
		}
		rb.FinishNoNode()
		rb.ReleaseScratch()

		var visited []uint64
		if err := New(p, nil, rootID).WalkPages(func(pageID uint64, _ node.Node) error {
			visited = append(visited, pageID)
			return nil
		}); err != nil {
			t.Fatalf("cycle WalkPages: %v", err)
		}
		want := []uint64{rootID, leafID}
		if !reflect.DeepEqual(visited, want) {
			t.Fatalf("cycle/duplicate visited = %v, want %v", visited, want)
		}
	})

	// 6. Root callback calling SetRoot(childID):
	//    - On an internal tree, childID must still be visited and original rootID
	//      must remain marked visited (never revisiting rootID via self-cycle).
	//    - On a primary directory root, changing t.rootPageID in the root callback
	//      must trigger node.ErrPrimaryDirectory (matching original behavior).
	t.Run("root_callback_setroot_mutation", func(t *testing.T) {
		walkPagesScratchPool.drain()
		p, err := pager.Open(filepath.Join(t.TempDir(), "setroot.db"), 65536)
		if err != nil {
			t.Fatalf("pager.Open: %v", err)
		}
		defer func() { _ = p.Close() }()

		if _, err := p.Alloc(2); err != nil {
			t.Fatalf("Alloc meta pages: %v", err)
		}
		childID, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc child: %v", err)
		}
		childData, err := p.GetForWrite(childID)
		if err != nil {
			t.Fatalf("GetForWrite child: %v", err)
		}
		cb := node.NewBuilder(childData, page.PageTypeLeaf)
		cb.SetPageID(childID)
		if err := cb.AddLeafEntry([]byte("a"), []byte("1"), node.FlagInline, page.ValuePtr{}); err != nil {
			t.Fatalf("AddLeafEntry child: %v", err)
		}
		cb.FinishNoNode()
		cb.ReleaseScratch()

		rootID, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc root: %v", err)
		}
		rootData, err := p.GetForWrite(rootID)
		if err != nil {
			t.Fatalf("GetForWrite root: %v", err)
		}
		rb := node.NewBuilder(rootData, page.PageTypeInternal)
		rb.SetPageID(rootID)
		if err := rb.AddInternalChildRef([]byte("a"), page.PageChildRef(childID)); err != nil {
			t.Fatalf("AddInternalChildRef(child): %v", err)
		}
		if err := rb.AddInternalChildRef([]byte("b"), page.PageChildRef(rootID)); err != nil {
			t.Fatalf("AddInternalChildRef(self): %v", err)
		}
		rb.FinishNoNode()
		rb.ReleaseScratch()

		tr := New(p, nil, rootID)
		var visited []uint64
		if err := tr.WalkPages(func(pageID uint64, _ node.Node) error {
			visited = append(visited, pageID)
			if pageID == rootID {
				tr.SetRoot(childID)
			}
			return nil
		}); err != nil {
			t.Fatalf("internal SetRoot WalkPages: %v", err)
		}
		want := []uint64{rootID, childID}
		if !reflect.DeepEqual(visited, want) {
			t.Fatalf("internal SetRoot visited = %v, want %v", visited, want)
		}

		// Primary directory root: SetRoot(childID) in fn(root) must fail with ErrPrimaryDirectory.
		pdRootID, err := p.Alloc(1)
		if err != nil {
			t.Fatalf("Alloc primary root: %v", err)
		}
		pdImg, err := p.GetForWrite(pdRootID)
		if err != nil {
			t.Fatalf("GetForWrite primary root: %v", err)
		}
		baseOp := node.PrimaryOperand{Ref: page.PageChildRef(childID), Digest: sha256.Sum256(childData)}
		if err := node.EncodePrimaryDirectory(pdImg, pdRootID, 1, baseOp, nil); err != nil {
			t.Fatalf("EncodePrimaryDirectory: %v", err)
		}
		pdTree := New(p, nil, pdRootID)
		err = pdTree.WalkPages(func(pageID uint64, _ node.Node) error {
			if pageID == pdRootID {
				pdTree.SetRoot(childID)
			}
			return nil
		})
		if !errors.Is(err, node.ErrPrimaryDirectory) {
			t.Fatalf("primary directory SetRoot err = %v, want %v", err, node.ErrPrimaryDirectory)
		}
	})
}

func TestWalkPagesPool_BoundsHysteresisAndFIFOEviction(t *testing.T) {
	var pool walkPagesScratchFreelist

	// 1. Nil, nil-visited, hw <= 0, and oversized visited (> 65536) whole-item rejection.
	if pool.put(nil) {
		t.Fatal("put(nil) must return false")
	}
	if pool.put(&walkPagesScratch{}) {
		t.Fatal("put(visited==nil) must return false")
	}
	if pool.put(&walkPagesScratch{visited: make(map[uint64]struct{}), visitedHighWater: 0}) {
		t.Fatal("put(hw==0) must return false")
	}
	if pool.put(&walkPagesScratch{visited: make(map[uint64]struct{}), visitedHighWater: -5}) {
		t.Fatal("put(hw<0) must return false")
	}
	oversized := &walkPagesScratch{
		visited:          make(map[uint64]struct{}),
		visitedHighWater: walkPagesScratchPoolMaxVisitedLen + 1,
	}
	if pool.put(oversized) {
		t.Fatal("put(hw > MaxVisitedLen) must reject whole item")
	}
	if c, tot := pool.stats(); c != 0 || tot != 0 {
		t.Fatalf("rejected puts polluted stats: (%d, %d)", c, tot)
	}

	// 2. Oversized stack (> 4096) drops stack to nil with 0 allocs in put(), lazily re-inits in get().
	bigStack := &walkPagesScratch{
		visited:          make(map[uint64]struct{}, 16),
		stack:            make([]uint64, 0, walkPagesScratchPoolMaxStackCap+1),
		visitedHighWater: 16,
	}
	bigStack.visited[1] = struct{}{}
	if !pool.put(bigStack) {
		t.Fatal("expected bigStack to be retained with stack dropped to nil")
	}
	if bigStack.stack != nil {
		t.Fatalf("expected oversized stack to be set to nil, got cap=%d", cap(bigStack.stack))
	}
	popped := pool.get()
	if popped != bigStack {
		t.Fatalf("expected LIFO pop of bigStack, got=%p want=%p", popped, bigStack)
	}
	if popped.stack == nil || cap(popped.stack) != walkPagesScratchPoolInitStackCap {
		t.Fatalf("expected lazy stack re-init cap=%d on get(), got nil=%v cap=%d",
			walkPagesScratchPoolInitStackCap, popped.stack == nil, cap(popped.stack))
	}

	// Verify put() does 0 allocations even when dropping an oversized stack or clearing visited.
	pool.drain()
	sZeroAlloc := &walkPagesScratch{
		visited:          make(map[uint64]struct{}, 128),
		stack:            make([]uint64, 0, 128),
		visitedHighWater: 128,
	}
	putAllocs := testing.AllocsPerRun(50, func() {
		sZeroAlloc.visited[1] = struct{}{}
		sZeroAlloc.stack = append(sZeroAlloc.stack, 1)
		if !pool.put(sZeroAlloc) {
			t.Fatal("put failed")
		}
		sZeroAlloc = pool.get()
	})
	if putAllocs != 0 {
		t.Fatalf("pool put+get allocs/run = %.2f, want 0", putAllocs)
	}

	// 3. 4-run underuse hysteresis (and rejection BEFORE clear(s.visited)).
	pool.drain()
	hyst := &walkPagesScratch{
		visited:          make(map[uint64]struct{}, 2048),
		stack:            make([]uint64, 0, 128),
		visitedHighWater: 2048,
	}
	for pass := 1; pass <= 3; pass++ {
		hyst.visited[1] = struct{}{} // used=1, 1*4 < 2048 -> underused
		if !pool.put(hyst) {
			t.Fatalf("underuse pass %d rejected too early", pass)
		}
		hyst = pool.get()
		if hyst.visitedUnderuseRuns != pass {
			t.Fatalf("underuse pass %d streak=%d, want %d", pass, hyst.visitedUnderuseRuns, pass)
		}
	}
	// Active run (>= hw/4 = 512) resets streak to 0.
	for i := uint64(0); i < 512; i++ {
		hyst.visited[i] = struct{}{}
	}
	if !pool.put(hyst) {
		t.Fatal("active pass unexpectedly rejected")
	}
	hyst = pool.get()
	if hyst.visitedUnderuseRuns != 0 {
		t.Fatalf("active pass did not reset streak, got %d", hyst.visitedUnderuseRuns)
	}
	// 4 consecutive underused passes reject on pass 4 BEFORE clearing visited.
	for pass := 1; pass <= walkPagesScratchPoolUnderuseStreak; pass++ {
		hyst.visited[1] = struct{}{}
		ok := pool.put(hyst)
		if pass < walkPagesScratchPoolUnderuseStreak {
			if !ok {
				t.Fatalf("pass %d rejected early", pass)
			}
			hyst = pool.get()
		} else {
			if ok {
				t.Fatalf("pass %d should have rejected underused scratch", pass)
			}
			if len(hyst.visited) == 0 {
				t.Fatal("expected underuse rejection to return before clear(s.visited)")
			}
		}
	}

	// Small high-water (< 1024) never triggers underuse rejection.
	pool.drain()
	small := &walkPagesScratch{
		visited:          make(map[uint64]struct{}, 512),
		stack:            make([]uint64, 0, 128),
		visitedHighWater: 512,
	}
	for pass := 0; pass < 8; pass++ {
		small.visited[1] = struct{}{}
		if !pool.put(small) {
			t.Fatalf("small hw<1024 unexpectedly rejected on pass %d", pass)
		}
		small = pool.get()
		if small.visitedUnderuseRuns != 0 {
			t.Fatalf("small hw<1024 incremented underuse streak on pass %d", pass)
		}
	}

	// 4. MaxItems (32) FIFO eviction + LIFO get order.
	pool.drain()
	pushed := make([]*walkPagesScratch, 40)
	for i := range pushed {
		pushed[i] = &walkPagesScratch{
			visited:          make(map[uint64]struct{}, 16),
			stack:            make([]uint64, 0, 16),
			visitedHighWater: 16,
		}
		if !pool.put(pushed[i]) {
			t.Fatalf("put(%d) failed", i)
		}
	}
	if c, tot := pool.stats(); c != walkPagesScratchPoolMaxItems || tot != walkPagesScratchPoolMaxItems*16 {
		t.Fatalf("MaxItems stats=(%d, %d), want (%d, %d)", c, tot, walkPagesScratchPoolMaxItems, walkPagesScratchPoolMaxItems*16)
	}
	for i := 39; i >= 8; i-- {
		if got := pool.get(); got != pushed[i] {
			t.Fatalf("LIFO pop expected pushed[%d]=%p, got=%p", i, pushed[i], got)
		}
	}
	if c, tot := pool.stats(); c != 0 || tot != 0 {
		t.Fatalf("pool not empty after popping all: (%d, %d)", c, tot)
	}

	// 5. MaxTotalVisitedEntries (262144) FIFO eviction.
	pool.drain()
	const bigHW = 65536 // 4 items = 262144; 5th & 6th must FIFO-evict oldest 2.
	bigItems := make([]*walkPagesScratch, 6)
	for i := range bigItems {
		m := make(map[uint64]struct{})
		// Populate >= bigHW/4 (16384) entries? Wait: put checks used*4 < hw,
		// so first put with used=0 only sets underuseRuns=1 (< 4) and retains!
		bigItems[i] = &walkPagesScratch{
			visited:          m,
			stack:            make([]uint64, 0, 16),
			visitedHighWater: bigHW,
		}
		if !pool.put(bigItems[i]) {
			t.Fatalf("bigItems put(%d) failed", i)
		}
		c, tot := pool.stats()
		if tot > walkPagesScratchPoolMaxTotalVisitedEntries {
			t.Fatalf("after put(%d): totalVisitedEntries=%d > max=%d (count=%d)",
				i, tot, walkPagesScratchPoolMaxTotalVisitedEntries, c)
		}
	}
	if c, tot := pool.stats(); c != 4 || tot != 4*bigHW {
		t.Fatalf("MaxTotalVisitedEntries stats=(%d, %d), want (4, %d)", c, tot, 4*bigHW)
	}
	for i := 5; i >= 2; i-- {
		if got := pool.get(); got != bigItems[i] {
			t.Fatalf("bigItems LIFO pop expected bigItems[%d]=%p, got=%p", i, bigItems[i], got)
		}
	}
	if c, tot := pool.stats(); c != 0 || tot != 0 {
		t.Fatalf("bigItems pool not empty after pops: (%d, %d)", c, tot)
	}
}

func TestWalkPagesPool_ConcurrentStress(t *testing.T) {
	walkPagesScratchPool.drain()
	defer walkPagesScratchPool.drain()

	multiTree, expectedOrder := buildWalkTestMultiLevelTree(t, 6, 12) // 1 + 6 + 72 = 79 pages

	const (
		goroutines = 8
		iters      = 32
	)
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got := make([]uint64, 0, len(expectedOrder))
			for i := 0; i < iters; i++ {
				got = got[:0]
				if err := multiTree.WalkPages(func(pageID uint64, _ node.Node) error {
					got = append(got, pageID)
					return nil
				}); err != nil {
					errCh <- err
					return
				}
				if !reflect.DeepEqual(got, expectedOrder) {
					errCh <- fmt.Errorf("DFS order mismatch: len(got)=%d len(want)=%d", len(got), len(expectedOrder))
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent WalkPages failed: %v", err)
	}
	c, tot := walkPagesScratchPool.stats()
	if c <= 0 || c > walkPagesScratchPoolMaxItems || tot <= 0 || tot > walkPagesScratchPoolMaxTotalVisitedEntries {
		t.Fatalf("unexpected post-stress pool stats: count=%d totalVisitedEntries=%d", c, tot)
	}
}
