package zipper

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	"treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/adaptive"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
)

func TestCoalesceInternalChildren_PreservesRightParentSeparatorOnMerge(t *testing.T) {
	for _, prefixCompact := range []bool{false, true} {
		name := fmt.Sprintf("prefixCompact=%v", prefixCompact)
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()

			alloc := &MockAllocator{p: p}
			z := New(p, alloc)
			if prefixCompact {
				z.SetIndexInternalPrefixCompression(true, true)
			}

			buildInternal := func(entries []internalEntry) uint64 {
				id, err := alloc.Alloc(0)
				if err != nil {
					t.Fatal(err)
				}
				data, err := p.GetForWrite(id)
				if err != nil {
					t.Fatal(err)
				}
				b := z.newBuilderForType(data, page.PageTypeInternal, nil)
				b.SetPageID(id)
				for _, e := range entries {
					if err := b.AddInternalChildRef(e.key, e.child); err != nil {
						t.Fatalf("AddInternalChildRef(%q): %v", e.key, err)
					}
				}
				b.FinishNoNode()
				return id
			}

			leftID := buildInternal([]internalEntry{
				{key: []byte{}, child: page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 100})},
				{key: []byte("k10"), child: page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 200})},
			})
			// Non-leftmost right sibling legitimately stores an empty key on entry 0,
			// relying on its parent separator ("k20").
			rightID := buildInternal([]internalEntry{
				{key: []byte{}, child: page.LeafLogChildRef(page.LeafLogPtr{FileID: 2, Offset: 300})},
			})

			entries := []internalEntry{
				{key: []byte("k00"), child: page.PageChildRef(leftID)},
				{key: []byte("k20"), child: page.PageChildRef(rightID)},
			}

			got, retired, err := z.coalesceInternalChildren(entries, nil, &adaptive.Metrics{})
			if err != nil {
				t.Fatalf("coalesceInternalChildren: %v", err)
			}
			if len(got) != 1 {
				t.Fatalf("len(got)=%d want 1 (merged)", len(got))
			}
			if len(retired) != 2 {
				t.Fatalf("retired=%v want 2 retired pages", retired)
			}
			mergedData, err := p.Get(got[0].child.Page)
			if err != nil {
				t.Fatal(err)
			}
			merged := node.NewNode(mergedData)
			if merged.Count() != 3 {
				t.Fatalf("merged.Count()=%d want 3", merged.Count())
			}
			wantKeys := [][]byte{{}, []byte("k10"), []byte("k20")}
			for i, want := range wantKeys {
				k, _, err := merged.GetInternalEntryRefView(uint16(i))
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(k, want) {
					t.Fatalf("merged[%d].key=%q want %q", i, k, want)
				}
			}
		})
	}
}

func TestCoalesceInternalChildren_PreservesRightParentSeparatorOnRebalance(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	alloc := &MockAllocator{p: p}
	z := New(p, alloc)

	buildInternal := func(entries []internalEntry) uint64 {
		id, err := alloc.Alloc(0)
		if err != nil {
			t.Fatal(err)
		}
		data, err := p.GetForWrite(id)
		if err != nil {
			t.Fatal(err)
		}
		b := z.newBuilderForType(data, page.PageTypeInternal, nil)
		b.SetPageID(id)
		for _, e := range entries {
			if err := b.AddInternalChildRef(e.key, e.child); err != nil {
				t.Fatalf("AddInternalChildRef(len=%d): %v", len(e.key), err)
			}
		}
		b.FinishNoNode()
		return id
	}

	makeKey := func(prefix string, n int) []byte {
		buf := make([]byte, n)
		copy(buf, prefix)
		return buf
	}

	// Size left and right so each is >50% (actually force left+right > pageCap
	// while right is underfull <35%).
	leftEntries := []internalEntry{
		{key: []byte{}, child: page.PageChildRef(10)},
		{key: makeKey("b", 1200), child: page.PageChildRef(11)},
		{key: makeKey("c", 1200), child: page.PageChildRef(12)},
		{key: makeKey("d", 1200), child: page.PageChildRef(13)},
	}
	rightEntries := []internalEntry{
		{key: []byte{}, child: page.PageChildRef(20)},
		{key: makeKey("z", 600), child: page.PageChildRef(21)},
	}
	leftID := buildInternal(leftEntries)
	rightID := buildInternal(rightEntries)
	rightParent := makeKey("m", 100)

	got, retired, err := z.coalesceInternalChildren([]internalEntry{
		{key: []byte{}, child: page.PageChildRef(leftID)},
		{key: rightParent, child: page.PageChildRef(rightID)},
	}, nil, &adaptive.Metrics{})
	if err != nil {
		t.Fatalf("coalesceInternalChildren: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("len(got)=%d want 2 (rebalanced)", len(got))
	}
	if len(retired) != 2 {
		t.Fatalf("retired=%v want 2", retired)
	}
	if !bytes.Equal(got[1].key, makeKey("d", 1200)) {
		t.Fatalf("got[1].key len=%d prefix=%q want 'd...'", len(got[1].key), got[1].key[:1])
	}

	// Verify both rebalanced nodes have strictly increasing non-empty keys for i > 0
	// and that right's parent separator ("m...") was materialized.
	foundRightParent := false
	for side, e := range got {
		data, err := p.Get(e.child.Page)
		if err != nil {
			t.Fatal(err)
		}
		n := node.NewNode(data)
		var prev []byte
		for i := uint16(0); i < n.Count(); i++ {
			k, _, err := n.GetInternalEntryRefView(i)
			if err != nil {
				t.Fatal(err)
			}
			if i > 0 && (len(k) == 0 || bytes.Compare(k, prev) <= 0) {
				t.Fatalf("rebalanced side=%d[%d/%d] invalid order: prev=%q key=%q", side, i, n.Count(), prev, k)
			}
			if bytes.Equal(k, rightParent) {
				foundRightParent = true
			}
			prev = append([]byte(nil), k...)
		}
	}
	if !foundRightParent {
		t.Fatalf("right parent separator was not materialized in rebalanced nodes")
	}
}

func TestCoalesceInternalChildren_FailsClosedOnMissingRightParentSeparator(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	alloc := &MockAllocator{p: p}
	z := New(p, alloc)

	buildInternal := func(entries []internalEntry) uint64 {
		id, err := alloc.Alloc(0)
		if err != nil {
			t.Fatal(err)
		}
		data, err := p.GetForWrite(id)
		if err != nil {
			t.Fatal(err)
		}
		b := z.newBuilderForType(data, page.PageTypeInternal, nil)
		b.SetPageID(id)
		for _, e := range entries {
			if err := b.AddInternalChildRef(e.key, e.child); err != nil {
				t.Fatal(err)
			}
		}
		b.FinishNoNode()
		return id
	}

	leftID := buildInternal([]internalEntry{
		{key: []byte{}, child: page.PageChildRef(10)},
		{key: []byte("k10"), child: page.PageChildRef(11)},
	})
	rightID := buildInternal([]internalEntry{
		{key: []byte{}, child: page.PageChildRef(20)},
	})

	entries := []internalEntry{
		{key: []byte{}, child: page.PageChildRef(leftID)},
		{key: []byte{}, child: page.PageChildRef(rightID)},
	}
	got, _, err := z.coalesceInternalChildren(entries, nil, &adaptive.Metrics{})
	if err != nil {
		t.Fatalf("coalesceInternalChildren: %v", err)
	}
	if len(got) != 2 || got[0].child.Page != leftID || got[1].child.Page != rightID {
		t.Fatalf("expected fail-closed no-op merge, got %+v", got)
	}
}

func TestPrepareReadOnlyAndApply_RepairsLegacyEmptyNonFirstInternalKey(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	alloc := &MockAllocator{p: p}
	z := New(p, alloc)
	z.SetIndexInternalPrefixCompression(true, true)

	buildLeaf := func(kvs [][2]string) uint64 {
		id, err := alloc.Alloc(0)
		if err != nil {
			t.Fatal(err)
		}
		data, err := p.GetForWrite(id)
		if err != nil {
			t.Fatal(err)
		}
		b := z.newLeafBuilder(data, nil)
		b.SetPageID(id)
		for _, kv := range kvs {
			if err := b.AddLeafEntry([]byte(kv[0]), []byte(kv[1]), node.FlagInline, page.ValuePtr{}); err != nil {
				t.Fatal(err)
			}
		}
		b.FinishNoNode()
		return id
	}

	leaf0 := buildLeaf([][2]string{{"a1", "v1"}, {"a2", "v2"}})
	leaf1 := buildLeaf([][2]string{{"b1", "vb1"}, {"b2", "vb2"}})
	leaf2Empty := buildLeaf(nil)

	// Construct the exact pre-fix p536 corruption: non-first child[2] is an
	// empty leaf with an empty separator key following non-empty child[1].
	rootID, err := alloc.Alloc(0)
	if err != nil {
		t.Fatal(err)
	}
	data, err := p.GetForWrite(rootID)
	if err != nil {
		t.Fatal(err)
	}
	b := z.newBuilderForType(data, page.PageTypeInternal, nil)
	b.SetPageID(rootID)
	if err := b.AddInternalChildRef([]byte{}, page.PageChildRef(leaf0)); err != nil {
		t.Fatal(err)
	}
	if err := b.AddInternalChildRef([]byte("b1"), page.PageChildRef(leaf1)); err != nil {
		t.Fatal(err)
	}
	if err := b.AddInternalChildRef([]byte{}, page.PageChildRef(leaf2Empty)); err != nil {
		t.Fatal(err)
	}
	b.FinishNoNode()

	// Insert keys strictly greater than leaf1 (mirroring lsn=30639) with
	// SpanNativeApply enabled.
	wb := batch.New(nil, 1024)
	defer wb.Close()
	if err := wb.Set([]byte("m1"), []byte("vm1")); err != nil {
		t.Fatal(err)
	}
	if err := wb.Set([]byte("m2"), []byte("vm2")); err != nil {
		t.Fatal(err)
	}

	res, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true})
	if err != nil {
		t.Fatalf("ApplyWithOptions failed on legacy empty non-first key: %v", err)
	}
	if res.SpanNativeUsed {
		t.Fatalf("expected span-native fallback on corrupted non-first empty key")
	}

	// Verify the rewritten internal node is strictly ordered with non-empty child[2].key.
	newRootData, err := p.Get(res.RootID)
	if err != nil {
		t.Fatal(err)
	}
	newRoot := node.NewNode(newRootData)
	if newRoot.Count() != 3 {
		t.Fatalf("newRoot.Count()=%d want 3", newRoot.Count())
	}
	k2, _, err := newRoot.GetInternalEntryRefView(2)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(k2, []byte("m1")) {
		t.Fatalf("repaired newRoot[2].key=%q want %q", k2, "m1")
	}

	// Subsequent span-native apply on the healed root must succeed using span-native.
	wb2 := batch.New(nil, 1024)
	defer wb2.Close()
	if err := wb2.Set([]byte("m3"), []byte("vm3")); err != nil {
		t.Fatal(err)
	}
	res2, err := z.ApplyWithOptions(res.RootID, wb2, ApplyOptions{SpanNativeApply: true})
	if err != nil {
		t.Fatalf("follow-up ApplyWithOptions failed: %v", err)
	}
	if !res2.SpanNativeUsed {
		t.Fatalf("expected follow-up apply on repaired root to use span-native (reason=%q)", res2.SpanNativeFallbackReason)
	}
}
