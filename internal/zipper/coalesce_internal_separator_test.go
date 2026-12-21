package zipper

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"

	"treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/adaptive"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/primaryarena"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/tree"
)

func collectLeafEntriesForTest(t *testing.T, p *pager.Pager, rootID uint64) [][2]string {
	t.Helper()
	var out [][2]string
	var walk func(uint64)
	walk = func(id uint64) {
		data, err := p.Get(id)
		if err != nil {
			t.Fatalf("pager.Get(%d): %v", id, err)
		}
		n := node.NewNode(data)
		switch n.Type() {
		case page.PageTypeLeaf, 0:
			for i := uint16(0); i < n.Count(); i++ {
				k, v, _, flags, _, err := n.GetLeafEntryViewWithRevision(i)
				if err != nil {
					t.Fatalf("GetLeafEntryViewWithRevision(%d): %v", i, err)
				}
				if flags&node.FlagTombstone != 0 {
					continue
				}
				out = append(out, [2]string{string(k), string(v)})
			}
		case page.PageTypeInternal:
			var prev []byte
			for i := uint16(0); i < n.Count(); i++ {
				k, cr, err := n.GetInternalEntryRefView(i)
				if err != nil {
					t.Fatalf("GetInternalEntryRefView(%d): %v", i, err)
				}
				if i > 0 && (len(k) == 0 || bytes.Compare(k, prev) <= 0) {
					t.Fatalf("internal page=%d[%d/%d] out of order: prev=%q key=%q", id, i, n.Count(), prev, k)
				}
				prev = append([]byte(nil), k...)
				walk(cr.Page)
			}
		default:
			t.Fatalf("unexpected page type %d on page %d", n.Type(), id)
		}
	}
	walk(rootID)
	for i := 1; i < len(out); i++ {
		if out[i][0] <= out[i-1][0] {
			t.Fatalf("scan out of order at %d: %q <= %q", i, out[i][0], out[i-1][0])
		}
	}
	return out
}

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

func TestCoalesceInternalChildren_MixedEncodingPreservesSourcePages(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	alloc := &MockAllocator{p: p}
	plainZ := New(p, alloc)
	prefixZ := New(p, alloc)
	prefixZ.SetIndexInternalPrefixCompression(true, true)

	buildWith := func(zz *Zipper, entries []internalEntry) (uint64, []byte) {
		id, err := alloc.Alloc(0)
		if err != nil {
			t.Fatal(err)
		}
		data, err := p.GetForWrite(id)
		if err != nil {
			t.Fatal(err)
		}
		b := zz.newBuilderForType(data, page.PageTypeInternal, nil)
		b.SetPageID(id)
		for _, e := range entries {
			if err := b.AddInternalChildRef(e.key, e.child); err != nil {
				t.Fatal(err)
			}
		}
		b.FinishNoNode()
		raw, err := p.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		return id, append([]byte(nil), raw...)
	}

	// Left is uncompressed (borrowed mmap slice from GetInternalEntryRefView);
	// right is prefix-compressed/compact (scratch-backed keys) with a longer
	// key than left's final key.
	leftID, leftOrig := buildWith(plainZ, []internalEntry{
		{key: []byte{}, child: page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 100})},
		{key: []byte("k1"), child: page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 200})},
	})
	rightID, rightOrig := buildWith(prefixZ, []internalEntry{
		{key: []byte{}, child: page.LeafLogChildRef(page.LeafLogPtr{FileID: 2, Offset: 300})},
		{key: []byte("k9-very-long-separator-key-to-trigger-overwrite"), child: page.LeafLogChildRef(page.LeafLogPtr{FileID: 2, Offset: 400})},
	})

	got, _, err := prefixZ.coalesceInternalChildren([]internalEntry{
		{key: []byte{}, child: page.PageChildRef(leftID)},
		{key: []byte("k5-right-parent-key"), child: page.PageChildRef(rightID)},
	}, nil, &adaptive.Metrics{})
	if err != nil {
		t.Fatalf("coalesceInternalChildren: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("len(got)=%d want 1", len(got))
	}

	leftAfter, err := p.Get(leftID)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(leftAfter, leftOrig) {
		t.Fatalf("left uncompressed source page was mutated during mixed-encoding merge")
	}
	rightAfter, err := p.Get(rightID)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rightAfter, rightOrig) {
		t.Fatalf("right prefix-compressed source page was mutated during mixed-encoding merge")
	}

	mergedData, err := p.Get(got[0].child.Page)
	if err != nil {
		t.Fatal(err)
	}
	merged := node.NewNode(mergedData)
	wantKeys := [][]byte{{}, []byte("k1"), []byte("k5-right-parent-key"), []byte("k9-very-long-separator-key-to-trigger-overwrite")}
	if int(merged.Count()) != len(wantKeys) {
		t.Fatalf("merged.Count()=%d want %d", merged.Count(), len(wantKeys))
	}
	for i, want := range wantKeys {
		k, _, err := merged.GetInternalEntryRefView(uint16(i))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(k, want) {
			t.Fatalf("merged[%d].key=%q want %q", i, k, want)
		}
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

	buildCorruptRoot := func() uint64 {
		leaf0 := buildLeaf([][2]string{{"a1", "v1"}, {"a2", "v2"}})
		leaf1 := buildLeaf([][2]string{{"b1", "vb1"}, {"b2", "vb2"}})
		leaf2Empty := buildLeaf(nil)
		// Reserve page 0 so rootID != 0 (0 denotes an empty/cold-build tree).
		if _, err := alloc.Alloc(0); err != nil {
			t.Fatal(err)
		}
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
		for _, e := range []internalEntry{
			{key: []byte{}, child: page.PageChildRef(leaf0)},
			{key: []byte("b1"), child: page.PageChildRef(leaf1)},
			{key: []byte{}, child: page.PageChildRef(leaf2Empty)},
		} {
			if err := b.AddInternalChildRef(e.key, e.child); err != nil {
				t.Fatal(err)
			}
		}
		b.FinishNoNode()
		return rootID
	}

	// Case 1: Delete b2 and insert b15 (between b1 and b2) plus m1, m2.
	// Pre-partition normalization must drop leaf2Empty BEFORE routing writes so
	// deleting b2 hits leaf1 and b15 does not create overlapping leaf ranges.
	rootID := buildCorruptRoot()
	wb := batch.New(nil, 1024)
	defer wb.Close()
	if err := wb.Set([]byte("b15"), []byte("vb15")); err != nil {
		t.Fatal(err)
	}
	if err := wb.Delete([]byte("b2")); err != nil {
		t.Fatal(err)
	}
	if err := wb.Set([]byte("m1"), []byte("vm1")); err != nil {
		t.Fatal(err)
	}

	res, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true})
	if err != nil {
		t.Fatalf("ApplyWithOptions failed: %v", err)
	}
	if res.SpanNativeUsed {
		t.Fatalf("expected span-native fallback on corrupted non-first empty key")
	}

	got := collectLeafEntriesForTest(t, p, res.RootID)
	want := [][2]string{{"a1", "v1"}, {"a2", "v2"}, {"b1", "vb1"}, {"b15", "vb15"}, {"m1", "vm1"}}
	if len(got) != len(want) {
		t.Fatalf("scan=%v want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("scan[%d]=%v want %v (full=%v)", i, got[i], want[i], got)
		}
	}

	// Follow-up span-native apply on healed root must succeed using span-native.
	wb2 := batch.New(nil, 1024)
	defer wb2.Close()
	if err := wb2.Set([]byte("m2"), []byte("vm2")); err != nil {
		t.Fatal(err)
	}
	res2, err := z.ApplyWithOptions(res.RootID, wb2, ApplyOptions{SpanNativeApply: true})
	if err != nil {
		t.Fatalf("follow-up ApplyWithOptions failed: %v", err)
	}
	if !res2.SpanNativeUsed {
		t.Fatalf("expected follow-up apply on repaired root to use span-native (reason=%q)", res2.SpanNativeFallbackReason)
	}

	// Case 2: Multi-leaf batch touching BOTH leaf0 ("a1") and leaf1 ("m1") on
	// the corrupt [empty, "b1", empty] fixture must pass ValidateLeafSpans,
	// repair the tree, and let a follow-up apply run span-native.
	rootIDMulti := buildCorruptRoot()
	wbMulti := batch.New(nil, 1024)
	defer wbMulti.Close()
	if err := wbMulti.Set([]byte("a1"), []byte("v1-updated")); err != nil {
		t.Fatal(err)
	}
	if err := wbMulti.Set([]byte("m1"), []byte("vm1")); err != nil {
		t.Fatal(err)
	}
	resMulti, err := z.ApplyWithOptions(rootIDMulti, wbMulti, ApplyOptions{SpanNativeApply: true})
	if err != nil {
		t.Fatalf("multi-leaf ApplyWithOptions failed: %v", err)
	}
	if resMulti.SpanNativeUsed {
		t.Fatalf("expected span-native fallback on corrupted multi-leaf apply")
	}
	gotMulti := collectLeafEntriesForTest(t, p, resMulti.RootID)
	wantMulti := [][2]string{{"a1", "v1-updated"}, {"a2", "v2"}, {"b1", "vb1"}, {"b2", "vb2"}, {"m1", "vm1"}}
	if len(gotMulti) != len(wantMulti) {
		t.Fatalf("multi scan=%v want %v", gotMulti, wantMulti)
	}
	for i := range wantMulti {
		if gotMulti[i] != wantMulti[i] {
			t.Fatalf("multi scan[%d]=%v want %v (full=%v)", i, gotMulti[i], wantMulti[i], gotMulti)
		}
	}
	wbMulti2 := batch.New(nil, 1024)
	defer wbMulti2.Close()
	if err := wbMulti2.Set([]byte("m2"), []byte("vm2")); err != nil {
		t.Fatal(err)
	}
	resMulti2, err := z.ApplyWithOptions(resMulti.RootID, wbMulti2, ApplyOptions{SpanNativeApply: true})
	if err != nil {
		t.Fatalf("multi-leaf follow-up ApplyWithOptions failed: %v", err)
	}
	if !resMulti2.SpanNativeUsed {
		t.Fatalf("expected follow-up apply on multi-leaf repaired root to use span-native (reason=%q)", resMulti2.SpanNativeFallbackReason)
	}
}

func TestPrepareReadOnlyAndApply_RepairsEmptyLeftEdgePair(t *testing.T) {
	for _, populateSecond := range []bool{false, true} {
		name := fmt.Sprintf("populateSecond=%v", populateSecond)
		t.Run(name, func(t *testing.T) {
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
			var leaf1 uint64
			if populateSecond {
				leaf1 = buildLeaf([][2]string{{"m1", "vm1"}})
			} else {
				leaf1 = buildLeaf(nil)
			}

			// Reserve page 0 so rootID != 0 (0 denotes an empty/cold-build tree).
			if _, err := alloc.Alloc(0); err != nil {
				t.Fatal(err)
			}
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
			if err := b.AddInternalChildRef([]byte{}, page.PageChildRef(leaf1)); err != nil {
				t.Fatal(err)
			}
			b.FinishNoNode()

			wb := batch.New(nil, 1024)
			defer wb.Close()
			if err := wb.Set([]byte("z1"), []byte("vz1")); err != nil {
				t.Fatal(err)
			}
			res, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true})
			if err != nil {
				t.Fatalf("ApplyWithOptions failed: %v", err)
			}
			got := collectLeafEntriesForTest(t, p, res.RootID)
			var want [][2]string
			if populateSecond {
				want = [][2]string{{"a1", "v1"}, {"a2", "v2"}, {"m1", "vm1"}, {"z1", "vz1"}}
			} else {
				want = [][2]string{{"a1", "v1"}, {"a2", "v2"}, {"z1", "vz1"}}
			}
			if len(got) != len(want) {
				t.Fatalf("scan=%v want %v", got, want)
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("scan[%d]=%v want %v", i, got[i], want[i])
				}
			}

			wb2 := batch.New(nil, 1024)
			defer wb2.Close()
			if err := wb2.Set([]byte("z2"), []byte("vz2")); err != nil {
				t.Fatal(err)
			}
			res2, err := z.ApplyWithOptions(res.RootID, wb2, ApplyOptions{SpanNativeApply: true})
			if err != nil {
				t.Fatalf("follow-up ApplyWithOptions failed: %v", err)
			}
			if !res2.SpanNativeUsed {
				t.Fatalf("expected follow-up apply on repaired root to use span-native (reason=%q)", res2.SpanNativeFallbackReason)
			}
		})
	}
}

func TestPrepareReadOnlyAndApply_RejectsAmbiguousEmptyNonFirstInternalKey(t *testing.T) {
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
	buildLeaf := func(k, v string) uint64 {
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
		if err := b.AddLeafEntry([]byte(k), []byte(v), node.FlagInline, page.ValuePtr{}); err != nil {
			t.Fatal(err)
		}
		b.FinishNoNode()
		return id
	}

	sub0 := buildInternal([]internalEntry{{key: []byte{}, child: page.PageChildRef(buildLeaf("a", "1"))}})
	sub1 := buildInternal([]internalEntry{{key: []byte{}, child: page.PageChildRef(buildLeaf("z", "2"))}})
	rootID := buildInternal([]internalEntry{
		{key: []byte{}, child: page.PageChildRef(sub0)},
		{key: []byte{}, child: page.PageChildRef(sub1)},
	})

	wb := batch.New(nil, 1024)
	defer wb.Close()
	if err := wb.Set([]byte("m"), []byte("3")); err != nil {
		t.Fatal(err)
	}
	if _, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true}); err == nil {
		t.Fatalf("expected error on ambiguous empty separator on non-leaf child")
	}
}

func TestPrepareReadOnly_CountTouchedOldEntriesRejectsMalformedEmptyNonFirstKey(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	alloc := &MockAllocator{p: p}
	z := New(p, alloc)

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
	leaf1Empty := buildLeaf(nil)
	// Reserve page 0 so rootID != 0 (0 denotes an empty/cold-build tree).
	if _, err := alloc.Alloc(0); err != nil {
		t.Fatal(err)
	}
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
	if err := b.AddInternalChildRef([]byte{}, page.PageChildRef(leaf1Empty)); err != nil {
		t.Fatal(err)
	}
	b.FinishNoNode()

	wb := batch.New(nil, 1024)
	defer wb.Close()
	if err := wb.Set([]byte("z1"), []byte("vz1")); err != nil {
		t.Fatal(err)
	}

	_, err = z.PrepareReadOnly(rootID, wb, ReadOnlyPrepareOptions{CountTouchedOldEntries: true})
	if !errors.Is(err, ErrReadOnlyPrepareProfileLimit) {
		t.Fatalf("PrepareReadOnly(CountTouchedOldEntries) err=%v want ErrReadOnlyPrepareProfileLimit", err)
	}
}

func TestPrepareReadOnlyAndApply_RejectsOverlappingRepairedLeafMaxKey(t *testing.T) {
	for _, tc := range []string{"sibling", "ancestor", "lower-fence"} {
		t.Run(tc, func(t *testing.T) {
			dir := t.TempDir()
			p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()

			alloc := &MockAllocator{p: p}
			z := New(p, alloc)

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

			var rootID uint64
			writeKey := []byte("b")
			switch tc {
			case "sibling":
				// Repaired child[1] has min="m" (< "t") but max="z" (>= "t").
				rootID = buildInternal([]internalEntry{
					{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))},
					{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"m", "2"}, {"z", "3"}}))},
					{key: []byte("t"), child: page.PageChildRef(buildLeaf([][2]string{{"t", "4"}}))},
				})
			case "ancestor":
				// Subtree under root[0] has inherited upper fence "t"; child[1] has min="m", max="z" (>= "t").
				leftSub := buildInternal([]internalEntry{
					{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))},
					{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"m", "2"}, {"z", "3"}}))},
				})
				rightSub := buildInternal([]internalEntry{
					{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"t", "4"}}))},
				})
				rootID = buildInternal([]internalEntry{
					{key: []byte{}, child: page.PageChildRef(leftSub)},
					{key: []byte("t"), child: page.PageChildRef(rightSub)},
				})
			case "lower-fence":
				// Subtree under root[1] has inherited lower fence "m", an empty
				// first leaf, and a malformed second leaf containing "b" (< "m").
				leftSub := buildInternal([]internalEntry{
					{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))},
				})
				rightSub := buildInternal([]internalEntry{
					{key: []byte{}, child: page.PageChildRef(buildLeaf(nil))},
					{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"b", "2"}}))},
				})
				rootID = buildInternal([]internalEntry{
					{key: []byte{}, child: page.PageChildRef(leftSub)},
					{key: []byte("m"), child: page.PageChildRef(rightSub)},
				})
				writeKey = []byte("z")
			}

			wb := batch.New(nil, 1024)
			defer wb.Close()
			if err := wb.Set(writeKey, []byte("new")); err != nil {
				t.Fatal(err)
			}
			if _, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true}); err == nil {
				t.Fatalf("expected error for invalid repaired leaf bounds (%s)", tc)
			}
		})
	}
}

func TestCoalesceInternalChildren_NearCapacityMergeWithExplicitRightKey(t *testing.T) {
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

	// Build left and right so leftBytes + rightBytes fits inside pageCap, while
	// leftBytes + rightBytes + len(rightParentKey) exceeds pageCap. Because
	// right[0] already has an explicit key, buildMergedInternal does not copy
	// rightParentKey and must merge into 1 page without double-counting it.
	leftID := buildInternal([]internalEntry{
		{key: []byte{}, child: page.PageChildRef(10)},
		{key: makeKey("b", 1200), child: page.PageChildRef(11)},
		{key: makeKey("c", 1200), child: page.PageChildRef(12)},
	})
	rightKey := makeKey("m", 1200)
	rightID := buildInternal([]internalEntry{
		{key: rightKey, child: page.PageChildRef(20)},
	})

	got, retired, err := z.coalesceInternalChildren([]internalEntry{
		{key: []byte{}, child: page.PageChildRef(leftID)},
		{key: rightKey, child: page.PageChildRef(rightID)},
	}, nil, &adaptive.Metrics{})
	if err != nil {
		t.Fatalf("coalesceInternalChildren: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("len(got)=%d want 1 (should merge without double-counting explicit right[0].key)", len(got))
	}
	if len(retired) != 2 {
		t.Fatalf("retired=%v want 2", retired)
	}
}

func TestPrepareReadOnlyAndApply_Round5BoundaryGuards(t *testing.T) {
	setup := func(t *testing.T) (*pager.Pager, *MockAllocator, *Zipper, func([][2]string) uint64, func([]internalEntry) uint64) {
		t.Helper()
		dir := t.TempDir()
		p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
		alloc := &MockAllocator{p: p}
		z := New(p, alloc)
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
		return p, alloc, z, buildLeaf, buildInternal
	}

	t.Run("equal-lower-fence-with-delete-range", func(t *testing.T) {
		p, _, z, buildLeaf, buildInternal := setup(t)
		leftSub := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))},
		})
		rightSub := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf(nil))},
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"m", "2"}, {"n", "3"}}))},
		})
		rootID := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(leftSub)},
			{key: []byte("m"), child: page.PageChildRef(rightSub)},
		})

		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.DeleteRange([]byte("a"), []byte("z")); err != nil {
			t.Fatal(err)
		}
		res, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true})
		if err != nil {
			t.Fatalf("ApplyWithOptions with DeleteRange failed: %v", err)
		}
		got := collectLeafEntriesForTest(t, p, res.RootID)
		if len(got) != 0 {
			t.Fatalf("expected all entries deleted, got %v", got)
		}
	})

	t.Run("explicit-equal-lower-fence-after-dropped-empty-with-delete-range", func(t *testing.T) {
		p, _, z, buildLeaf, buildInternal := setup(t)
		leftSub := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))},
		})
		emptyFirst := buildLeaf(nil)
		emptySecond := buildLeaf(nil)
		rightSub := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(emptyFirst)},
			{key: []byte{}, child: page.PageChildRef(emptySecond)},
			{key: []byte("m"), child: page.PageChildRef(buildLeaf([][2]string{{"m", "2"}, {"n", "3"}}))},
		})
		rootID := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(leftSub)},
			{key: []byte("m"), child: page.PageChildRef(rightSub)},
		})

		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.DeleteRange([]byte("a"), []byte("z")); err != nil {
			t.Fatal(err)
		}
		res, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true})
		if err != nil {
			t.Fatalf("ApplyWithOptions with DeleteRange failed: %v", err)
		}
		retired := make(map[uint64]int)
		for _, id := range res.PendingRetiredPages {
			retired[id]++
		}
		if retired[emptyFirst] != 1 || retired[emptySecond] != 1 {
			t.Fatalf("expected both empty leaves retired once, got emptyFirst=%d emptySecond=%d (all=%v)", retired[emptyFirst], retired[emptySecond], res.PendingRetiredPages)
		}
		got := collectLeafEntriesForTest(t, p, res.RootID)
		if len(got) != 0 {
			t.Fatalf("expected all entries deleted, got %v", got)
		}
	})

	t.Run("explicit-equal-lower-fence-with-populated-predecessor", func(t *testing.T) {
		_, _, z, buildLeaf, buildInternal := setup(t)
		leftSub := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))},
		})
		rightSub := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"m", "1"}}))},
			{key: []byte{}, child: page.PageChildRef(buildLeaf(nil))},
			{key: []byte("m"), child: page.PageChildRef(buildLeaf([][2]string{{"m", "2"}, {"n", "3"}}))},
		})
		rootID := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(leftSub)},
			{key: []byte("m"), child: page.PageChildRef(rightSub)},
		})

		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.DeleteRange([]byte("a"), []byte("z")); err != nil {
			t.Fatal(err)
		}
		if _, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected ErrSpanNativeReducerValidation for explicit equal lower fence with populated predecessor, got %v", err)
		}
	})

	t.Run("repaired-boundary-with-explicit-successor-min-below-separator", func(t *testing.T) {
		_, _, z, buildLeaf, buildInternal := setup(t)
		rootID := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))},
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"m", "2"}}))},
			{key: []byte("t"), child: page.PageChildRef(buildLeaf([][2]string{{"s", "old"}, {"u", "3"}}))},
		})
		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.Set([]byte("s"), []byte("new")); err != nil {
			t.Fatal(err)
		}
		if _, err := z.PrepareReadOnly(rootID, wb, ReadOnlyPrepareOptions{}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected PrepareReadOnly ErrSpanNativeReducerValidation for successor min below separator, got %v", err)
		}
		if _, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected ApplyWithOptions ErrSpanNativeReducerValidation for successor min below separator, got %v", err)
		}
	})

	t.Run("equal-lower-fence-promotion-before-malformed-separator", func(t *testing.T) {
		_, _, z, buildLeaf, buildInternal := setup(t)
		leftSub := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))},
		})
		// Under lower bound "m", explicit child "m" holds {"m","z"} which
		// exceeds next separator "t", followed by a trailing empty malformed child.
		rightSub := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf(nil))},
			{key: []byte("m"), child: page.PageChildRef(buildLeaf([][2]string{{"m", "2"}, {"z", "old"}}))},
			{key: []byte("t"), child: page.PageChildRef(buildLeaf([][2]string{{"t", "3"}}))},
			{key: []byte{}, child: page.PageChildRef(buildLeaf(nil))},
		})
		rootID := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(leftSub)},
			{key: []byte("m"), child: page.PageChildRef(rightSub)},
		})
		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.Set([]byte("z"), []byte("new")); err != nil {
			t.Fatal(err)
		}
		if _, err := z.PrepareReadOnly(rootID, wb, ReadOnlyPrepareOptions{}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected PrepareReadOnly ErrSpanNativeReducerValidation for unchecked promoted child, got %v", err)
		}
		if _, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected ApplyWithOptions ErrSpanNativeReducerValidation for unchecked promoted child, got %v", err)
		}
	})

	for _, tc := range []struct {
		name        string
		explicitSep bool
		populate    bool
	}{
		{name: "explicit-low-empty-predecessor-repaired-successor", explicitSep: false, populate: false},
		{name: "explicit-low-empty-predecessor-explicit-successor", explicitSep: true, populate: false},
		{name: "explicit-low-populated-predecessor-repaired-successor", explicitSep: false, populate: true},
		{name: "explicit-low-populated-predecessor-explicit-successor", explicitSep: true, populate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _, z, buildLeaf, buildInternal := setup(t)
			leftSub := buildInternal([]internalEntry{
				{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))},
			})
			var firstLeaf uint64
			if tc.populate {
				firstLeaf = buildLeaf([][2]string{{"m", "old"}})
			} else {
				firstLeaf = buildLeaf(nil)
			}
			var secondSep []byte
			if tc.explicitSep {
				secondSep = []byte("m")
			} else {
				secondSep = []byte{}
			}
			rightEntries := []internalEntry{
				{key: []byte("m"), child: page.PageChildRef(firstLeaf)},
				{key: secondSep, child: page.PageChildRef(buildLeaf([][2]string{{"m", "2"}, {"n", "3"}}))},
			}
			if tc.explicitSep {
				rightEntries = append(rightEntries, internalEntry{key: []byte{}, child: page.PageChildRef(buildLeaf(nil))})
			}
			rightSub := buildInternal(rightEntries)
			rootID := buildInternal([]internalEntry{
				{key: []byte{}, child: page.PageChildRef(leftSub)},
				{key: []byte("m"), child: page.PageChildRef(rightSub)},
			})
			wb := batch.New(nil, 1024)
			defer wb.Close()
			if err := wb.DeleteRange([]byte("a"), []byte("z")); err != nil {
				t.Fatal(err)
			}
			if tc.populate {
				if _, err := z.PrepareReadOnly(rootID, wb, ReadOnlyPrepareOptions{}); !errors.Is(err, ErrSpanNativeReducerValidation) {
					t.Fatalf("expected PrepareReadOnly ErrSpanNativeReducerValidation, got %v", err)
				}
				if _, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true}); !errors.Is(err, ErrSpanNativeReducerValidation) {
					t.Fatalf("expected ApplyWithOptions ErrSpanNativeReducerValidation, got %v", err)
				}
				return
			}
			res, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true})
			if err != nil {
				t.Fatalf("ApplyWithOptions failed: %v", err)
			}
			if got := collectLeafEntriesForTest(t, p, res.RootID); len(got) != 0 {
				t.Fatalf("expected all entries deleted, got %v", got)
			}
			retired := false
			for _, id := range res.PendingRetiredPages {
				if id == firstLeaf {
					retired = true
					break
				}
			}
			if !retired {
				t.Fatalf("expected empty firstLeaf %d to be retired, got %v", firstLeaf, res.PendingRetiredPages)
			}
		})
	}

	t.Run("ancestor-upper-fence-tighter-than-explicit-sibling", func(t *testing.T) {
		_, _, z, buildLeaf, buildInternal := setup(t)
		leftSub := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))},
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"m", "2"}, {"z", "3"}}))},
			{key: []byte("zz"), child: page.PageChildRef(buildLeaf([][2]string{{"zz", "4"}}))},
		})
		rightSub := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"t", "5"}}))},
		})
		rootID := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(leftSub)},
			{key: []byte("t"), child: page.PageChildRef(rightSub)},
		})

		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.Set([]byte("b"), []byte("new")); err != nil {
			t.Fatal(err)
		}
		if _, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true}); err == nil {
			t.Fatalf("expected error when repaired child exceeds ancestor upper fence despite later explicit separator")
		}
	})

	t.Run("cyclic-mixed-depth-predecessor-rejected", func(t *testing.T) {
		for _, emptySecond := range []bool{false, true} {
			name := fmt.Sprintf("emptySecond=%v", emptySecond)
			t.Run(name, func(t *testing.T) {
				_, _, z, buildLeaf, buildInternal := setup(t)
				// Self-referencing internal page at child[0], leaf at child[1] with empty key.
				cycID := buildInternal([]internalEntry{{key: []byte{}, child: page.PageChildRef(0)}})
				pData, err := z.pager.GetForWrite(cycID)
				if err != nil {
					t.Fatal(err)
				}
				cb := z.newBuilderForType(pData, page.PageTypeInternal, nil)
				cb.SetPageID(cycID)
				if err := cb.AddInternalChildRef([]byte{}, page.PageChildRef(cycID)); err != nil {
					t.Fatal(err)
				}
				cb.FinishNoNode()

				var secondLeaf uint64
				if emptySecond {
					secondLeaf = buildLeaf(nil)
				} else {
					secondLeaf = buildLeaf([][2]string{{"m", "1"}})
				}
				rootID := buildInternal([]internalEntry{
					{key: []byte{}, child: page.PageChildRef(cycID)},
					{key: []byte{}, child: page.PageChildRef(secondLeaf)},
				})
				wb := batch.New(nil, 1024)
				defer wb.Close()
				if err := wb.Set([]byte("z"), []byte("2")); err != nil {
					t.Fatal(err)
				}
				if _, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true}); !errors.Is(err, ErrSpanNativeReducerValidation) {
					t.Fatalf("expected ErrSpanNativeReducerValidation for mixed-depth cyclic predecessor (%s), got %v", name, err)
				}
			})
		}
		t.Run("intervening-separator-before-empty", func(t *testing.T) {
			p, alloc, z, buildLeaf, buildInternal := setup(t)
			cycID, err := alloc.Alloc(0)
			if err != nil {
				t.Fatal(err)
			}
			cycData, err := p.GetForWrite(cycID)
			if err != nil {
				t.Fatal(err)
			}
			cb := z.newBuilderForType(cycData, page.PageTypeInternal, nil)
			cb.SetPageID(cycID)
			if err := cb.AddInternalChildRef([]byte{}, page.PageChildRef(cycID)); err != nil {
				t.Fatal(err)
			}
			cb.FinishNoNode()
			rootID := buildInternal([]internalEntry{
				{key: []byte{}, child: page.PageChildRef(cycID)},
				{key: []byte("g"), child: page.PageChildRef(buildLeaf([][2]string{{"g", "1"}}))},
				{key: []byte{}, child: page.PageChildRef(buildLeaf(nil))},
			})
			wb := batch.New(nil, 1024)
			defer wb.Close()
			if err := wb.Set([]byte("a"), []byte("2")); err != nil {
				t.Fatal(err)
			}
			if _, err := z.PrepareReadOnly(rootID, wb, ReadOnlyPrepareOptions{}); !errors.Is(err, ErrSpanNativeReducerValidation) {
				t.Fatalf("expected PrepareReadOnly ErrSpanNativeReducerValidation for cyclic predecessor before intervening separator, got %v", err)
			}
			if _, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true}); !errors.Is(err, ErrSpanNativeReducerValidation) {
				t.Fatalf("expected ApplyWithOptions ErrSpanNativeReducerValidation for cyclic predecessor before intervening separator, got %v", err)
			}
		})
	})

	t.Run("duplicate-empty-child-ref-rejected", func(t *testing.T) {
		_, _, z, buildLeaf, buildInternal := setup(t)
		dupEmpty := buildLeaf(nil)
		otherLeaf := buildLeaf([][2]string{{"t", "1"}})
		rootID := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(dupEmpty)},
			{key: []byte{}, child: page.PageChildRef(dupEmpty)},
			{key: []byte("t"), child: page.PageChildRef(otherLeaf)},
		})
		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.Set([]byte("u"), []byte("2")); err != nil {
			t.Fatal(err)
		}
		if _, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected ErrSpanNativeReducerValidation for duplicate child ref, got %v", err)
		}
	})

	t.Run("overlapping-predecessor-max-on-empty-drop", func(t *testing.T) {
		_, _, z, buildLeaf, buildInternal := setup(t)
		rootID := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}, {"z", "2"}}))},
			{key: []byte{}, child: page.PageChildRef(buildLeaf(nil))},
			{key: []byte("t"), child: page.PageChildRef(buildLeaf([][2]string{{"t", "3"}}))},
		})
		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.Set([]byte("z"), []byte("4")); err != nil {
			t.Fatal(err)
		}
		if _, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected ErrSpanNativeReducerValidation for overlapping predecessor max on empty drop, got %v", err)
		}
	})

	t.Run("multi-level-tighter-ancestor-upper-bound", func(t *testing.T) {
		_, _, z, buildLeaf, buildInternal := setup(t)
		// Grandchild under root[0] (upper bound "t") via intermediate separator "zz" (> "t").
		malformedLeaf := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))},
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"m", "2"}, {"z", "3"}}))},
		})
		midLeft := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(malformedLeaf)},
			{key: []byte("zz"), child: page.PageChildRef(buildLeaf([][2]string{{"zz", "4"}}))},
		})
		rightLeaf := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"t", "5"}}))},
		})
		rightMid := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(rightLeaf)},
		})
		rootID := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(midLeft)},
			{key: []byte("t"), child: page.PageChildRef(rightMid)},
		})
		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.Set([]byte("b"), []byte("new")); err != nil {
			t.Fatal(err)
		}
		if _, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected ErrSpanNativeReducerValidation for multi-level ancestor upper bound violation, got %v", err)
		}
	})

	t.Run("predecessor-min-below-lower-bound-on-empty-drop", func(t *testing.T) {
		_, _, z, buildLeaf, buildInternal := setup(t)
		leftSub := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))},
		})
		// Right subtree has inherited lower bound "m", but its retained first
		// leaf contains "b" (< "m") followed by a malformed empty child.
		rightSub := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"b", "old"}}))},
			{key: []byte{}, child: page.PageChildRef(buildLeaf(nil))},
		})
		rootID := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(leftSub)},
			{key: []byte("m"), child: page.PageChildRef(rightSub)},
		})
		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.Set([]byte("b"), []byte("new")); err != nil {
			t.Fatal(err)
		}
		if err := wb.Set([]byte("z"), []byte("2")); err != nil {
			t.Fatal(err)
		}
		if _, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected ErrSpanNativeReducerValidation for predecessor min below lower bound, got %v", err)
		}
	})

	t.Run("explicit-first-separator-below-inherited-lower-bound", func(t *testing.T) {
		_, _, z, buildLeaf, buildInternal := setup(t)
		leftSub := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))},
		})
		// Right subtree has inherited lower bound "m", an explicit first
		// separator "b" (< "m") holding "b", and a malformed empty second child.
		rightSub := buildInternal([]internalEntry{
			{key: []byte("b"), child: page.PageChildRef(buildLeaf([][2]string{{"b", "old"}}))},
			{key: []byte{}, child: page.PageChildRef(buildLeaf(nil))},
		})
		rootID := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(leftSub)},
			{key: []byte("m"), child: page.PageChildRef(rightSub)},
		})
		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.Set([]byte("z"), []byte("2")); err != nil {
			t.Fatal(err)
		}
		if _, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected ErrSpanNativeReducerValidation for explicit first separator below inherited lower bound, got %v", err)
		}
	})

	t.Run("explicit-intermediate-separator-below-ancestor-lower-bound", func(t *testing.T) {
		_, _, z, buildLeaf, buildInternal := setup(t)
		leftSub := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))},
		})
		// Descendant malformed node contains "b" followed by an empty child,
		// nested under an intermediate page with explicit first separator "b"
		// below the root fence "m".
		malformed := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"b", "old"}}))},
			{key: []byte{}, child: page.PageChildRef(buildLeaf(nil))},
		})
		midSub := buildInternal([]internalEntry{
			{key: []byte("b"), child: page.PageChildRef(malformed)},
		})
		rootID := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(leftSub)},
			{key: []byte("m"), child: page.PageChildRef(midSub)},
		})
		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.Set([]byte("z"), []byte("2")); err != nil {
			t.Fatal(err)
		}
		if _, err := z.PrepareReadOnly(rootID, wb, ReadOnlyPrepareOptions{}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected PrepareReadOnly ErrSpanNativeReducerValidation for explicit intermediate separator below ancestor lower bound, got %v", err)
		}
		if _, err := z.PrepareReadOnly(rootID, wb, ReadOnlyPrepareOptions{OmitKeys: true}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected PrepareReadOnly(OmitKeys) ErrSpanNativeReducerValidation for explicit intermediate separator below ancestor lower bound, got %v", err)
		}
		if _, err := z.PrepareReadOnly(rootID, wb, ReadOnlyPrepareOptions{
			OmitKeys:         true,
			DiscardLeafSpans: true,
			LeafSpanCallback: func(ReadOnlyLeafSpan) {},
		}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected streamed PrepareReadOnly(OmitKeys) ErrSpanNativeReducerValidation for explicit intermediate separator below ancestor lower bound, got %v", err)
		}
		if _, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected ApplyWithOptions ErrSpanNativeReducerValidation for explicit intermediate separator below ancestor lower bound, got %v", err)
		}
	})

	t.Run("explicit-compressed-intermediate-separator-below-ancestor-lower-bound", func(t *testing.T) {
		_, _, z, buildLeaf, buildInternal := setup(t)
		z.SetIndexInternalPrefixCompression(true, true)
		leftSub := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))},
		})
		// Compressed multi-child intermediate page: GetInternalEntryRefView(1)
		// for sibling "zz" can overwrite the scratch-backed key "b" for child 0.
		malformed := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"b", "old"}}))},
			{key: []byte{}, child: page.PageChildRef(buildLeaf(nil))},
		})
		midSub := buildInternal([]internalEntry{
			{key: []byte("b"), child: page.PageChildRef(malformed)},
			{key: []byte("zz"), child: page.PageChildRef(buildLeaf([][2]string{{"zz", "3"}}))},
		})
		rootID := buildInternal([]internalEntry{
			{key: []byte{}, child: page.PageChildRef(leftSub)},
			{key: []byte("m"), child: page.PageChildRef(midSub)},
		})
		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.Set([]byte("z"), []byte("2")); err != nil {
			t.Fatal(err)
		}
		if _, err := z.PrepareReadOnly(rootID, wb, ReadOnlyPrepareOptions{}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected PrepareReadOnly ErrSpanNativeReducerValidation for compressed intermediate separator below ancestor lower bound, got %v", err)
		}
		if _, err := z.PrepareReadOnly(rootID, wb, ReadOnlyPrepareOptions{OmitKeys: true}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected PrepareReadOnly(OmitKeys) ErrSpanNativeReducerValidation for compressed intermediate separator below ancestor lower bound, got %v", err)
		}
		if _, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{SpanNativeApply: true}); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("expected ApplyWithOptions ErrSpanNativeReducerValidation for compressed intermediate separator below ancestor lower bound, got %v", err)
		}
	})
}

func TestPrepareReadOnly_PrimaryDirectorySeparatesPhysicalRepairBounds(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	alloc := &MockAllocator{p: p}
	z := New(p, alloc)

	a, err := primaryarena.Open(filepath.Join(dir, "index.db.primary"))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err := a.SetMetadataDecoder(rootpublication.PrimaryBankMetadataEdgesV5); err != nil {
		t.Fatal(err)
	}
	if err := p.AttachPrimaryBankPager(a.Pager()); err != nil {
		t.Fatal(err)
	}
	z.SetPrimaryArena(a)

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

	// Reserve page 0 so base rootID != 0.
	if _, err := alloc.Alloc(0); err != nil {
		t.Fatal(err)
	}
	leaf0 := buildLeaf([][2]string{{"a", "1"}})
	leaf1Empty := buildLeaf(nil)
	baseRoot, err := alloc.Alloc(0)
	if err != nil {
		t.Fatal(err)
	}
	data, err := p.GetForWrite(baseRoot)
	if err != nil {
		t.Fatal(err)
	}
	b := z.newBuilderForType(data, page.PageTypeInternal, nil)
	b.SetPageID(baseRoot)
	if err := b.AddInternalChildRef([]byte{}, page.PageChildRef(leaf0)); err != nil {
		t.Fatal(err)
	}
	if err := b.AddInternalChildRef([]byte{}, page.PageChildRef(leaf1Empty)); err != nil {
		t.Fatal(err)
	}
	b.FinishNoNode()

	entries := []node.PrimaryDirectoryEntry{
		{Key: []byte("c"), Revision: 1, Kind: node.PrimaryAbsence, ClassSlot: 0},
	}
	dirRoot, err := z.RebasePrimaryRoot(baseRoot, 1, entries)
	if err != nil {
		t.Fatal(err)
	}

	wb := batch.New(nil, 1024)
	defer wb.Close()
	if err := wb.SetOps([]batch.Entry{{Type: batch.OpPut, Key: []byte("z"), Value: []byte("2"), Revision: 2}}); err != nil {
		t.Fatal(err)
	}

	// Retained preparation path (lazy normalization).
	retained, err := z.PrepareReadOnly(dirRoot, wb, ReadOnlyPrepareOptions{})
	if err != nil {
		t.Fatalf("retained PrepareReadOnly failed: %v", err)
	}
	if retained.ExactLeafSpans {
		t.Fatalf("expected ExactLeafSpans=false")
	}
	if len(retained.LeafSpans) != 1 || !bytes.Equal(retained.LeafSpans[0].LowKey, []byte("z")) || retained.LeafSpans[0].HighKey != nil {
		t.Fatalf("unexpected retained spans: %+v", retained.LeafSpans)
	}

	// Callback/discarded preparation path (eager normalization).
	var streamed []ReadOnlyLeafSpan
	if _, err := z.PrepareReadOnly(dirRoot, wb, ReadOnlyPrepareOptions{
		DiscardLeafSpans: true,
		LeafSpanCallback: func(span ReadOnlyLeafSpan) { streamed = append(streamed, span) },
	}); err != nil {
		t.Fatalf("callback PrepareReadOnly failed: %v", err)
	}
	if len(streamed) != 1 || !bytes.Equal(streamed[0].LowKey, []byte("z")) || streamed[0].HighKey != nil {
		t.Fatalf("unexpected streamed spans: %+v", streamed)
	}

	// ApplyWithOptions through primary directory must materialize and repair
	// the malformed base so both existing and new keys are readable.
	res, err := z.ApplyWithOptions(dirRoot, wb, ApplyOptions{SpanNativeApply: true})
	if err != nil {
		t.Fatalf("ApplyWithOptions failed: %v", err)
	}
	resImg, err := p.Get(res.RootID)
	if err != nil {
		t.Fatal(err)
	}
	d, err := node.DecodePrimaryDirectory(resImg)
	if err != nil {
		t.Fatalf("DecodePrimaryDirectory: %v", err)
	}
	if base, _ := d.Base(); base.Ref.Page == baseRoot {
		t.Fatalf("expected malformed base %d to be repaired and replaced", baseRoot)
	}
	tr := tree.New(p, nil, res.RootID)
	for _, kv := range [][2]string{{"a", "1"}, {"z", "2"}} {
		if got, err := tr.Get([]byte(kv[0])); err != nil || string(got) != kv[1] {
			t.Fatalf("Get(%q)=(%q, %v) want (%q, nil)", kv[0], got, err, kv[1])
		}
	}
	if _, err := tr.Get([]byte("c")); err == nil {
		t.Fatalf("Get(c) unexpectedly succeeded")
	}
}
func TestPrepareReadOnly_PrimaryDirectoryCachesMalformedNormalization(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 256*page.PageSize)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	alloc := &MockAllocator{p: p}
	z := New(p, alloc)
	z.SetIndexInternalPrefixCompression(true, true)

	a, err := primaryarena.Open(filepath.Join(dir, "index.db.primary"))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err := a.SetMetadataDecoder(rootpublication.PrimaryBankMetadataEdgesV5); err != nil {
		t.Fatal(err)
	}
	if err := p.AttachPrimaryBankPager(a.Pager()); err != nil {
		t.Fatal(err)
	}
	z.SetPrimaryArena(a)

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

	// Reserve page 0 so baseRoot != 0.
	if _, err := alloc.Alloc(0); err != nil {
		t.Fatal(err)
	}
	const count = 137
	entries := make([]internalEntry, count)
	for i := 0; i < count-1; i++ {
		k := fmt.Sprintf("k%03d", i)
		sep := []byte(k)
		if i == 0 {
			sep = []byte{}
		}
		entries[i] = internalEntry{
			key:   sep,
			child: page.PageChildRef(buildLeaf([][2]string{{k, "v"}})),
		}
	}
	entries[count-1] = internalEntry{
		key:   []byte{},
		child: page.PageChildRef(buildLeaf(nil)),
	}
	baseRoot, err := alloc.Alloc(0)
	if err != nil {
		t.Fatal(err)
	}
	data, err := p.GetForWrite(baseRoot)
	if err != nil {
		t.Fatal(err)
	}
	b := z.newBuilderForType(data, page.PageTypeInternal, nil)
	b.SetPageID(baseRoot)
	for _, e := range entries {
		if err := b.AddInternalChildRef(e.key, e.child); err != nil {
			t.Fatal(err)
		}
	}
	b.FinishNoNode()

	dirEntries := []node.PrimaryDirectoryEntry{
		{Key: []byte("m000"), Revision: 1, Kind: node.PrimaryAbsence, ClassSlot: 0},
	}
	dirRoot, err := z.RebasePrimaryRoot(baseRoot, 1, dirEntries)
	if err != nil {
		t.Fatal(err)
	}

	const numOps = 1000
	ops := make([]batch.Entry, numOps)
	for i := range ops {
		ops[i] = batch.Entry{
			Type:     batch.OpPut,
			Key:      []byte(fmt.Sprintf("z%04d", i)),
			Value:    []byte("v"),
			Revision: 2,
		}
	}
	res, err := z.PrepareReadOnlyPlan(dirRoot, ops, nil, ReadOnlyPrepareOptions{
		OmitKeys:         true,
		DiscardLeafSpans: true,
	})
	if err != nil {
		t.Fatalf("PrepareReadOnlyPlan failed: %v", err)
	}
	// Normalization runs once (137 leaf reads) instead of once per point op
	// (139,000+ loads).
	if res.Metrics.ZipperNodeLoads > 3*numOps+2*count {
		t.Fatalf("expected cached malformed normalization to bound node loads, got %d", res.Metrics.ZipperNodeLoads)
	}
}

func TestPrepareReadOnly_PrimaryDirectoryRepairsMalformedDescendant(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	alloc := &MockAllocator{p: p}
	z := New(p, alloc)

	a, err := primaryarena.Open(filepath.Join(dir, "index.db.primary"))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err := a.SetMetadataDecoder(rootpublication.PrimaryBankMetadataEdgesV5); err != nil {
		t.Fatal(err)
	}
	if err := p.AttachPrimaryBankPager(a.Pager()); err != nil {
		t.Fatal(err)
	}
	z.SetPrimaryArena(a)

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

	// Reserve page 0 so baseRoot != 0.
	if _, err := alloc.Alloc(0); err != nil {
		t.Fatal(err)
	}
	// Healthy internal root pointing to a malformed internal descendant.
	malformedChild := buildInternal([]internalEntry{
		{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))},
		{key: []byte{}, child: page.PageChildRef(buildLeaf(nil))},
	})
	baseRoot := buildInternal([]internalEntry{
		{key: []byte{}, child: page.PageChildRef(malformedChild)},
	})

	dirEntries := []node.PrimaryDirectoryEntry{
		{Key: []byte("c"), Revision: 1, Kind: node.PrimaryAbsence, ClassSlot: 0},
	}
	dirRoot, err := z.RebasePrimaryRoot(baseRoot, 1, dirEntries)
	if err != nil {
		t.Fatal(err)
	}

	wb := batch.New(nil, 1024)
	defer wb.Close()
	if err := wb.SetOps([]batch.Entry{{Type: batch.OpPut, Key: []byte("z"), Value: []byte("2"), Revision: 2}}); err != nil {
		t.Fatal(err)
	}

	res, err := z.ApplyWithOptions(dirRoot, wb, ApplyOptions{SpanNativeApply: true})
	if err != nil {
		t.Fatalf("ApplyWithOptions failed: %v", err)
	}
	resImg, err := p.Get(res.RootID)
	if err != nil {
		t.Fatal(err)
	}
	d, err := node.DecodePrimaryDirectory(resImg)
	if err != nil {
		t.Fatalf("DecodePrimaryDirectory: %v", err)
	}
	if base, _ := d.Base(); base.Ref.Page == baseRoot {
		t.Fatalf("expected malformed-descendant base %d to be repaired and replaced", baseRoot)
	}
	tr := tree.New(p, nil, res.RootID)
	for _, kv := range [][2]string{{"a", "1"}, {"z", "2"}} {
		if got, err := tr.Get([]byte(kv[0])); err != nil || string(got) != kv[1] {
			t.Fatalf("Get(%q)=(%q, %v) want (%q, nil)", kv[0], got, err, kv[1])
		}
	}
	if _, err := tr.Get([]byte("c")); err == nil {
		t.Fatalf("Get(c) unexpectedly succeeded")
	}
}

func TestPrepareReadOnly_PrimaryDirectoryCachesMalformedDescendantBelowFirstSeparator(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 256*page.PageSize)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	alloc := &MockAllocator{p: p}
	z := New(p, alloc)
	z.SetIndexInternalPrefixCompression(true, true)

	a, err := primaryarena.Open(filepath.Join(dir, "index.db.primary"))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err := a.SetMetadataDecoder(rootpublication.PrimaryBankMetadataEdgesV5); err != nil {
		t.Fatal(err)
	}
	if err := p.AttachPrimaryBankPager(a.Pager()); err != nil {
		t.Fatal(err)
	}
	z.SetPrimaryArena(a)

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

	if _, err := alloc.Alloc(0); err != nil {
		t.Fatal(err)
	}
	const count = 137
	entries := make([]internalEntry, count)
	for i := 0; i < count-1; i++ {
		k := fmt.Sprintf("k%03d", i)
		sep := []byte(k)
		if i == 0 {
			sep = []byte{}
		}
		entries[i] = internalEntry{
			key:   sep,
			child: page.PageChildRef(buildLeaf([][2]string{{k, "v"}})),
		}
	}
	entries[count-1] = internalEntry{
		key:   []byte{},
		child: page.PageChildRef(buildLeaf(nil)),
	}
	malformed := buildInternal(entries)
	// Explicit first separator "k000" above all 1,000 inserted keys ("a000".."a999").
	baseRoot := buildInternal([]internalEntry{
		{key: []byte("k000"), child: page.PageChildRef(malformed)},
	})
	dirEntries := []node.PrimaryDirectoryEntry{
		{Key: []byte("m000"), Revision: 1, Kind: node.PrimaryAbsence, ClassSlot: 0},
	}
	dirRoot, err := z.RebasePrimaryRoot(baseRoot, 1, dirEntries)
	if err != nil {
		t.Fatal(err)
	}

	const numOps = 1000
	ops := make([]batch.Entry, numOps)
	for i := range ops {
		ops[i] = batch.Entry{
			Type:     batch.OpPut,
			Key:      []byte(fmt.Sprintf("a%04d", i)),
			Value:    []byte("v"),
			Revision: 2,
		}
	}
	res, err := z.PrepareReadOnlyPlan(dirRoot, ops, nil, ReadOnlyPrepareOptions{
		OmitKeys:         true,
		DiscardLeafSpans: true,
	})
	if err != nil {
		t.Fatalf("PrepareReadOnlyPlan failed: %v", err)
	}
	if len(res.normalizedCache) != 1 {
		t.Fatalf("expected 1 cached normalization entry, got %d", len(res.normalizedCache))
	}
	if res.Metrics.ZipperNodeLoads > 4*numOps+2*count {
		t.Fatalf("expected cached malformed normalization to bound node loads, got %d", res.Metrics.ZipperNodeLoads)
	}

	// Retained and callback plans with keys enabled must produce valid
	// non-inverted logical spans even when ops precede the first separator.
	retained, err := z.PrepareReadOnlyPlan(dirRoot, ops[:2], nil, ReadOnlyPrepareOptions{})
	if err != nil {
		t.Fatalf("retained PrepareReadOnlyPlan with keys failed: %v", err)
	}
	if err := retained.ValidateLeafSpans(); err != nil {
		t.Fatalf("retained ValidateLeafSpans: %v", err)
	}
	if len(retained.LeafSpans) != 2 || !bytes.Equal(retained.LeafSpans[0].LowKey, []byte("a0000")) || !bytes.Equal(retained.LeafSpans[0].HighKey, []byte("a0001")) {
		t.Fatalf("unexpected retained spans: %+v", retained.LeafSpans)
	}
	if len(retained.normalizedCache) != 1 {
		t.Fatalf("expected 1 cached normalization entry for retained plan, got %d", len(retained.normalizedCache))
	}
	var streamed []ReadOnlyLeafSpan
	if _, err := z.PrepareReadOnlyPlan(dirRoot, ops[:2], nil, ReadOnlyPrepareOptions{
		DiscardLeafSpans: true,
		LeafSpanCallback: func(span ReadOnlyLeafSpan) { streamed = append(streamed, span) },
	}); err != nil {
		t.Fatalf("callback PrepareReadOnlyPlan with keys failed: %v", err)
	}
	if len(streamed) != 2 || !bytes.Equal(streamed[0].LowKey, []byte("a0000")) || !bytes.Equal(streamed[0].HighKey, []byte("a0001")) {
		t.Fatalf("unexpected streamed spans: %+v", streamed)
	}
}

func TestPrepareReadOnly_PrimaryDirectoryUnionOverflowRepairsIncomingMalformedPath(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 256*page.PageSize)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	alloc := &MockAllocator{p: p}
	z := New(p, alloc)

	a, err := primaryarena.Open(filepath.Join(dir, "index.db.primary"))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err := a.SetMetadataDecoder(rootpublication.PrimaryBankMetadataEdgesV5); err != nil {
		t.Fatal(err)
	}
	if err := p.AttachPrimaryBankPager(a.Pager()); err != nil {
		t.Fatal(err)
	}
	z.SetPrimaryArena(a)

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

	if _, err := alloc.Alloc(0); err != nil {
		t.Fatal(err)
	}
	leftHealthy := buildLeaf([][2]string{{"a", "1"}})
	rightMalformed := buildInternal([]internalEntry{
		{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"x", "orig"}}))},
		{key: []byte{}, child: page.PageChildRef(buildLeaf(nil))},
	})
	baseRoot := buildInternal([]internalEntry{
		{key: []byte{}, child: page.PageChildRef(leftHealthy)},
		{key: []byte("m"), child: page.PageChildRef(rightMalformed)},
	})

	// Fill directory to capacity (PrimaryDirectoryMaxEntries) with keys on the
	// healthy left subtree.
	dirEntries := make([]node.PrimaryDirectoryEntry, node.PrimaryDirectoryMaxEntries)
	for i := range dirEntries {
		dirEntries[i] = node.PrimaryDirectoryEntry{
			Key:       []byte(fmt.Sprintf("d%03d", i)),
			Revision:  1,
			Kind:      node.PrimaryAbsence,
			ClassSlot: uint16(i),
		}
	}
	dirRoot, err := z.RebasePrimaryRoot(baseRoot, 1, dirEntries)
	if err != nil {
		t.Fatal(err)
	}

	// Single incoming write targets the malformed right subtree, triggering
	// union-only overflow while fitting independently in the overlay.
	wb := batch.New(nil, 1024)
	defer wb.Close()
	if err := wb.SetOps([]batch.Entry{{Type: batch.OpPut, Key: []byte("z"), Value: []byte("new"), Revision: 2}}); err != nil {
		t.Fatal(err)
	}
	res, err := z.ApplyWithOptions(dirRoot, wb, ApplyOptions{SpanNativeApply: true})
	if err != nil {
		t.Fatalf("ApplyWithOptions failed: %v", err)
	}
	tr := tree.New(p, nil, res.RootID)
	for _, kv := range [][2]string{{"a", "1"}, {"x", "orig"}, {"z", "new"}} {
		if got, err := tr.Get([]byte(kv[0])); err != nil || string(got) != kv[1] {
			t.Fatalf("Get(%q)=(%q, %v) want (%q, nil)", kv[0], got, err, kv[1])
		}
	}
}

func TestPrepareReadOnly_CountTouchedOldEntriesRejectsShadowedMalformedPrimaryBase(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	alloc := &MockAllocator{p: p}
	z := New(p, alloc)

	a, err := primaryarena.Open(filepath.Join(dir, "index.db.primary"))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err := a.SetMetadataDecoder(rootpublication.PrimaryBankMetadataEdgesV5); err != nil {
		t.Fatal(err)
	}
	if err := p.AttachPrimaryBankPager(a.Pager()); err != nil {
		t.Fatal(err)
	}
	z.SetPrimaryArena(a)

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

	if _, err := alloc.Alloc(0); err != nil {
		t.Fatal(err)
	}
	// Ambiguous malformed base (empty non-first separator on an internal child).
	sub0 := buildInternal([]internalEntry{{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))}})
	sub1 := buildInternal([]internalEntry{{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"z", "2"}}))}})
	baseRoot := buildInternal([]internalEntry{
		{key: []byte{}, child: page.PageChildRef(sub0)},
		{key: []byte{}, child: page.PageChildRef(sub1)},
	})

	// Inline absence shadows key "m" in the directory.
	dirRoot, err := z.RebasePrimaryRoot(baseRoot, 1, []node.PrimaryDirectoryEntry{
		{Key: []byte("m"), Revision: 1, Kind: node.PrimaryAbsence, ClassSlot: 0},
	})
	if err != nil {
		t.Fatal(err)
	}

	ops := []batch.Entry{{Type: batch.OpPut, Key: []byte("m"), Value: []byte("new"), Revision: 2}}
	if _, err := z.PrepareReadOnlyPlan(dirRoot, ops, nil, ReadOnlyPrepareOptions{CountTouchedOldEntries: true}); !errors.Is(err, ErrReadOnlyPrepareProfileLimit) {
		t.Fatalf("PrepareReadOnlyPlan(CountTouchedOldEntries) err=%v want ErrReadOnlyPrepareProfileLimit", err)
	}

	// Restrictive profile limits must also reject shadowed keys over a healthy
	// multi-level base before descending past depth/page budget.
	healthyChild := buildInternal([]internalEntry{{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))}})
	healthyBase := buildInternal([]internalEntry{{key: []byte{}, child: page.PageChildRef(healthyChild)}})
	healthyDir, err := z.RebasePrimaryRoot(healthyBase, 1, []node.PrimaryDirectoryEntry{
		{Key: []byte("m"), Revision: 1, Kind: node.PrimaryAbsence, ClassSlot: 0},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := z.PrepareReadOnlyPlan(healthyDir, ops, nil, ReadOnlyPrepareOptions{
		CountTouchedOldEntries: true,
		MaxTouchedPages:        1,
		MaxTouchedDepth:        1,
	}); !errors.Is(err, ErrReadOnlyPrepareProfileLimit) {
		t.Fatalf("expected ErrReadOnlyPrepareProfileLimit for restrictive budget on shadowed key, got %v", err)
	}

	// Full directory union overflow must return ErrReadOnlyPrepareProfileLimit
	// before admission because applyPrimaryDirectory will materialize existing entries.
	fullEntries := make([]node.PrimaryDirectoryEntry, node.PrimaryDirectoryMaxEntries)
	for i := range fullEntries {
		fullEntries[i] = node.PrimaryDirectoryEntry{
			Key:       []byte(fmt.Sprintf("d%03d", i)),
			Revision:  1,
			Kind:      node.PrimaryAbsence,
			ClassSlot: uint16(i),
		}
	}
	fullDir, err := z.RebasePrimaryRoot(healthyBase, 1, fullEntries)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := z.PrepareReadOnlyPlan(fullDir, []batch.Entry{{Type: batch.OpPut, Key: []byte("z"), Value: []byte("v"), Revision: 2}}, nil, ReadOnlyPrepareOptions{
		CountTouchedOldEntries: true,
	}); !errors.Is(err, ErrReadOnlyPrepareProfileLimit) {
		t.Fatalf("expected ErrReadOnlyPrepareProfileLimit for full directory union overflow, got %v", err)
	}
}

func TestPrepareReadOnly_CountTouchedOldEntriesRejectsOversizedBatchPrimaryDirectory(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	alloc := &MockAllocator{p: p}
	z := New(p, alloc)
	z.SetPrimaryDirectory(true)

	type internalEntry struct {
		key   []byte
		child page.ChildRef
	}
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

	if _, err := alloc.Alloc(0); err != nil {
		t.Fatal(err)
	}
	// Separate healthy left subtree ("a" range) and malformed right subtree ("z" range).
	subA := buildInternal([]internalEntry{{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"a", "1"}}))}})
	subB := buildInternal([]internalEntry{
		{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"z", "2"}}))},
		{key: []byte{}, child: page.PageChildRef(buildLeaf([][2]string{{"zz", "3"}}))},
	})
	baseRoot := buildInternal([]internalEntry{
		{key: []byte{}, child: page.PageChildRef(subA)},
		{key: []byte("m"), child: page.PageChildRef(subB)},
	})

	// Existing directory entry targets subB, disjoint from the incoming "a..." batch.
	dirRoot, err := z.RebasePrimaryRoot(baseRoot, 1, []node.PrimaryDirectoryEntry{
		{Key: []byte("z"), Revision: 1, Kind: node.PrimaryAbsence, ClassSlot: 0},
	})
	if err != nil {
		t.Fatal(err)
	}
	emptyDirRoot, err := z.RebasePrimaryRoot(subA, 1, nil)
	if err != nil {
		t.Fatal(err)
	}

	ops := make([]batch.Entry, node.PrimaryDirectoryMaxEntries+1)
	for i := range ops {
		ops[i] = batch.Entry{
			Type:     batch.OpPut,
			Key:      []byte(fmt.Sprintf("a%03d", i)),
			Value:    []byte("v"),
			Revision: page.EntryRevision(i + 2),
		}
	}

	if _, err := z.PrepareReadOnlyPlan(dirRoot, ops, nil, ReadOnlyPrepareOptions{
		CountTouchedOldEntries: true,
	}); !errors.Is(err, ErrReadOnlyPrepareProfileLimit) {
		t.Fatalf("expected ErrReadOnlyPrepareProfileLimit for oversized batch on non-empty directory, got %v", err)
	}
	if _, err := z.PrepareReadOnlyPlan(emptyDirRoot, ops, nil, ReadOnlyPrepareOptions{
		CountTouchedOldEntries: true,
	}); !errors.Is(err, ErrReadOnlyPrepareProfileLimit) {
		t.Fatalf("expected ErrReadOnlyPrepareProfileLimit for oversized batch on empty directory, got %v", err)
	}

	oversizedKey := make([]byte, page.PageSize-node.PrimaryDirectoryHeapOffset+1)
	oversizedKey[0] = 'a'
	if _, err := z.PrepareReadOnlyPlan(emptyDirRoot, []batch.Entry{
		{Type: batch.OpPut, Key: oversizedKey, Value: []byte("v"), Revision: 2},
	}, nil, ReadOnlyPrepareOptions{
		CountTouchedOldEntries: true,
	}); !errors.Is(err, ErrReadOnlyPrepareProfileLimit) {
		t.Fatalf("expected ErrReadOnlyPrepareProfileLimit for oversized key bytes on empty directory, got %v", err)
	}
}

func TestPrepareReadOnly_CountTouchedOldEntriesEnforcesLeafBudgetOnShadowedPrimaryBase(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	alloc := &MockAllocator{p: p}
	z := New(p, alloc)
	z.SetPrimaryDirectory(true)

	type internalEntry struct {
		key   []byte
		child page.ChildRef
	}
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

	if _, err := alloc.Alloc(0); err != nil {
		t.Fatal(err)
	}
	leafID := buildLeaf([][2]string{{"a", "1"}, {"b", "2"}, {"c", "3"}})
	healthyBase := buildInternal([]internalEntry{{key: []byte{}, child: page.PageChildRef(leafID)}})
	dirRoot, err := z.RebasePrimaryRoot(healthyBase, 1, []node.PrimaryDirectoryEntry{
		{Key: []byte("m"), Revision: 1, Kind: node.PrimaryAbsence, ClassSlot: 0},
	})
	if err != nil {
		t.Fatal(err)
	}

	ops := []batch.Entry{{Type: batch.OpPut, Key: []byte("m"), Value: []byte("new"), Revision: 2}}

	// Directory (depth 1) + healthy internal base (depth 2) fit in (2, 2),
	// but the depth-3 page-backed leaf must be rejected.
	for _, tc := range []struct {
		name  string
		pages uint64
		depth uint32
		ents  uint64
	}{
		{name: "pages_and_depth_stop_at_base", pages: 2, depth: 2},
		{name: "pages_stop_at_base", pages: 2, depth: 3},
		{name: "depth_stops_at_base", pages: 3, depth: 2},
		{name: "entries_exclude_leaf", pages: 3, depth: 3, ents: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := z.PrepareReadOnlyPlan(dirRoot, ops, nil, ReadOnlyPrepareOptions{
				CountTouchedOldEntries: true,
				MaxTouchedPages:        tc.pages,
				MaxTouchedDepth:        tc.depth,
				MaxTouchedOldEntries:   tc.ents,
			}); !errors.Is(err, ErrReadOnlyPrepareProfileLimit) {
				t.Fatalf("got err=%v want ErrReadOnlyPrepareProfileLimit", err)
			}
		})
	}

	res, err := z.PrepareReadOnlyPlan(dirRoot, ops, nil, ReadOnlyPrepareOptions{
		CountTouchedOldEntries: true,
		MaxTouchedPages:        3,
		MaxTouchedDepth:        3,
		MaxTouchedOldEntries:   5,
	})
	if err != nil {
		t.Fatalf("expected budget (pages=3, depth=3, entries=5) to succeed, got %v", err)
	}
	if res.TouchedOldPages != 3 || res.TouchedOldLeafPages != 1 || res.TouchedOldLeafEntries != 3 || res.MaxTouchedDepth != 3 {
		t.Fatalf("unexpected profile counts: pages=%d leafPages=%d leafEntries=%d maxDepth=%d",
			res.TouchedOldPages, res.TouchedOldLeafPages, res.TouchedOldLeafEntries, res.MaxTouchedDepth)
	}

	// Verify budget checks happen BEFORE loading the child page: pointing the
	// internal base at an unallocated page ID must still return
	// ErrReadOnlyPrepareProfileLimit instead of a pager read error.
	oobBase := buildInternal([]internalEntry{{key: []byte{}, child: page.PageChildRef(p.PageCount() + 100)}})
	oobDir, err := z.RebasePrimaryRoot(oobBase, 1, []node.PrimaryDirectoryEntry{
		{Key: []byte("m"), Revision: 1, Kind: node.PrimaryAbsence, ClassSlot: 0},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		pages uint64
		depth uint32
	}{
		{name: "oob_pages_and_depth_stop_before_load", pages: 2, depth: 2},
		{name: "oob_pages_stop_before_load", pages: 2, depth: 3},
		{name: "oob_depth_stops_before_load", pages: 3, depth: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := z.PrepareReadOnlyPlan(oobDir, ops, nil, ReadOnlyPrepareOptions{
				CountTouchedOldEntries: true,
				MaxTouchedPages:        tc.pages,
				MaxTouchedDepth:        tc.depth,
			}); !errors.Is(err, ErrReadOnlyPrepareProfileLimit) {
				t.Fatalf("got err=%v want ErrReadOnlyPrepareProfileLimit before loading child", err)
			}
		})
	}
}

func TestPrepareReadOnlyAndApply_RepairsLegacyEmptyLeafLogRefAndAccountsRefs(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	store := newSerialBatchSpyStore()
	alloc := &MockAllocator{p: p}
	z := New(p, alloc)
	z.SetOuterLeavesInValueLog(true)
	z.SetLeafPageLog(store)
	z.SetLeafPageReader(store)
	z.SetIndexInternalPrefixCompression(true, true)

	appendLeaf := func(kvs [][2]string) page.LeafLogPtr {
		buf := make([]byte, page.PageSize)
		b := z.newLeafBuilder(buf, nil)
		b.SetPageID(0)
		for _, kv := range kvs {
			if err := b.AddLeafEntry([]byte(kv[0]), []byte(kv[1]), node.FlagInline, page.ValuePtr{}); err != nil {
				t.Fatal(err)
			}
		}
		b.FinishNoNode()
		ptr, err := store.AppendLeafPage(buf)
		if err != nil {
			t.Fatal(err)
		}
		return ptr
	}

	leaf0 := appendLeaf([][2]string{{"a1", "v1"}, {"a2", "v2"}})
	leaf1 := appendLeaf([][2]string{{"b1", "vb1"}, {"b2", "vb2"}})
	leaf2Empty := appendLeaf(nil)

	// Reserve page 0 so rootID != 0 (0 denotes an empty/cold-build tree).
	if _, err := alloc.Alloc(0); err != nil {
		t.Fatal(err)
	}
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
	for _, e := range []internalEntry{
		{key: []byte{}, child: page.LeafLogChildRef(leaf0)},
		{key: []byte("b1"), child: page.LeafLogChildRef(leaf1)},
		{key: []byte{}, child: page.LeafLogChildRef(leaf2Empty)},
	} {
		if err := b.AddInternalChildRef(e.key, e.child); err != nil {
			t.Fatal(err)
		}
	}
	b.FinishNoNode()

	// Delete b2 (in leaf1) and insert m1 (after b2) with CollectOldPointerRefs=true.
	wb := batch.New(nil, 1024)
	defer wb.Close()
	if err := wb.Delete([]byte("b2")); err != nil {
		t.Fatal(err)
	}
	if err := wb.Set([]byte("m1"), []byte("vm1")); err != nil {
		t.Fatal(err)
	}

	res, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{
		SpanNativeApply:       true,
		CollectOldPointerRefs: true,
	})
	if err != nil {
		t.Fatalf("ApplyWithOptions failed: %v", err)
	}
	if res.SpanNativeUsed {
		t.Fatalf("expected span-native fallback on corrupted empty non-first leaf-log key")
	}

	// Dropped empty leaf2Empty must appear exactly once in RetiredOuterLeafPtrs.
	retired := res.RetiredOuterLeafPtrs()
	emptyCount := 0
	for _, ptr := range retired {
		if ptr == leaf2Empty {
			emptyCount++
		}
	}
	if emptyCount != 1 {
		t.Fatalf("leaf2Empty retired count=%d want 1 (all=%v)", emptyCount, retired)
	}

	// Verify healed tree contents, strict internal ordering, and exact
	// leaf-count delta accounting (coalesceLeafChildren may also merge leaf0+leaf1
	// during delete maintenance, producing 1 leaf and net delta -2 instead of -1).
	var got [][2]string
	rootData, err := p.Get(res.RootID)
	if err != nil {
		t.Fatal(err)
	}
	rootNode := node.NewNode(rootData)
	if rootNode.Count() < 1 || rootNode.Count() > 2 {
		t.Fatalf("repaired root count=%d want 1 or 2", rootNode.Count())
	}
	var prevSep []byte
	for i := uint16(0); i < rootNode.Count(); i++ {
		sep, cr, err := rootNode.GetInternalEntryRefView(i)
		if err != nil {
			t.Fatal(err)
		}
		if i > 0 && (len(sep) == 0 || bytes.Compare(sep, prevSep) <= 0) {
			t.Fatalf("repaired root[%d] invalid separator: prev=%q key=%q", i, prevSep, sep)
		}
		prevSep = append([]byte(nil), sep...)
		raw, err := store.Read(cr.Log.ValuePtr())
		if err != nil {
			t.Fatal(err)
		}
		ln := node.NewNode(raw)
		for j := uint16(0); j < ln.Count(); j++ {
			k, v, _, _, _, err := ln.GetLeafEntryViewWithRevision(j)
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, [2]string{string(k), string(v)})
		}
	}
	// RawLeafReferenceDelta must equal finalLeafCount - initialLeafCount (3).
	wantDelta := int64(rootNode.Count()) - 3
	deltas := make(map[uint32]int64)
	ok, err := z.RawLeafReferenceDelta(&res, rootID, res.RootID, func(id uint32, d int64) error {
		deltas[id] += d
		return nil
	})
	if err != nil || !ok {
		t.Fatalf("RawLeafReferenceDelta ok=%v err=%v", ok, err)
	}
	if deltas[leaf2Empty.ValueLogFileID()] != wantDelta {
		t.Fatalf("RawLeafReferenceDelta[%d]=%d want %d (all=%v)", leaf2Empty.ValueLogFileID(), deltas[leaf2Empty.ValueLogFileID()], wantDelta, deltas)
	}
	want := [][2]string{{"a1", "v1"}, {"a2", "v2"}, {"b1", "vb1"}, {"m1", "vm1"}}
	if len(got) != len(want) {
		t.Fatalf("scan=%v want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("scan[%d]=%v want %v", i, got[i], want[i])
		}
	}

	// Follow-up span-native apply on healed root must succeed using span-native.
	wb2 := batch.New(nil, 1024)
	defer wb2.Close()
	if err := wb2.Set([]byte("m2"), []byte("vm2")); err != nil {
		t.Fatal(err)
	}
	res2, err := z.ApplyWithOptions(res.RootID, wb2, ApplyOptions{
		SpanNativeApply:       true,
		CollectOldPointerRefs: true,
	})
	if err != nil {
		t.Fatalf("follow-up ApplyWithOptions failed: %v", err)
	}
	if !res2.SpanNativeUsed {
		t.Fatalf("expected follow-up apply on repaired root to use span-native (reason=%q)", res2.SpanNativeFallbackReason)
	}
}

func TestPrepareReadOnlyAndApply_RepairsLegacyEmptyLeafLogRef137Entries(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	store := newSerialBatchSpyStore()
	alloc := &MockAllocator{p: p}
	z := New(p, alloc)
	z.SetOuterLeavesInValueLog(true)
	z.SetLeafPageLog(store)
	z.SetLeafPageReader(store)
	z.SetIndexInternalPrefixCompression(true, true)

	appendLeaf := func(kvs [][2]string) page.LeafLogPtr {
		buf := make([]byte, page.PageSize)
		b := z.newLeafBuilder(buf, nil)
		b.SetPageID(0)
		for _, kv := range kvs {
			if err := b.AddLeafEntry([]byte(kv[0]), []byte(kv[1]), node.FlagInline, page.ValuePtr{}); err != nil {
				t.Fatal(err)
			}
		}
		b.FinishNoNode()
		ptr, err := store.AppendLeafPage(buf)
		if err != nil {
			t.Fatal(err)
		}
		return ptr
	}

	const count = 137
	entries := make([]internalEntry, count)
	for i := 0; i < count-1; i++ {
		k := fmt.Sprintf("k%03d", i)
		sep := []byte(k)
		if i == 0 {
			sep = []byte{}
		}
		entries[i] = internalEntry{
			key:   sep,
			child: page.LeafLogChildRef(appendLeaf([][2]string{{k, "v"}})),
		}
	}
	emptyTrailing := appendLeaf(nil)
	entries[count-1] = internalEntry{
		key:   []byte{},
		child: page.LeafLogChildRef(emptyTrailing),
	}

	// Reserve page 0 so rootID != 0 (0 denotes an empty/cold-build tree).
	if _, err := alloc.Alloc(0); err != nil {
		t.Fatal(err)
	}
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
	for _, e := range entries {
		if err := b.AddInternalChildRef(e.key, e.child); err != nil {
			t.Fatalf("AddInternalChildRef: %v", err)
		}
	}
	b.FinishNoNode()

	// Verify the corrupted 137-entry page is detected across restart blocks.
	rootImg, err := p.Get(rootID)
	if err != nil {
		t.Fatal(err)
	}
	hasEmpty, err := node.NewNode(rootImg).HasEmptyNonFirstInternalKey()
	if err != nil || !hasEmpty {
		t.Fatalf("HasEmptyNonFirstInternalKey=(%v, %v) want (true, nil)", hasEmpty, err)
	}

	// First apply targeting after the last real key must fall back and heal.
	wb := batch.New(nil, 1024)
	defer wb.Close()
	if err := wb.Set([]byte("z999"), []byte("new")); err != nil {
		t.Fatal(err)
	}
	res, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{
		SpanNativeApply:       true,
		CollectOldPointerRefs: true,
	})
	if err != nil {
		t.Fatalf("ApplyWithOptions failed: %v", err)
	}
	if res.SpanNativeUsed {
		t.Fatalf("expected span-native fallback on 137-entry corrupted leaf-log root")
	}
	retiredCount := 0
	for _, ptr := range res.RetiredOuterLeafPtrs() {
		if ptr == emptyTrailing {
			retiredCount++
		}
	}
	if retiredCount != 1 {
		t.Fatalf("emptyTrailing retired count=%d want 1", retiredCount)
	}

	// Repaired root must report no empty non-first internal keys.
	healedImg, err := p.Get(res.RootID)
	if err != nil {
		t.Fatal(err)
	}
	hasEmpty, err = node.NewNode(healedImg).HasEmptyNonFirstInternalKey()
	if err != nil || hasEmpty {
		t.Fatalf("healed HasEmptyNonFirstInternalKey=(%v, %v) want (false, nil)", hasEmpty, err)
	}

	// Follow-up apply must succeed using span-native.
	wb2 := batch.New(nil, 1024)
	defer wb2.Close()
	if err := wb2.Set([]byte("z998"), []byte("new2")); err != nil {
		t.Fatal(err)
	}
	res2, err := z.ApplyWithOptions(res.RootID, wb2, ApplyOptions{SpanNativeApply: true})
	if err != nil {
		t.Fatalf("follow-up ApplyWithOptions failed: %v", err)
	}
	if !res2.SpanNativeUsed {
		t.Fatalf("expected follow-up apply on healed 137-entry root to use span-native (reason=%q)", res2.SpanNativeFallbackReason)
	}
}

func TestLazyEmptyInternalKeyDetection_MutatesEarlierChildAndRollsBackPrepare(t *testing.T) {
	newFixture := func(t *testing.T) (*pager.Pager, *Zipper, *serialBatchSpyStore, uint64, page.LeafLogPtr) {
		t.Helper()
		dir := t.TempDir()
		p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
		store := newSerialBatchSpyStore()
		alloc := &MockAllocator{p: p}
		z := New(p, alloc)
		z.SetOuterLeavesInValueLog(true)
		z.SetLeafPageLog(store)
		z.SetLeafPageReader(store)
		z.SetIndexInternalPrefixCompression(true, true)

		appendLeaf := func(kvs [][2]string) page.LeafLogPtr {
			buf := make([]byte, page.PageSize)
			b := z.newLeafBuilder(buf, nil)
			b.SetPageID(0)
			for _, kv := range kvs {
				if err := b.AddLeafEntry([]byte(kv[0]), []byte(kv[1]), node.FlagInline, page.ValuePtr{}); err != nil {
					t.Fatal(err)
				}
			}
			b.FinishNoNode()
			ptr, err := store.AppendLeafPage(buf)
			if err != nil {
				t.Fatal(err)
			}
			return ptr
		}

		leaf0 := appendLeaf([][2]string{{"a1", "v1"}, {"a2", "v2"}})
		leaf1 := appendLeaf([][2]string{{"b1", "vb1"}, {"b2", "vb2"}})
		leaf2Empty := appendLeaf(nil)

		if _, err := alloc.Alloc(0); err != nil {
			t.Fatal(err)
		}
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
		for _, e := range []internalEntry{
			{key: []byte{}, child: page.LeafLogChildRef(leaf0)},
			{key: []byte("b1"), child: page.LeafLogChildRef(leaf1)},
			{key: []byte{}, child: page.LeafLogChildRef(leaf2Empty)},
		} {
			if err := b.AddInternalChildRef(e.key, e.child); err != nil {
				t.Fatal(err)
			}
		}
		b.FinishNoNode()
		return p, z, store, rootID, leaf2Empty
	}

	readAll := func(t *testing.T, p *pager.Pager, store *serialBatchSpyStore, rootID uint64) [][2]string {
		t.Helper()
		img, err := p.Get(rootID)
		if err != nil {
			t.Fatal(err)
		}
		rn := node.NewNode(img)
		if ok, err := rn.HasEmptyNonFirstInternalKey(); err != nil || ok {
			t.Fatalf("healed root HasEmptyNonFirstInternalKey=(%v, %v) want (false, nil)", ok, err)
		}
		var out [][2]string
		for i := uint16(0); i < rn.Count(); i++ {
			_, cr, err := rn.GetInternalEntryRefView(i)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := store.Read(cr.Log.ValuePtr())
			if err != nil {
				t.Fatal(err)
			}
			ln := node.NewNode(raw)
			for j := uint16(0); j < ln.Count(); j++ {
				k, v, _, _, _, err := ln.GetLeafEntryViewWithRevision(j)
				if err != nil {
					t.Fatal(err)
				}
				out = append(out, [2]string{string(k), string(v)})
			}
		}
		return out
	}

	t.Run("serial_retry_after_child0_mutation", func(t *testing.T) {
		p, z, store, rootID, leaf2Empty := newFixture(t)
		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.Set([]byte("a1"), []byte("v1-new")); err != nil {
			t.Fatal(err)
		}
		if err := wb.Set([]byte("m1"), []byte("vm1")); err != nil {
			t.Fatal(err)
		}
		res, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{
			SpanNativeApply:       true,
			CollectOldPointerRefs: true,
		})
		if err != nil {
			t.Fatalf("ApplyWithOptions: %v", err)
		}
		if res.SpanNativeUsed {
			t.Fatalf("expected span-native fallback on malformed root")
		}
		emptyCount := 0
		for _, ptr := range res.RetiredOuterLeafPtrs() {
			if ptr == leaf2Empty {
				emptyCount++
			}
		}
		if emptyCount != 1 {
			t.Fatalf("leaf2Empty retired count=%d want 1", emptyCount)
		}
		got := readAll(t, p, store, res.RootID)
		want := [][2]string{{"a1", "v1-new"}, {"a2", "v2"}, {"b1", "vb1"}, {"b2", "vb2"}, {"m1", "vm1"}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("scan=%v want %v", got, want)
		}
		img, err := p.Get(res.RootID)
		if err != nil {
			t.Fatal(err)
		}
		wantDelta := int64(node.NewNode(img).Count()) - 3
		deltas := make(map[uint32]int64)
		ok, err := z.RawLeafReferenceDelta(&res, rootID, res.RootID, func(id uint32, d int64) error {
			deltas[id] += d
			return nil
		})
		if err != nil || !ok || deltas[leaf2Empty.ValueLogFileID()] != wantDelta {
			t.Fatalf("RawLeafReferenceDelta ok=%v err=%v deltas=%v want %d", ok, err, deltas, wantDelta)
		}
	})

	t.Run("prepare_rollback_after_child0_span", func(t *testing.T) {
		_, z, _, rootID, _ := newFixture(t)
		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.Set([]byte("a1"), []byte("v1-new")); err != nil {
			t.Fatal(err)
		}
		if err := wb.Set([]byte("m1"), []byte("vm1")); err != nil {
			t.Fatal(err)
		}
		prepared, err := z.PrepareReadOnly(rootID, wb, ReadOnlyPrepareOptions{})
		if err != nil {
			t.Fatalf("PrepareReadOnly: %v", err)
		}
		if prepared.ExactLeafSpans {
			t.Fatalf("expected ExactLeafSpans=false after rollback normalization")
		}
		if len(prepared.LeafSpans) != 2 {
			t.Fatalf("LeafSpans len=%d want 2 (spans=%+v)", len(prepared.LeafSpans), prepared.LeafSpans)
		}
		if prepared.LeafSpans[0].PointOpStart != 0 || prepared.LeafSpans[0].PointOpEnd != 1 ||
			prepared.LeafSpans[1].PointOpStart != 1 || prepared.LeafSpans[1].PointOpEnd != 2 {
			t.Fatalf("unexpected rolled-back span op ranges: %+v", prepared.LeafSpans)
		}
	})

	t.Run("prepare_streaming_callback_normalizes_eagerly", func(t *testing.T) {
		_, z, _, rootID, _ := newFixture(t)
		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.Set([]byte("a1"), []byte("v1-new")); err != nil {
			t.Fatal(err)
		}
		if err := wb.Set([]byte("m1"), []byte("vm1")); err != nil {
			t.Fatal(err)
		}
		var streamed []ReadOnlyLeafSpan
		prepared, err := z.PrepareReadOnly(rootID, wb, ReadOnlyPrepareOptions{
			DiscardLeafSpans: true,
			LeafSpanCallback: func(s ReadOnlyLeafSpan) {
				streamed = append(streamed, s)
			},
		})
		if err != nil {
			t.Fatalf("PrepareReadOnly(streaming): %v", err)
		}
		if prepared.ExactLeafSpans {
			t.Fatalf("expected ExactLeafSpans=false")
		}
		if len(streamed) != 2 {
			t.Fatalf("streamed len=%d want 2 (spans=%+v)", len(streamed), streamed)
		}
	})

	t.Run("maintenance_children_loop_repairs_empty_key", func(t *testing.T) {
		p, z, store, rootID, _ := newFixture(t)
		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.Delete([]byte("a2")); err != nil {
			t.Fatal(err)
		}
		if err := wb.Set([]byte("m1"), []byte("vm1")); err != nil {
			t.Fatal(err)
		}
		newRoot, _, _, err := z.Apply(rootID, wb)
		if err != nil {
			t.Fatalf("Apply(maintenance): %v", err)
		}
		got := readAll(t, p, store, newRoot)
		want := [][2]string{{"a1", "v1"}, {"b1", "vb1"}, {"b2", "vb2"}, {"m1", "vm1"}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("scan=%v want %v", got, want)
		}
	})

	t.Run("direct_apply_serial_retry_after_child0_mutation", func(t *testing.T) {
		p, z, store, rootID, _ := newFixture(t)
		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.Set([]byte("a1"), []byte("v1-direct")); err != nil {
			t.Fatal(err)
		}
		if err := wb.Set([]byte("m1"), []byte("vm1")); err != nil {
			t.Fatal(err)
		}
		newRoot, _, _, err := z.Apply(rootID, wb)
		if err != nil {
			t.Fatalf("Apply(direct): %v", err)
		}
		got := readAll(t, p, store, newRoot)
		want := [][2]string{{"a1", "v1-direct"}, {"a2", "v2"}, {"b1", "vb1"}, {"b2", "vb2"}, {"m1", "vm1"}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("scan=%v want %v", got, want)
		}
	})

	t.Run("retry_reclaims_abandoned_pages", func(t *testing.T) {
		for _, useWithOptions := range []bool{false, true} {
			name := "apply"
			if useWithOptions {
				name = "apply_with_options"
			}
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
				if err != nil {
					t.Fatal(err)
				}
				defer p.Close()
				baseAlloc := &MockAllocator{p: p}
				var allocated []uint64
				alloc := &trackingAllocator{inner: baseAlloc, onAlloc: func(id uint64) { allocated = append(allocated, id) }}
				z := New(p, alloc)

				buildLeaf := func(kvs [][2]string) uint64 {
					id, err := baseAlloc.Alloc(0)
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

				if _, err := baseAlloc.Alloc(0); err != nil {
					t.Fatal(err)
				}
				leaf0 := buildLeaf([][2]string{{"a1", "v1"}, {"a2", "v2"}})
				leaf1 := buildLeaf([][2]string{{"b1", "vb1"}, {"b2", "vb2"}})
				leaf2Empty := buildLeaf(nil)
				rootID, err := baseAlloc.Alloc(0)
				if err != nil {
					t.Fatal(err)
				}
				rdata, err := p.GetForWrite(rootID)
				if err != nil {
					t.Fatal(err)
				}
				rb := z.newBuilderForType(rdata, page.PageTypeInternal, nil)
				rb.SetPageID(rootID)
				for _, e := range []internalEntry{
					{key: []byte{}, child: page.PageChildRef(leaf0)},
					{key: []byte("b1"), child: page.PageChildRef(leaf1)},
					{key: []byte{}, child: page.PageChildRef(leaf2Empty)},
				} {
					if err := rb.AddInternalChildRef(e.key, e.child); err != nil {
						t.Fatal(err)
					}
				}
				rb.FinishNoNode()

				wb := batch.New(nil, 1024)
				defer wb.Close()
				if err := wb.Set([]byte("a1"), []byte("v1-new")); err != nil {
					t.Fatal(err)
				}
				if err := wb.Set([]byte("m1"), []byte("vm1")); err != nil {
					t.Fatal(err)
				}
				var (
					newRoot uint64
					retired []uint64
				)
				if useWithOptions {
					res, err := z.ApplyWithOptions(rootID, wb, ApplyOptions{CollectOldPointerRefs: true})
					if err != nil {
						t.Fatalf("ApplyWithOptions: %v", err)
					}
					newRoot, retired = res.RootID, res.PendingRetiredPages
				} else {
					var err error
					newRoot, retired, _, err = z.Apply(rootID, wb)
					if err != nil {
						t.Fatalf("Apply: %v", err)
					}
				}
				reachable := make(map[uint64]bool)
				var walk func(uint64)
				walk = func(id uint64) {
					reachable[id] = true
					img, err := p.Get(id)
					if err != nil {
						t.Fatal(err)
					}
					n := node.NewNode(img)
					if n.Type() != page.PageTypeInternal {
						return
					}
					for i := uint16(0); i < n.Count(); i++ {
						_, cr, err := n.GetInternalEntryRefView(i)
						if err != nil {
							t.Fatal(err)
						}
						if cr.Kind == page.ChildRefPage {
							walk(cr.Page)
						}
					}
				}
				walk(newRoot)
				retiredSet := make(map[uint64]bool, len(retired))
				for _, id := range retired {
					retiredSet[id] = true
				}
				// Every allocated page (including those from the aborted first
				// attempt) must be either reachable from newRoot or reclaimed in retired.
				if len(allocated) == 0 {
					t.Fatal("expected allocations during apply")
				}
				for _, id := range allocated {
					if !reachable[id] && !retiredSet[id] {
						t.Fatalf("allocated page %d leaked (not reachable from newRoot=%d and not in retired=%v)", id, newRoot, retired)
					}
				}
			})
		}
	})

	t.Run("direct_apply_rejects_cycle_before_empty_separator", func(t *testing.T) {
		dir := t.TempDir()
		p, err := pager.Open(filepath.Join(dir, "index.db"), 65536)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		alloc := &MockAllocator{p: p}
		z := New(p, alloc)
		if _, err := alloc.Alloc(0); err != nil {
			t.Fatal(err)
		}
		leafID, err := alloc.Alloc(0)
		if err != nil {
			t.Fatal(err)
		}
		ldata, err := p.GetForWrite(leafID)
		if err != nil {
			t.Fatal(err)
		}
		lb := z.newLeafBuilder(ldata, nil)
		lb.SetPageID(leafID)
		if err := lb.AddLeafEntry([]byte("b"), []byte("1"), node.FlagInline, page.ValuePtr{}); err != nil {
			t.Fatal(err)
		}
		lb.FinishNoNode()

		rootID, err := alloc.Alloc(0)
		if err != nil {
			t.Fatal(err)
		}
		rdata, err := p.GetForWrite(rootID)
		if err != nil {
			t.Fatal(err)
		}
		rb := z.newBuilderForType(rdata, page.PageTypeInternal, nil)
		rb.SetPageID(rootID)
		for _, e := range []internalEntry{
			{key: []byte{}, child: page.PageChildRef(rootID)},
			{key: []byte("b"), child: page.PageChildRef(leafID)},
			{key: []byte{}, child: page.PageChildRef(rootID)},
		} {
			if err := rb.AddInternalChildRef(e.key, e.child); err != nil {
				t.Fatal(err)
			}
		}
		rb.FinishNoNode()

		wb := batch.New(nil, 1024)
		defer wb.Close()
		if err := wb.Set([]byte("a"), []byte("2")); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := z.Apply(rootID, wb); !errors.Is(err, ErrSpanNativeReducerValidation) {
			t.Fatalf("Apply err=%v want ErrSpanNativeReducerValidation", err)
		}
	})
}

type trackingAllocator struct {
	inner   PageAllocator
	onAlloc func(uint64)
}

func (a *trackingAllocator) Alloc(hint uint64) (uint64, error) {
	id, err := a.inner.Alloc(hint)
	if err == nil && a.onAlloc != nil {
		a.onAlloc(id)
	}
	return id, err
}
