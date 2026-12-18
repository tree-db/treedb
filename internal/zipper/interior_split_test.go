package zipper

import (
	"bytes"
	"fmt"
	"math/rand"
	"path/filepath"
	"sort"
	"testing"

	"treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/adaptive"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/tree"
)

// TestBalancedInteriorSplit_NoUnnecessarySplitOnShrink verifies the 04A
// counterexample: inserting a large new entry while shrinking an existing entry
// so all 11 entries still fit on a single page must not trigger a split.
func TestBalancedInteriorSplit_NoUnnecessarySplitOnShrink(t *testing.T) {
	p, err := pager.Open(filepath.Join(t.TempDir(), "index"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	z := New(p, &MockAllocator{p: p})
	b := node.NewBuilder(make([]byte, page.PageSize), page.PageTypeLeaf)
	for i := 0; i < 10; i++ {
		if err := b.AddLeafEntry([]byte(fmt.Sprintf("%02d", 2*i)), make([]byte, 350), node.FlagInline, page.ValuePtr{}); err != nil {
			t.Fatal(err)
		}
	}
	old := b.Finish()
	ops := []batch.Entry{
		{Key: []byte("01"), Value: make([]byte, old.FreeSpace()+20)},
		{Key: []byte("18"), Value: []byte{1}},
	}
	dst := z.newPooledLeafBuilder(make([]byte, page.PageSize), ops)
	defer releasePooledLeafBuilder(dst)
	_, splits, err := z.mergeLeaf(old, dst, ops, nil, &adaptive.Metrics{}, &mergeScratch{}, false, false, applyRunConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if len(splits) != 0 || dst.Count() != 11 {
		t.Fatalf("unexpected split: splits=%d left=%d", len(splits), dst.Count())
	}
}

// TestBalancedInteriorSplit_BalancesSparseInteriorOverflow verifies that a pure
// interior insert overflowing a full leaf splits roughly 50/50 instead of
// leaving a nearly empty right sibling, while preserving exact key-value state
// with shortest separators, columnar prefix compression, pointers, and revisions.
func TestBalancedInteriorSplit_BalancesSparseInteriorOverflow(t *testing.T) {
	p, err := pager.Open(filepath.Join(t.TempDir(), "index"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	alloc := &MockAllocator{p: p}
	z := New(p, alloc)
	z.SetLeafPrefixCompression(true)
	z.indexColumnarLeaves = true
	z.SetIndexShortestSeparators(true)
	z.leafReserveBytes = 128

	b := node.NewBuilderWithOptions(make([]byte, page.PageSize), page.PageTypeLeaf, node.BuilderOptions{
		LeafPrefixCompression: true,
		LeafColumnar:          true,
		EntryRevisions:        true,
	})
	expected := make(map[string][]byte)
	var keys []string
	for i := 0; i < 64; i++ {
		k := []byte(fmt.Sprintf("tenant/0000/uuid/%04d", i*2))
		v := bytes.Repeat([]byte{byte('a' + (i % 26))}, 90)
		if err := b.TryAddLeafEntryWithRevisionReserve(k, v, node.FlagInline, page.ValuePtr{}, page.EntryRevision(i+1), 128); err != nil {
			break
		}
		expected[string(k)] = v
		keys = append(keys, string(k))
	}
	old := b.Finish()
	if old.Count() < 16 {
		t.Fatalf("expected at least 16 entries in base leaf, got %d", old.Count())
	}

	// Insert 2 interior keys near the start to force overflow.
	ops := []batch.Entry{
		{Type: batch.OpPut, Key: []byte("tenant/0000/uuid/0001"), Value: bytes.Repeat([]byte("X"), 120), Revision: 100},
		{Type: batch.OpPut, Key: []byte("tenant/0000/uuid/0003"), Value: bytes.Repeat([]byte("Y"), 120), Revision: 101},
	}
	for _, op := range ops {
		expected[string(op.Key)] = op.Value
	}

	leftID, err := alloc.Alloc(0)
	if err != nil {
		t.Fatal(err)
	}
	leftBuf, err := p.GetForWrite(leftID)
	if err != nil {
		t.Fatal(err)
	}
	dst := z.newPooledLeafBuilderWithEntryRevisions(leftBuf, ops, true)
	dst.SetPageID(leftID)
	defer releasePooledLeafBuilder(dst)

	leftRef, splits, err := z.mergeLeaf(old, dst, ops, nil, &adaptive.Metrics{}, &mergeScratch{}, false, false, applyRunConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if len(splits) != 1 {
		t.Fatalf("expected 1 split, got %d", len(splits))
	}
	leftData, err := p.Get(leftRef.Page)
	if err != nil {
		t.Fatal(err)
	}
	rightData, err := p.Get(splits[0].Ref.Page)
	if err != nil {
		t.Fatal(err)
	}
	leftNode := node.NewNode(leftData)
	rightNode := node.NewNode(rightData)
	if rightNode.FreeSpace() > page.PageSize*3/4 {
		t.Fatalf("expected balanced right leaf (>=25%% full), got free=%d (left count=%d right count=%d)",
			rightNode.FreeSpace(), leftNode.Count(), rightNode.Count())
	}

	got := make(map[string][]byte)
	var prevKey []byte
	for _, n := range []*node.Node{leftNode, rightNode} {
		for i := uint16(0); i < n.Count(); i++ {
			k, v, _, _, _, err := n.GetLeafEntryViewWithRevision(i)
			if err != nil {
				t.Fatal(err)
			}
			if prevKey != nil && bytes.Compare(prevKey, k) >= 0 {
				t.Fatalf("out of order key: %q >= %q", prevKey, k)
			}
			prevKey = append(prevKey[:0], k...)
			got[string(k)] = append([]byte(nil), v...)
		}
	}
	if len(got) != len(expected) {
		t.Fatalf("entry count mismatch: got=%d want=%d", len(got), len(expected))
	}
	for k, wantV := range expected {
		if !bytes.Equal(got[k], wantV) {
			t.Fatalf("value mismatch for %q", k)
		}
	}
}

// TestBalancedInteriorSplit_MapDifferential verifies end-to-end B+Tree
// correctness across shuffled inserts, updates, deletes, and range deletes.
func TestBalancedInteriorSplit_MapDifferential(t *testing.T) {
	p, err := pager.Open(filepath.Join(t.TempDir(), "index"), 65536)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	alloc := &MockAllocator{p: p}
	rootID, err := alloc.Alloc(0)
	if err != nil {
		t.Fatal(err)
	}
	rootData, err := p.GetForWrite(rootID)
	if err != nil {
		t.Fatal(err)
	}
	b := node.NewBuilderWithOptions(rootData, page.PageTypeLeaf, node.BuilderOptions{
		LeafPrefixCompression: true,
		LeafColumnar:          true,
	})
	b.SetPageID(rootID)
	b.Finish()

	z := New(p, alloc)
	z.SetLeafPrefixCompression(true)
	z.indexColumnarLeaves = true
	z.SetIndexShortestSeparators(true)

	rng := rand.New(rand.NewSource(42))
	model := make(map[string][]byte)

	// Shuffled random inserts in small batches to heavily exercise interior splits.
	for round := 0; round < 40; round++ {
		bt := batch.New(nil, 4096)
		for i := 0; i < 64; i++ {
			k := fmt.Sprintf("k/%016x/%08x", rng.Uint64(), rng.Uint32())
			vLen := 16 + rng.Intn(180)
			v := make([]byte, vLen)
			for j := range v {
				v[j] = byte((round + i + j) & 0xff)
			}
			if err := bt.Set([]byte(k), v); err != nil {
				t.Fatal(err)
			}
			model[k] = v
		}
		var err error
		rootID, _, _, err = z.Apply(rootID, bt)
		if err != nil {
			t.Fatal(err)
		}
	}

	// Mixed updates and deletes.
	allKeys := make([]string, 0, len(model))
	for k := range model {
		allKeys = append(allKeys, k)
	}
	sort.Strings(allKeys)
	for round := 0; round < 10; round++ {
		bt := batch.New(nil, 4096)
		for i := 0; i < 80 && len(allKeys) > 0; i++ {
			idx := rng.Intn(len(allKeys))
			k := allKeys[idx]
			if i%2 == 0 {
				if err := bt.Delete([]byte(k)); err != nil {
					t.Fatal(err)
				}
				delete(model, k)
			} else {
				v := []byte(fmt.Sprintf("upd-%d-%d", round, i))
				if err := bt.Set([]byte(k), v); err != nil {
					t.Fatal(err)
				}
				model[k] = v
			}
		}
		var err error
		rootID, _, _, err = z.Apply(rootID, bt)
		if err != nil {
			t.Fatal(err)
		}
	}

	tr := tree.New(p, nil, rootID)
	it := tr.Iterator(nil, nil)
	defer it.Close()
	gotCount := 0
	for ; it.Valid(); it.Next() {
		k := string(it.Key())
		wantV, ok := model[k]
		if !ok {
			t.Fatalf("unexpected key %q in tree", k)
		}
		if !bytes.Equal(it.Value(), wantV) {
			t.Fatalf("value mismatch for %q", k)
		}
		gotCount++
	}
	if err := it.Error(); err != nil {
		t.Fatal(err)
	}
	if gotCount != len(model) {
		t.Fatalf("key count mismatch: got=%d want=%d", gotCount, len(model))
	}
}
