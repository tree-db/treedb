package db

import (
	"bytes"
	"fmt"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

func TestPrefixBadSuffix09(t *testing.T) {
	d := openFragmentationTriggerFixture(t)
	gen := d.idx.Load()
	p := gen.pager

	colLeafID, err := gen.allocator.Alloc(0)
	if err != nil {
		t.Fatalf("alloc col leaf: %v", err)
	}
	colLeafBuf, err := p.GetForWrite(colLeafID)
	if err != nil {
		t.Fatalf("get col leaf: %v", err)
	}
	cb := node.NewBuilder(colLeafBuf, page.PageTypeLeaf)
	cb.SetPageID(colLeafID)
	if err := cb.AddLeafEntry([]byte("k1"), []byte("v1"), node.FlagInline, page.ValuePtr{}); err != nil {
		t.Fatalf("add col leaf entry: %v", err)
	}
	cb.Finish()
	badID, err := gen.allocator.Alloc(0)
	if err != nil {
		t.Fatal(err)
	}
	buf, err := p.GetForWrite(badID)
	if err != nil {
		t.Fatal(err)
	}
	b := node.NewBuilder(buf, page.PageTypeLeaf)
	b.SetPageID(badID)
	if err := b.AddLeafEntry([]byte("x"), []byte("y"), node.FlagInline, page.ValuePtr{}); err != nil {
		t.Fatal(err)
	}
	b.Finish()

	if _, _, err := d.PublishOrderedRootGroupWithSystemBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
		mt, err := memtable.NewWithCapacityMode(64*1024, memtable.ModeHashSorted)
		if err != nil {
			return nil, err
		}
		mt.Set([]byte("collections/root/corrupt_sys_test/primary"), encodeCollectionRootDescriptorRootID(colLeafID))
		mt.Set([]byte("collections/root/other/primary"), encodeCollectionRootDescriptorRootID(colLeafID))
		mt.Set([]byte("collections/root/zzz/primary"), encodeCollectionRootDescriptorRootID(badID))
		filler := bytes.Repeat([]byte("X"), 500)
		for i := 0; i < 32; i++ {
			mt.Set([]byte(fmt.Sprintf("collections/zzzz/%03d", i)), filler)
		}
		for i := 0; i < 32; i++ {
			mt.Set([]byte(fmt.Sprintf("zzz/non_descriptor/%03d", i)), filler)
		}
		mt.Freeze()
		return mt.NewIterator(nil, nil), nil
	}); err != nil {
		t.Fatalf("PublishOrderedRootGroupWithSystemBuilder: %v", err)
	}
	buf, err = p.GetForWrite(badID)
	if err != nil {
		t.Fatal(err)
	}
	bad := node.NewNode(buf)
	bad.SetType(page.PageType(0xff))
	bad.UpdateChecksum()
	full, err := d.FragmentationReport()
	if err != nil {
		t.Fatal(err)
	}

	if full["treedb.collection_roots.error"] == "" {
		t.Fatal("missing bad suffix", full)
	}
	for _, size := range []uint64{12288, 12289, 24576, 24577} {
		m, stop, e := d.CheckpointSparseDecision(size)
		if e != nil || stop != (size <= 24576) || (!stop && m["treedb.collection_roots.error"] == "") {
			t.Fatal(size, stop, e, m)
		}
	}
}
