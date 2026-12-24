package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

func TestCheckpointPrefix(t *testing.T) {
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

	if _, _, err := d.PublishOrderedRootGroupWithSystemBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
		mt, err := memtable.NewWithCapacityMode(64*1024, memtable.ModeHashSorted)
		if err != nil {
			return nil, err
		}
		mt.Set([]byte("collections/root/corrupt_sys_test/primary"), encodeCollectionRootDescriptorRootID(colLeafID))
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
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	full, err := d.FragmentationReport()
	if err != nil {
		t.Fatal(err)
	}
	n, err := strconv.ParseUint(full["treedb.collection_roots.pages"], 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	for _, size := range []uint64{0, 1, n * 3 * page.PageSize, n*3*page.PageSize + 1, 64 << 20} {
		m, stop, e := d.CheckpointSparseDecision(size)
		if e != nil || stop != (size != 0 && size <= n*3*page.PageSize) || (!stop && !reflect.DeepEqual(full, m)) || stop && m != nil {
			t.Fatalf("size=%d pages=%d stopped=%t err=%v", size, n, stop, e)
		}
	}
}

func TestCheckpointPrefix_DuplicatesCancelAndPageVisits(t *testing.T) {
	d := openFragmentationTriggerFixture(t)
	gen := d.idx.Load()
	p := gen.pager

	const numRoots = 16
	rootIDs := make([]uint64, numRoots)
	for i := 0; i < numRoots; i++ {
		id, err := gen.allocator.Alloc(0)
		if err != nil {
			t.Fatalf("alloc col leaf %d: %v", i, err)
		}
		buf, err := p.GetForWrite(id)
		if err != nil {
			t.Fatalf("get col leaf %d: %v", i, err)
		}
		cb := node.NewBuilder(buf, page.PageTypeLeaf)
		cb.SetPageID(id)
		if err := cb.AddLeafEntry([]byte(fmt.Sprintf("k%02d", i)), []byte("v"), node.FlagInline, page.ValuePtr{}); err != nil {
			t.Fatalf("add col leaf entry %d: %v", i, err)
		}
		cb.Finish()
		rootIDs[i] = id
	}

	if _, _, err := d.PublishOrderedRootGroupWithSystemBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
		mt, err := memtable.NewWithCapacityMode(64*1024, memtable.ModeHashSorted)
		if err != nil {
			return nil, err
		}
		for i, id := range rootIDs {
			mt.Set([]byte(fmt.Sprintf("collections/root/c%02d/primary", i)), encodeCollectionRootDescriptorRootID(id))
		}
		// Duplicate references to the first root must not count toward early-stop target.
		for i := 0; i < 8; i++ {
			mt.Set([]byte(fmt.Sprintf("collections/root/dup%02d/primary", i)), encodeCollectionRootDescriptorRootID(rootIDs[0]))
		}
		mt.Freeze()
		return mt.NewIterator(nil, nil), nil
	}); err != nil {
		t.Fatalf("PublishOrderedRootGroupWithSystemBuilder: %v", err)
	}

	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	full, err := d.FragmentationReport()
	if err != nil {
		t.Fatalf("FragmentationReport: %v", err)
	}
	uniquePages, err := strconv.ParseUint(full["treedb.collection_roots.pages"], 10, 64)
	if err != nil {
		t.Fatalf("parse unique pages: %v", err)
	}
	dupRefs, err := strconv.ParseUint(full["treedb.collection_roots.pages.duplicate_refs"], 10, 64)
	if err != nil {
		t.Fatalf("parse dup refs: %v", err)
	}
	if uniquePages < numRoots || dupRefs < 8 {
		t.Fatalf("unexpected counts unique=%d dup=%d", uniquePages, dupRefs)
	}

	// Equality stops early; +1 byte runs full report and matches FragmentationReport.
	for _, tc := range []struct {
		size     uint64
		wantStop bool
	}{
		{0, false},
		{uniquePages * 3 * page.PageSize, true},
		{uniquePages*3*page.PageSize + 1, false},
	} {
		got, stop, err := d.CheckpointSparseDecision(tc.size)
		if err != nil {
			t.Fatalf("CheckpointSparseDecision(%d): %v", tc.size, err)
		}
		if stop != tc.wantStop {
			t.Fatalf("size=%d stop=%t want=%t", tc.size, stop, tc.wantStop)
		}
		if stop && got != nil {
			t.Fatalf("size=%d expected nil map on dense stop, got %v", tc.size, got)
		}
		if !stop && !reflect.DeepEqual(full, got) {
			t.Fatalf("size=%d sparse report mismatch", tc.size)
		}
	}

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	// Cancellation must propagate without early-stop masking.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := collectionPrefix(canceledCtx, snap.idx, snap.state, snap.reader, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled collectionPrefix err=%v want context.Canceled", err)
	}

	// Verify exact dense vs sparse DATA page visit counts.
	var fullVisits, denseVisits, sparseVisits uint64
	if _, err := collectionPrefixObserved(context.Background(), snap.idx, snap.state, snap.reader, 0, func() { fullVisits++ }); err != nil {
		t.Fatalf("full walk: %v", err)
	}
	if _, err := collectionPrefixObserved(context.Background(), snap.idx, snap.state, snap.reader, 5, func() { denseVisits++ }); err != errDensePrefix {
		t.Fatalf("dense walk err=%v want errDensePrefix", err)
	}
	if _, err := collectionPrefixObserved(context.Background(), snap.idx, snap.state, snap.reader, uniquePages+1, func() { sparseVisits++ }); err != nil {
		t.Fatalf("sparse walk: %v", err)
	}
	t.Logf("DATA page visits: full=%d dense(target=5)=%d sparse(target=%d)=%d dup_refs=%d",
		fullVisits, denseVisits, uniquePages+1, sparseVisits, dupRefs)
	if fullVisits != uniquePages || denseVisits != 5 || sparseVisits != uniquePages {
		t.Fatalf("unexpected visit counts: full=%d dense=%d sparse=%d unique=%d",
			fullVisits, denseVisits, sparseVisits, uniquePages)
	}
}
