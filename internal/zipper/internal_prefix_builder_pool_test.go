package zipper

import (
	"bytes"
	"encoding/binary"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/tree"
)

type failAfterNAlloc struct {
	inner     *MockAllocator
	remaining int
}

func (a *failAfterNAlloc) Alloc(hint uint64) (uint64, error) {
	if a.remaining <= 0 {
		return 0, errors.New("injected alloc failure")
	}
	a.remaining--
	return a.inner.Alloc(hint)
}

func TestZipperInternalPrefixPooledBuilderSplitsAndDeletes(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer func() { _ = p.Close() }()

	rootID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("Alloc root: %v", err)
	}
	rootBuf, err := p.GetForWrite(rootID)
	if err != nil {
		t.Fatalf("GetForWrite root: %v", err)
	}
	initLeaf := node.NewBuilderWithOptions(rootBuf, page.PageTypeLeaf, node.BuilderOptions{
		LeafPrefixCompression: true,
	})
	initLeaf.SetPageID(rootID)
	initLeaf.Finish()

	alloc := &MockAllocator{p: p}
	z := New(p, alloc)
	z.SetLeafPrefixCompression(true)
	z.SetIndexInternalPrefixCompression(true, true)

	// Insert enough keys across multiple batches to trigger leaf splits,
	// internal splits (createNewSplitInternal), and multi-level root splits.
	const totalKeys = 6000
	val := bytes.Repeat([]byte("v"), 64)
	const batchSize = 500
	for start := 0; start < totalKeys; start += batchSize {
		b := batch.AcquireRetainingLargeEntries(panicValueReader{}, page.DefaultInlineThreshold)
		for i := start; i < start+batchSize; i++ {
			var k [24]byte
			copy(k[:16], "shared/prefix//:")
			binary.BigEndian.PutUint64(k[16:], uint64(i))
			if err := b.Set(k[:], val); err != nil {
				_ = b.Close()
				t.Fatalf("Set(%d): %v", i, err)
			}
		}
		var retired []uint64
		rootID, retired, _, err = z.Apply(rootID, b)
		_ = b.Close()
		if err != nil {
			t.Fatalf("Apply insert [%d,%d): %v", start, start+batchSize, err)
		}
		_ = retired
	}

	// Verify all keys decode accurately after internal-prefix builder reuse.
	tr := tree.New(p, panicValueReader{}, rootID)
	for i := 0; i < totalKeys; i += 7 {
		var k [24]byte
		copy(k[:16], "shared/prefix//:")
		binary.BigEndian.PutUint64(k[16:], uint64(i))
		got, err := tr.Get(k[:])
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		if !bytes.Equal(got, val) {
			t.Fatalf("Get(%d) mismatch: len=%d want %d", i, len(got), len(val))
		}
	}

	// Delete most keys to trigger internal coalesce/rebalance paths
	// (buildMergedInternal and rebalanceInternals).
	delBatch := batch.AcquireRetainingLargeEntries(panicValueReader{}, page.DefaultInlineThreshold)
	for i := 0; i < totalKeys; i++ {
		if i%10 == 0 {
			continue
		}
		var k [24]byte
		copy(k[:16], "shared/prefix//:")
		binary.BigEndian.PutUint64(k[16:], uint64(i))
		if err := delBatch.Delete(k[:]); err != nil {
			_ = delBatch.Close()
			t.Fatalf("Delete(%d): %v", i, err)
		}
	}
	rootID, _, _, err = z.Apply(rootID, delBatch)
	_ = delBatch.Close()
	if err != nil {
		t.Fatalf("Apply deletes: %v", err)
	}

	tr = tree.New(p, panicValueReader{}, rootID)
	for i := 0; i < totalKeys; i++ {
		var k [24]byte
		copy(k[:16], "shared/prefix//:")
		binary.BigEndian.PutUint64(k[16:], uint64(i))
		got, err := tr.Get(k[:])
		if i%10 == 0 {
			if err != nil || !bytes.Equal(got, val) {
				t.Fatalf("surviving key %d: err=%v len=%d", i, err, len(got))
			}
		} else if err == nil {
			t.Fatalf("deleted key %d still present", i)
		}
	}

	// Exercise error exit path during split allocation (must cleanly release pooled builders).
	failZ := z.CloneWithAllocator(&failAfterNAlloc{inner: alloc, remaining: 2})
	errBatch := batch.Acquire(panicValueReader{}, page.DefaultInlineThreshold)
	for i := 0; i < 400; i++ {
		var k [24]byte
		copy(k[:16], "err/path/split/:")
		binary.BigEndian.PutUint64(k[16:], uint64(i))
		if err := errBatch.Set(k[:], val); err != nil {
			_ = errBatch.Close()
			t.Fatalf("errBatch.Set(%d): %v", i, err)
		}
	}
	if _, _, _, applyErr := failZ.Apply(rootID, errBatch); applyErr == nil {
		_ = errBatch.Close()
		t.Fatalf("expected injected allocator error during Apply")
	}
	_ = errBatch.Close()

	// Concurrent verification that pooled builders remain uncorrupted after error return.
	var wg sync.WaitGroup
	wg.Add(4)
	for g := 0; g < 4; g++ {
		go func(id int) {
			defer wg.Done()
			buf := make([]byte, page.PageSize)
			b := z.newPooledBuilderForType(buf, page.PageTypeInternal, nil)
			defer releasePooledBuilder(b)
			b.SetPageID(uint64(1000 + id))
			for j := 0; j < 32; j++ {
				var k [16]byte
				binary.BigEndian.PutUint64(k[:8], uint64(id))
				binary.BigEndian.PutUint64(k[8:], uint64(j))
				if err := b.AddInternalChildRef(k[:], page.PageChildRef(uint64(10+j))); err != nil {
					t.Errorf("AddInternalChildRef: %v", err)
					return
				}
			}
			n := b.Finish()
			if n.Count() != 32 {
				t.Errorf("count=%d want 32", n.Count())
			}
		}(g)
	}
	wg.Wait()
}
