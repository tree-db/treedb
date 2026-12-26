package tree_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
)

func buildGroupedValueLogScanTree(tb testing.TB, codec valuelog.BlockCodec, numFrames, kPerFrame, valSize int) (*tree.Tree, [][]byte, func()) {
	tb.Helper()
	dir := tb.TempDir()
	vlogDir := filepath.Join(dir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		tb.Fatalf("MkdirAll: %v", err)
	}
	fileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		tb.Fatalf("EncodeFileID: %v", err)
	}
	segPath := valuelog.SegmentPath(vlogDir, fileID)
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		tb.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(codec, true)

	totalKeys := numFrames * kPerFrame
	ptrs := make([]page.ValuePtr, 0, totalKeys)
	keys := make([][]byte, 0, totalKeys)

	recs := make([]valuelog.Record, kPerFrame)
	dstPtrs := make([]page.ValuePtr, kPerFrame)
	var rid uint64 = 1
	for f := 0; f < numFrames; f++ {
		for j := 0; j < kPerFrame; j++ {
			idx := f*kPerFrame + j
			val := make([]byte, valSize)
			// Compressible but unique payload per key.
			prefix := fmt.Sprintf("rec-%06d-frame-%04d-slot-%02d|", idx, f, j)
			for off := 0; off < len(val); {
				n := copy(val[off:], prefix)
				off += n
			}
			recs[j] = valuelog.Record{RID: rid, Value: val}
			rid++
		}
		written, _, err := w.AppendFrameWithStatsInto(0, nil, recs, dstPtrs)
		if err != nil {
			_ = w.Close()
			tb.Fatalf("AppendFrameWithStatsInto: %v", err)
		}
		for j := 0; j < kPerFrame; j++ {
			idx := f*kPerFrame + j
			k := make([]byte, 8)
			binary.BigEndian.PutUint64(k, uint64(idx))
			keys = append(keys, k)
			ptrs = append(ptrs, written[j])
		}
	}
	if err := w.Close(); err != nil {
		tb.Fatalf("writer Close: %v", err)
	}

	mgr, err := valuelog.NewManager(vlogDir)
	if err != nil {
		tb.Fatalf("NewManager: %v", err)
	}
	// Small groupedFrameCache budget (128 KiB) vs 2 MiB working set so rotating
	// SCAN 50 misses cache and exercises both decodeScratch and prefetchValsArena.
	mgr.SetGroupedFrameCacheMaxBytes(128 << 10)
	set := mgr.CurrentSetNoRefresh()

	idxPath := filepath.Join(dir, "index.db")
	p, err := pager.Open(idxPath, 64<<10)
	if err != nil {
		mgr.Release(set)
		_ = mgr.Close()
		tb.Fatalf("pager.Open: %v", err)
	}

	// Build a 2-level B+Tree (root internal + leaf pages) storing all pointer entries.
	const keysPerLeaf = 64
	numLeaves := (totalKeys + keysPerLeaf - 1) / keysPerLeaf
	firstLeafID, err := p.Alloc(numLeaves + 1)
	if err != nil {
		_ = p.Close()
		mgr.Release(set)
		_ = mgr.Close()
		tb.Fatalf("pager.Alloc: %v", err)
	}
	rootID := firstLeafID + uint64(numLeaves)

	sepKeys := make([][]byte, numLeaves)
	for li := 0; li < numLeaves; li++ {
		leafID := firstLeafID + uint64(li)
		buf, err := p.GetForWrite(leafID)
		if err != nil {
			_ = p.Close()
			mgr.Release(set)
			_ = mgr.Close()
			tb.Fatalf("GetForWrite leaf %d: %v", leafID, err)
		}
		b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, node.BuilderOptions{
			LeafColumnar:          true,
			LeafPrefixCompression: true,
		})
		b.SetPageID(leafID)
		start := li * keysPerLeaf
		end := start + keysPerLeaf
		if end > totalKeys {
			end = totalKeys
		}
		sepKeys[li] = keys[start]
		for i := start; i < end; i++ {
			if err := b.AddLeafEntry(keys[i], nil, node.FlagPointer, ptrs[i]); err != nil {
				_ = p.Close()
				mgr.Release(set)
				_ = mgr.Close()
				tb.Fatalf("AddLeafEntry(%d): %v", i, err)
			}
		}
		b.Finish()
	}

	rootBuf, err := p.GetForWrite(rootID)
	if err != nil {
		_ = p.Close()
		mgr.Release(set)
		_ = mgr.Close()
		tb.Fatalf("GetForWrite root: %v", err)
	}
	rb := node.NewBuilder(rootBuf, page.PageTypeInternal)
	rb.SetPageID(rootID)
	for li := 0; li < numLeaves; li++ {
		if err := rb.AddInternalChild(sepKeys[li], firstLeafID+uint64(li)); err != nil {
			_ = p.Close()
			mgr.Release(set)
			_ = mgr.Close()
			tb.Fatalf("AddInternalChild(%d): %v", li, err)
		}
	}
	rb.Finish()

	tr := tree.New(p, set, rootID)
	cleanup := func() {
		mgr.Release(set)
		_ = mgr.Close()
		_ = p.Close()
	}
	return tr, keys, cleanup
}

type borrowedViewBatchReader struct {
	vals       map[page.ValuePtr][]byte
	returnView bool
}

func (r *borrowedViewBatchReader) Read(ptr page.ValuePtr) ([]byte, error) {
	return r.ReadUnsafe(ptr)
}

func (r *borrowedViewBatchReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	v, ok := r.vals[ptr]
	if !ok {
		return nil, fmt.Errorf("missing ptr %v", ptr)
	}
	return v, nil
}

func (r *borrowedViewBatchReader) ReadUnsafeAppendBatch(ptrs []page.ValuePtr, dst [][]byte) ([][]byte, error) {
	if cap(dst) < len(ptrs) {
		dst = make([][]byte, len(ptrs))
	} else {
		dst = dst[:len(ptrs)]
	}
	for i, ptr := range ptrs {
		v, ok := r.vals[ptr]
		if !ok {
			return nil, fmt.Errorf("missing ptr %v", ptr)
		}
		if r.returnView {
			// Return a direct borrowed view into immutable backing storage.
			dst[i] = v
		} else {
			dst[i] = append(dst[i][:0], v...)
		}
	}
	return dst, nil
}

func TestIteratorPrefetchArena_DisjointAndNeverMutatesBorrowedView(t *testing.T) {
	dir := t.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	defer func() { _ = p.Close() }()

	// Build 1 leaf with 12 grouped pointers (same record offset so prefetch
	// pulls all 12 in one batch): mix normal (512 B), oversize (3072 B > 1024 B
	// initial slotCap), and exact-slot (1024 B) values.
	fileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	const numEntries = 12
	ptrs := make([]page.ValuePtr, numEntries)
	expected := make([][]byte, numEntries)
	originals := make([][]byte, numEntries)
	reader := &borrowedViewBatchReader{vals: make(map[page.ValuePtr][]byte, numEntries)}

	for i := 0; i < numEntries; i++ {
		sz := 512
		if i == 3 || i == 7 {
			sz = 3072 // oversize relative to initial 1024 B slotCap
		} else if i == 5 {
			sz = 1024
		}
		val := bytes.Repeat([]byte{byte('A' + i)}, sz)
		ptr := page.ValuePtr{
			FileID: fileID,
			Offset: 4096,
			Length: page.ValuePtrMarkGrouped(32768, uint8(i)),
		}
		ptrs[i] = ptr
		expected[i] = val
		orig := append([]byte(nil), val...)
		originals[i] = orig
		reader.vals[ptr] = orig
	}

	leafID, err := p.Alloc(1)
	if err != nil {
		t.Fatalf("pager.Alloc: %v", err)
	}
	buf, err := p.GetForWrite(leafID)
	if err != nil {
		t.Fatalf("GetForWrite: %v", err)
	}
	b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, node.BuilderOptions{
		LeafColumnar:          true,
		LeafPrefixCompression: true,
	})
	b.SetPageID(leafID)
	for i := 0; i < numEntries; i++ {
		k := []byte(fmt.Sprintf("k/%04d", i))
		if err := b.AddLeafEntry(k, nil, node.FlagPointer, ptrs[i]); err != nil {
			t.Fatalf("AddLeafEntry(%d): %v", i, err)
		}
	}
	b.Finish()

	tr := tree.New(p, reader, leafID)

	// Phase 1: append-into-arena mode across multiple pooled Close()/reacquire cycles.
	// Verify every prefetched entry (including oversize items adjacent to normal items)
	// stays completely disjoint and uncorrupted.
	for round := 0; round < 4; round++ {
		reader.returnView = false
		it := tr.Iterator(nil, nil)
		gotCount := 0
		for it.Valid() {
			got := it.UnsafeValue()
			if !bytes.Equal(got, expected[gotCount]) {
				t.Fatalf("round %d append-mode entry %d len=%d want len=%d (first byte %d want %d)",
					round, gotCount, len(got), len(expected[gotCount]), got[0], expected[gotCount][0])
			}
			gotCount++
			it.Next()
		}
		if err := it.Error(); err != nil {
			t.Fatalf("round %d iter error: %v", round, err)
		}
		if gotCount != numEntries {
			t.Fatalf("round %d count=%d want %d", round, gotCount, numEntries)
		}
		if err := it.Close(); err != nil {
			t.Fatalf("round %d Close: %v", round, err)
		}
	}

	// Phase 2: return borrowed views on one scan, then run another scan in
	// append-into-arena mode (both within the same iterator via Seek and across
	// Close()/reacquire). Borrowed backing storage MUST NEVER be mutated or retained!
	reader.returnView = true
	it := tr.Iterator(nil, nil)
	for i := 0; i < numEntries; i++ {
		if !it.Valid() {
			t.Fatalf("borrowed scan stopped early at %d", i)
		}
		if !bytes.Equal(it.UnsafeValue(), expected[i]) {
			t.Fatalf("borrowed scan entry %d mismatch", i)
		}
		it.Next()
	}
	// Switch to append mode on a fresh Seek on the SAME iterator: must not overwrite
	// any borrowed slice from the previous prefetch!
	reader.returnView = false
	for i := 0; i < numEntries; i++ {
		// Mutate reader values to distinct bytes so any write into borrowed backing is caught.
		reader.vals[ptrs[i]] = bytes.Repeat([]byte{byte('a' + i)}, len(expected[i]))
	}
	it.Seek(nil)
	for i := 0; i < numEntries; i++ {
		if !it.Valid() {
			t.Fatalf("post-seek append scan stopped early at %d", i)
		}
		want := bytes.Repeat([]byte{byte('a' + i)}, len(expected[i]))
		if !bytes.Equal(it.UnsafeValue(), want) {
			t.Fatalf("post-seek append entry %d mismatch", i)
		}
		it.Next()
	}
	if err := it.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Verify every original borrowed slice is 100% untouched!
	for i := 0; i < numEntries; i++ {
		if !bytes.Equal(originals[i], expected[i]) {
			t.Fatalf("borrowed view %d was mutated! first byte=%d want %d", i, originals[i][0], expected[i][0])
		}
	}
}

func BenchmarkIteratorShortScan_GroupedValueLog(b *testing.B) {
	for _, tc := range []struct {
		name  string
		codec valuelog.BlockCodec
	}{
		{name: "ZSTD_K32x1024B", codec: valuelog.BlockCodecZSTD},
		{name: "MinLZ_K32x1024B", codec: valuelog.BlockCodecMinLZ},
	} {
		b.Run(tc.name, func(b *testing.B) {
			const (
				numFrames = 64 // 64 * 32 KiB = 2 MiB >> 128 KiB groupedFrameCache -> cold misses
				kPerFrame = 32
				valSize   = 1024
				scanLen   = 50
			)
			tr, keys, cleanup := buildGroupedValueLogScanTree(b, tc.codec, numFrames, kPerFrame, valSize)
			defer cleanup()

			maxStart := len(keys) - scanLen
			// Warm one iterator cycle so pool initialization is outside steady-state timing.
			it := tr.Iterator(keys[0], nil)
			for n := 0; n < scanLen && it.Valid(); n++ {
				if len(it.UnsafeValue()) != valSize {
					b.Fatalf("warmup val len=%d want %d", len(it.UnsafeValue()), valSize)
				}
				it.Next()
			}
			_ = it.Close()

			b.ReportAllocs()
			b.ResetTimer()
			var sink int
			for i := 0; i < b.N; i++ {
				startIdx := (i * 64) % maxStart
				it := tr.Iterator(keys[startIdx], nil)
				count := 0
				for count < scanLen && it.Valid() {
					v := it.UnsafeValue()
					sink += len(v)
					count++
					it.Next()
				}
				if err := it.Error(); err != nil {
					b.Fatalf("iter error: %v", err)
				}
				if count != scanLen {
					b.Fatalf("scanned %d want %d", count, scanLen)
				}
				if err := it.Close(); err != nil {
					b.Fatalf("iter close: %v", err)
				}
			}
			if sink == 0 {
				b.Fatal("zero sink")
			}
		})
	}
}
