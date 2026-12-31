package tree_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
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

type iteratorPrefetchState struct {
	arenaCap         int
	arenaDirty       int
	arenaPtr         uintptr
	slotCap          int
	overflowLen      int
	overflowTotalCap int
	overflowFirstPtr uintptr
	overflowDirtySum int
	overflowBorrowed bool
}

func inspectIteratorPrefetchState(it iterator.UnsafeIterator) iteratorPrefetchState {
	rv := reflect.ValueOf(it).Elem()
	arena := rv.FieldByName("prefetchValsArena")
	ov := rv.FieldByName("prefetchOverflowBufs")
	ovDirty := rv.FieldByName("prefetchOverflowDirty")
	st := iteratorPrefetchState{
		arenaCap:         arena.Cap(),
		arenaDirty:       int(rv.FieldByName("prefetchValsArenaDirty").Int()),
		slotCap:          int(rv.FieldByName("prefetchValSlotCap").Int()),
		overflowLen:      ov.Len(),
		overflowBorrowed: rv.FieldByName("prefetchOverflowBorrowed").Bool(),
	}
	if st.arenaCap > 0 {
		st.arenaPtr = arena.Pointer()
	}
	for i := 0; i < ov.Len(); i++ {
		elem := ov.Index(i)
		if i == 0 && elem.Cap() > 0 {
			st.overflowFirstPtr = elem.Pointer()
		}
		st.overflowTotalCap += elem.Cap()
	}
	for i := 0; i < ovDirty.Len(); i++ {
		st.overflowDirtySum += int(ovDirty.Index(i).Int())
	}
	return st
}

type batchCallRecord struct {
	dstCaps   []int
	dstPtrs   []uintptr
	valAllocs int
}

type recordingBatchReader struct {
	vals           map[page.ValuePtr][]byte
	returnView     bool
	skipRecord     bool
	batches        []batchCallRecord
	lastDstSlices  [][]byte
	captureLastDst bool
}

func (r *recordingBatchReader) Read(ptr page.ValuePtr) ([]byte, error) {
	return r.ReadUnsafe(ptr)
}

func (r *recordingBatchReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	v, ok := r.vals[ptr]
	if !ok {
		return nil, fmt.Errorf("missing ptr %v", ptr)
	}
	return v, nil
}

func (r *recordingBatchReader) ReadUnsafeAppendBatch(ptrs []page.ValuePtr, dst [][]byte) ([][]byte, error) {
	if cap(dst) < len(ptrs) {
		dst = make([][]byte, len(ptrs))
	} else {
		dst = dst[:len(ptrs)]
	}
	if r.skipRecord {
		for i, ptr := range ptrs {
			v, ok := r.vals[ptr]
			if !ok {
				return nil, fmt.Errorf("missing ptr %v", ptr)
			}
			if r.returnView {
				dst[i] = v
			} else {
				dst[i] = append(dst[i][:0], v...)
			}
		}
		return dst, nil
	}
	rec := batchCallRecord{
		dstCaps: make([]int, len(ptrs)),
		dstPtrs: make([]uintptr, len(ptrs)),
	}
	if r.captureLastDst {
		r.lastDstSlices = make([][]byte, len(ptrs))
	}
	for i, ptr := range ptrs {
		v, ok := r.vals[ptr]
		if !ok {
			return nil, fmt.Errorf("missing ptr %v", ptr)
		}
		rec.dstCaps[i] = cap(dst[i])
		if cap(dst[i]) > 0 {
			full := dst[i][:cap(dst[i])]
			rec.dstPtrs[i] = reflect.ValueOf(full).Pointer()
			if r.captureLastDst {
				r.lastDstSlices[i] = full
			}
		}
		if r.returnView {
			dst[i] = v
		} else {
			if len(v) > cap(dst[i]) {
				rec.valAllocs++
			}
			dst[i] = append(dst[i][:0], v...)
		}
	}
	r.batches = append(r.batches, rec)
	return dst, nil
}

var nextMockTreeFileSeq atomic.Uint32

// buildMultiGroupMockTree builds a B+Tree with one leaf per group, where every
// entry in group g shares the same grouped ValuePtr Offset so prefetchPointerRun
// issues one batch per group.
func buildMultiGroupMockTree(tb testing.TB, groups [][]int, reader *recordingBatchReader) (*tree.Tree, []page.ValuePtr, [][]byte, func()) {
	tb.Helper()
	dir := tb.TempDir()
	p, err := pager.Open(filepath.Join(dir, "index.db"), 64<<10)
	if err != nil {
		tb.Fatalf("pager.Open: %v", err)
	}
	fileID, err := valuelog.EncodeFileID(0, nextMockTreeFileSeq.Add(1))
	if err != nil {
		_ = p.Close()
		tb.Fatalf("EncodeFileID: %v", err)
	}

	numLeaves := len(groups)
	allocPages := numLeaves
	if numLeaves > 1 {
		allocPages = numLeaves + 1
	}
	firstLeafID, err := p.Alloc(allocPages)
	if err != nil {
		_ = p.Close()
		tb.Fatalf("pager.Alloc: %v", err)
	}

	var (
		ptrs     []page.ValuePtr
		expected [][]byte
		sepKeys  = make([][]byte, numLeaves)
		keySeq   = 0
	)
	for g, sizes := range groups {
		leafID := firstLeafID + uint64(g)
		buf, err := p.GetForWrite(leafID)
		if err != nil {
			_ = p.Close()
			tb.Fatalf("GetForWrite leaf %d: %v", leafID, err)
		}
		b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, node.BuilderOptions{
			LeafColumnar:          true,
			LeafPrefixCompression: true,
		})
		b.SetPageID(leafID)
		groupOffset := uint64((g + 1) * 65536)
		for j, sz := range sizes {
			fill := byte(1 + (keySeq % 250)) // never 0 so cleared bytes are distinguishable
			val := bytes.Repeat([]byte{fill}, sz)
			ptr := page.ValuePtr{
				FileID: fileID,
				Offset: groupOffset,
				Length: page.ValuePtrMarkGrouped(32768, uint8(j)),
			}
			k := []byte(fmt.Sprintf("k/%06d", keySeq))
			if j == 0 {
				sepKeys[g] = k
			}
			if err := b.AddLeafEntry(k, nil, node.FlagPointer, ptr); err != nil {
				_ = p.Close()
				tb.Fatalf("AddLeafEntry(%d,%d): %v", g, j, err)
			}
			reader.vals[ptr] = append([]byte(nil), val...)
			ptrs = append(ptrs, ptr)
			expected = append(expected, val)
			keySeq++
		}
		b.Finish()
	}

	rootID := firstLeafID
	if numLeaves > 1 {
		rootID = firstLeafID + uint64(numLeaves)
		rootBuf, err := p.GetForWrite(rootID)
		if err != nil {
			_ = p.Close()
			tb.Fatalf("GetForWrite root: %v", err)
		}
		rb := node.NewBuilder(rootBuf, page.PageTypeInternal)
		rb.SetPageID(rootID)
		for g := 0; g < numLeaves; g++ {
			if err := rb.AddInternalChild(sepKeys[g], firstLeafID+uint64(g)); err != nil {
				_ = p.Close()
				tb.Fatalf("AddInternalChild(%d): %v", g, err)
			}
		}
		rb.Finish()
	}

	tr := tree.New(p, reader, rootID)
	cleanup := func() { _ = p.Close() }
	return tr, ptrs, expected, cleanup
}

func makeUniformGroup(n, size int) []int {
	g := make([]int, n)
	for i := range g {
		g[i] = size
	}
	return g
}

func TestIteratorKeysOnlyClose_SkipsClearingUntouchedValueArena(t *testing.T) {
	reader := &recordingBatchReader{
		vals:           make(map[page.ValuePtr][]byte),
		captureLastDst: true,
	}
	// Two 32x8KiB groups: group 0 learns slotCap=8KiB, group 1 allocates the full 256KiB arena.
	trLarge, _, _, cleanupLarge := buildMultiGroupMockTree(t, [][]int{
		makeUniformGroup(32, 8<<10),
		makeUniformGroup(32, 8<<10),
	}, reader)
	defer cleanupLarge()

	// Small 2-entry tree sharing the same reader to verify partial dirty clearing.
	trSmall, _, _, cleanupSmall := buildMultiGroupMockTree(t, [][]int{
		makeUniformGroup(2, 512),
	}, reader)
	defer cleanupSmall()

	const wantArenaCap = 256 << 10
	const sentinel byte = 0x5A

	warmLargeArena := func() (arenaPtr uintptr, headSlice, tailSlice []byte) {
		reader.batches = nil
		reader.lastDstSlices = nil
		it := trLarge.Iterator(nil, nil)
		for it.Valid() {
			_ = it.UnsafeValue()
			it.Next()
		}
		if err := it.Error(); err != nil {
			t.Fatalf("warm full scan error: %v", err)
		}
		st := inspectIteratorPrefetchState(it)
		if st.arenaCap != wantArenaCap || st.arenaDirty != wantArenaCap {
			_ = it.Close()
			t.Fatalf("warm full scan state=%+v want arenaCap=%d arenaDirty=%d", st, wantArenaCap, wantArenaCap)
		}
		if len(reader.lastDstSlices) != 32 {
			_ = it.Close()
			t.Fatalf("captured dst slices=%d want 32", len(reader.lastDstSlices))
		}
		headSlice = reader.lastDstSlices[0]
		tailSlice = reader.lastDstSlices[31]
		arenaPtr = st.arenaPtr
		if err := it.Close(); err != nil {
			t.Fatalf("warm Close: %v", err)
		}
		if headSlice[0] != 0 || tailSlice[0] != 0 {
			t.Fatalf("warm full scan Close must clear dirty arena: head=%#x tail=%#x", headSlice[0], tailSlice[0])
		}
		return arenaPtr, headSlice, tailSlice
	}

	// Retry to tolerate sync.Pool's random 25% drop under -race.
	verifiedKeysOnly := false
	verifiedPartial := false
	for attempt := 0; attempt < 64 && (!verifiedKeysOnly || !verifiedPartial); attempt++ {
		arenaPtr, headSlice, tailSlice := warmLargeArena()
		tailSlice[0] = sentinel

		if !verifiedKeysOnly {
			it := trLarge.IteratorWithOptions(nil, nil, tree.IteratorOptions{Mode: tree.IteratorModeKeysOnly})
			stBefore := inspectIteratorPrefetchState(it)
			if stBefore.arenaPtr != arenaPtr || stBefore.arenaCap != wantArenaCap {
				_ = it.Close()
				continue
			}
			keysSeen := 0
			for it.Valid() {
				_ = it.UnsafeKey()
				keysSeen++
				it.Next()
			}
			if err := it.Error(); err != nil {
				t.Fatalf("keys-only scan error: %v", err)
			}
			if keysSeen != 64 {
				t.Fatalf("keys-only count=%d want 64", keysSeen)
			}
			stAfter := inspectIteratorPrefetchState(it)
			if stAfter.arenaDirty != 0 {
				t.Fatalf("keys-only iterator marked arena dirty=%d want 0", stAfter.arenaDirty)
			}
			if err := it.Close(); err != nil {
				t.Fatalf("keys-only Close: %v", err)
			}
			if tailSlice[0] != sentinel {
				t.Fatalf("keys-only Close cleared untouched arena tail: got=%#x want=%#x", tailSlice[0], sentinel)
			}
			verifiedKeysOnly = true
			continue
		}

		// Verify a subsequent full scan touching only 2 slots clears only the dirty
		// prefix and leaves the untouched tail intact.
		it := trSmall.Iterator(nil, nil)
		stBefore := inspectIteratorPrefetchState(it)
		if stBefore.arenaPtr != arenaPtr || stBefore.arenaCap != wantArenaCap {
			_ = it.Close()
			continue
		}
		for it.Valid() {
			_ = it.UnsafeValue()
			it.Next()
		}
		if err := it.Error(); err != nil {
			t.Fatalf("partial scan error: %v", err)
		}
		stAfter := inspectIteratorPrefetchState(it)
		if stAfter.arenaDirty <= 0 || stAfter.arenaDirty >= wantArenaCap {
			t.Fatalf("partial scan dirty=%d want (0, %d)", stAfter.arenaDirty, wantArenaCap)
		}
		if headSlice[0] == 0 {
			t.Fatalf("expected non-zero value written into arena head before Close")
		}
		if err := it.Close(); err != nil {
			t.Fatalf("partial scan Close: %v", err)
		}
		if headSlice[0] != 0 {
			t.Fatalf("partial scan Close did not clear dirty arena head: got=%#x want=0", headSlice[0])
		}
		if tailSlice[0] != sentinel {
			t.Fatalf("partial scan Close cleared untouched arena tail: got=%#x want=%#x", tailSlice[0], sentinel)
		}
		verifiedPartial = true
	}
	if !verifiedKeysOnly {
		t.Fatalf("did not observe pooled 256KiB arena reuse on keys-only iterator within retries")
	}
	if !verifiedPartial {
		t.Fatalf("did not observe pooled 256KiB arena reuse on partial full iterator within retries")
	}
}

func TestIteratorPrefetchArena_SingleOutlierDoesNotInflateSlotCap(t *testing.T) {
	for _, tc := range []struct {
		name        string
		outlierSize int
	}{
		{name: "Outlier32KiB", outlierSize: 32 << 10},
		{name: "Outlier8KiB", outlierSize: 8 << 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Clear any 256KiB arena left in iteratorPool by prior tests so this
			// regression test measures arena growth caused by the outlier batch.
			runtime.GC()
			runtime.GC()

			reader := &recordingBatchReader{vals: make(map[page.ValuePtr][]byte)}
			group0 := makeUniformGroup(32, 512)
			group0[7] = tc.outlierSize
			group1 := makeUniformGroup(32, 512)
			group2 := makeUniformGroup(32, 512)

			tr, _, expected, cleanup := buildMultiGroupMockTree(t, [][]int{group0, group1, group2}, reader)
			defer cleanup()

			trSmall, _, expectedSmall, cleanupSmall := buildMultiGroupMockTree(t, [][]int{
				makeUniformGroup(32, 512),
			}, reader)
			defer cleanupSmall()

			// Run mixed-size scan on a fresh iterator and verify every entry and arena cap.
			it := tr.Iterator(nil, nil)
			idx := 0
			for it.Valid() {
				got := it.UnsafeValue()
				if !bytes.Equal(got, expected[idx]) {
					t.Fatalf("entry %d mismatch: got len=%d want len=%d", idx, len(got), len(expected[idx]))
				}
				idx++
				it.Next()
			}
			if err := it.Error(); err != nil {
				t.Fatalf("iter error: %v", err)
			}
			if idx != len(expected) {
				t.Fatalf("count=%d want %d", idx, len(expected))
			}
			st := inspectIteratorPrefetchState(it)
			if st.slotCap > 1024 {
				t.Fatalf("single %dB outlier inflated prefetchValSlotCap=%d want <=1024", tc.outlierSize, st.slotCap)
			}
			if st.arenaCap > 32<<10 {
				t.Fatalf("single %dB outlier inflated prefetchValsArena cap=%d want <=32768", tc.outlierSize, st.arenaCap)
			}
			if err := it.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// Verify across Close()/pool reacquire that a subsequent 32x512B batch
			// never inflates prefetchValsArena to 256KiB.
			verifiedPooled := false
			for attempt := 0; attempt < 64 && !verifiedPooled; attempt++ {
				warm := tr.Iterator(nil, nil)
				for warm.Valid() {
					_ = warm.UnsafeValue()
					warm.Next()
				}
				warmPtr := inspectIteratorPrefetchState(warm).arenaPtr
				_ = warm.Close()

				reused := trSmall.Iterator(nil, nil)
				stBefore := inspectIteratorPrefetchState(reused)
				if stBefore.arenaPtr != warmPtr || stBefore.arenaCap == 0 {
					_ = reused.Close()
					continue
				}
				gotCount := 0
				for reused.Valid() {
					if !bytes.Equal(reused.UnsafeValue(), expectedSmall[gotCount]) {
						t.Fatalf("reused entry %d mismatch", gotCount)
					}
					gotCount++
					reused.Next()
				}
				stAfter := inspectIteratorPrefetchState(reused)
				_ = reused.Close()
				if stAfter.slotCap > 1024 {
					t.Fatalf("pooled iterator inherited inflated slotCap=%d want <=1024", stAfter.slotCap)
				}
				if stAfter.arenaCap > 32<<10 {
					t.Fatalf("pooled iterator inflated arenaCap=%d want <=32768", stAfter.arenaCap)
				}
				verifiedPooled = true
			}
			if !verifiedPooled {
				t.Fatalf("did not observe pooled iterator reuse within retries")
			}
		})
	}

	// Verify slotCap steps down when a workload transitions from 8KiB to 512B values.
	t.Run("StepDownFrom8KiBTo512B", func(t *testing.T) {
		reader := &recordingBatchReader{vals: make(map[page.ValuePtr][]byte)}
		tr, _, expected, cleanup := buildMultiGroupMockTree(t, [][]int{
			makeUniformGroup(32, 8<<10),
			makeUniformGroup(32, 8<<10),
			makeUniformGroup(32, 512),
			makeUniformGroup(32, 512),
		}, reader)
		defer cleanup()

		it := tr.Iterator(nil, nil)
		idx := 0
		for it.Valid() {
			if !bytes.Equal(it.UnsafeValue(), expected[idx]) {
				t.Fatalf("entry %d mismatch", idx)
			}
			idx++
			it.Next()
		}
		if err := it.Error(); err != nil {
			t.Fatalf("iter error: %v", err)
		}
		st := inspectIteratorPrefetchState(it)
		_ = it.Close()
		if st.slotCap != 1024 {
			t.Fatalf("slotCap did not step down after 512B batches: got=%d want=1024", st.slotCap)
		}
	})
}

func TestIteratorPrefetchOverflow_ReusesOwnedBufsAndNeverAdoptsBorrowedViews(t *testing.T) {
	t.Run("Appended16KiB_ReusesLiveAndPooledWithinBudget", func(t *testing.T) {
		// Clear any pooled iterators from earlier tests so pool reuse assertions
		// start from a deterministic baseline.
		runtime.GC()
		runtime.GC()

		reader := &recordingBatchReader{vals: make(map[page.ValuePtr][]byte)}
		groups := make([][]int, 6)
		for i := range groups {
			groups[i] = makeUniformGroup(32, 16<<10)
		}
		tr, _, expected, cleanup := buildMultiGroupMockTree(t, groups, reader)
		defer cleanup()

		// Scan all 6 groups on one open iterator (batch 0 probes, batch 1 confirms
		// appender and allocates all 32x16KiB buffers, batches 2..5 must have 0
		// per-batch value reallocations and identical destination backing pointers).
		it := tr.Iterator(nil, nil)
		idx := 0
		for it.Valid() {
			got := it.UnsafeValue()
			if !bytes.Equal(got, expected[idx]) {
				t.Fatalf("entry %d mismatch", idx)
			}
			idx++
			it.Next()
		}
		if err := it.Error(); err != nil {
			t.Fatalf("iter error: %v", err)
		}
		if idx != len(expected) {
			t.Fatalf("count=%d want %d", idx, len(expected))
		}
		if len(reader.batches) != 6 {
			t.Fatalf("batches=%d want 6", len(reader.batches))
		}
		stLive := inspectIteratorPrefetchState(it)
		if stLive.overflowLen != 32 || stLive.overflowTotalCap != 32*(16<<10) {
			t.Fatalf("live overflow state=%+v want len=32 totalCap=%d", stLive, 32*(16<<10))
		}
		// Batches 2..5 must incur zero per-batch value reallocations and reuse the
		// exact same 32 iterator-owned destination backing slices.
		refPtrs := reader.batches[2].dstPtrs
		for b := 2; b < len(reader.batches); b++ {
			rec := reader.batches[b]
			if rec.valAllocs != 0 {
				t.Fatalf("batch %d had %d value reallocations want 0", b, rec.valAllocs)
			}
			for j := 0; j < 32; j++ {
				if rec.dstCaps[j] != 16<<10 {
					t.Fatalf("batch %d slot %d dst cap=%d want %d", b, j, rec.dstCaps[j], 16<<10)
				}
				if rec.dstPtrs[j] != refPtrs[j] {
					t.Fatalf("batch %d slot %d did not reuse backing buffer", b, j)
				}
			}
		}
		if err := it.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Verify across Close()/pool reacquire that 16/32 slots (256KiB total pool
		// budget) are retained cleanly with dirty reset to 0 and reused on batch 0.
		verifiedPooled := false
		for attempt := 0; attempt < 64 && !verifiedPooled; attempt++ {
			warm := tr.Iterator(nil, nil)
			for warm.Valid() {
				_ = warm.UnsafeValue()
				warm.Next()
			}
			warmFirstPtr := inspectIteratorPrefetchState(warm).overflowFirstPtr
			_ = warm.Close()

			reader.batches = nil
			reused := tr.Iterator(nil, nil)
			stInherited := inspectIteratorPrefetchState(reused)
			if stInherited.overflowLen == 0 || stInherited.overflowFirstPtr != warmFirstPtr {
				_ = reused.Close()
				continue
			}
			if stInherited.overflowLen != 16 {
				_ = reused.Close()
				t.Fatalf("pooled overflowLen=%d want 16 (16*16KiB=256KiB budget)", stInherited.overflowLen)
			}
			if stInherited.overflowTotalCap+stInherited.arenaCap > 256<<10 {
				_ = reused.Close()
				t.Fatalf("pooled bytes exceeded 256KiB budget: overflow=%d arena=%d",
					stInherited.overflowTotalCap, stInherited.arenaCap)
			}
			if stInherited.overflowDirtySum != 0 {
				_ = reused.Close()
				t.Fatalf("pooled overflowDirtySum=%d want 0", stInherited.overflowDirtySum)
			}
			idx = 0
			for reused.Valid() {
				if !bytes.Equal(reused.UnsafeValue(), expected[idx]) {
					_ = reused.Close()
					t.Fatalf("reused entry %d mismatch", idx)
				}
				idx++
				reused.Next()
			}
			if err := reused.Close(); err != nil {
				t.Fatalf("reused Close: %v", err)
			}
			if len(reader.batches) != 6 {
				t.Fatalf("reused batches=%d want 6", len(reader.batches))
			}
			// Batch 0 immediately reuses 16/32 pooled overflow slots (only 16 allocs).
			if reader.batches[0].valAllocs != 16 {
				t.Fatalf("reused batch 0 valAllocs=%d want 16 (16/32 slots reused across Close)", reader.batches[0].valAllocs)
			}
			// Batches 1..5 immediately have 0 value reallocations.
			for b := 1; b < len(reader.batches); b++ {
				if reader.batches[b].valAllocs != 0 {
					t.Fatalf("reused batch %d valAllocs=%d want 0", b, reader.batches[b].valAllocs)
				}
			}
			verifiedPooled = true
		}
		if !verifiedPooled {
			t.Fatalf("did not observe pooled overflow buffer reuse within retries")
		}
	})

	t.Run("Borrowed16KiBViews_NeverAdoptedOrMutated", func(t *testing.T) {
		reader := &recordingBatchReader{
			vals:       make(map[page.ValuePtr][]byte),
			returnView: true,
		}
		groups := make([][]int, 4)
		for i := range groups {
			groups[i] = makeUniformGroup(32, 16<<10)
		}
		tr, ptrs, expected, cleanup := buildMultiGroupMockTree(t, groups, reader)
		defer cleanup()

		// Save direct references and backing addresses to the reader's read-only slices.
		originals := make([][]byte, len(ptrs))
		origPtrs := make(map[uintptr]struct{}, len(ptrs))
		for i, ptr := range ptrs {
			originals[i] = reader.vals[ptr]
			origPtrs[reflect.ValueOf(originals[i]).Pointer()] = struct{}{}
		}

		// Phase 1: Borrowed-view scan across 4 batches. Batch 0 allocates 1 probe,
		// batch 1 observes the reader ignored it and drops prefetchOverflowBufs.
		it := tr.Iterator(nil, nil)
		idx := 0
		for it.Valid() {
			if !bytes.Equal(it.UnsafeValue(), expected[idx]) {
				t.Fatalf("borrowed entry %d mismatch", idx)
			}
			idx++
			it.Next()
		}
		if err := it.Error(); err != nil {
			t.Fatalf("borrowed iter error: %v", err)
		}
		st := inspectIteratorPrefetchState(it)
		if !st.overflowBorrowed || st.overflowLen != 0 {
			t.Fatalf("expected borrowed-view detection to drop overflow bufs: state=%+v", st)
		}
		for b, rec := range reader.batches {
			for j, p := range rec.dstPtrs {
				if _, borrowed := origPtrs[p]; borrowed {
					t.Fatalf("batch %d slot %d passed borrowed view backing as dst!", b, j)
				}
			}
		}

		// Phase 2: Switch to append mode with distinct values on the SAME iterator
		// via Seek(nil) and also on a fresh pooled iterator after Close().
		reader.returnView = false
		mutated := make([][]byte, len(ptrs))
		for i, ptr := range ptrs {
			mut := bytes.Repeat([]byte{byte(255 - (i % 200))}, len(expected[i]))
			reader.vals[ptr] = mut
			mutated[i] = mut
		}
		it.Seek(nil)
		idx = 0
		for it.Valid() {
			if !bytes.Equal(it.UnsafeValue(), mutated[idx]) {
				t.Fatalf("post-seek append entry %d mismatch", idx)
			}
			idx++
			it.Next()
		}
		if err := it.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		it2 := tr.Iterator(nil, nil)
		idx = 0
		for it2.Valid() {
			if !bytes.Equal(it2.UnsafeValue(), mutated[idx]) {
				t.Fatalf("pooled append entry %d mismatch", idx)
			}
			idx++
			it2.Next()
		}
		if err := it2.Close(); err != nil {
			t.Fatalf("it2 Close: %v", err)
		}

		// Every original borrowed slice must remain 100% untouched.
		for i := range originals {
			if !bytes.Equal(originals[i], expected[i]) {
				t.Fatalf("borrowed 16KiB view %d was mutated! got=%#x want=%#x", i, originals[i][0], expected[i][0])
			}
		}
	})
}

func BenchmarkIteratorKeysOnlyClose_InheritedLargeArena(b *testing.B) {
	reader := &recordingBatchReader{vals: make(map[page.ValuePtr][]byte)}
	tr, _, _, cleanup := buildMultiGroupMockTree(b, [][]int{
		makeUniformGroup(32, 8<<10),
		makeUniformGroup(32, 8<<10),
	}, reader)
	defer cleanup()

	// Warm a 256KiB arena in the iterator pool.
	warm := tr.Iterator(nil, nil)
	for warm.Valid() {
		_ = warm.UnsafeValue()
		warm.Next()
	}
	_ = warm.Close()

	b.ReportAllocs()
	b.ResetTimer()
	var sink int
	for i := 0; i < b.N; i++ {
		it := tr.IteratorWithOptions(nil, nil, tree.IteratorOptions{Mode: tree.IteratorModeKeysOnly})
		for it.Valid() {
			sink += len(it.UnsafeKey())
			it.Next()
		}
		if err := it.Close(); err != nil {
			b.Fatalf("Close: %v", err)
		}
	}
	if sink == 0 {
		b.Fatal("zero sink")
	}
}

func BenchmarkIteratorPrefetchOverflow_MixedSizeAndReopen(b *testing.B) {
	// Representative mixed-size scan + reopen workload matching live host185:
	// - Large 32x16 KiB groups expand prefetchOverflowBufs to 512 KiB (32 bufs)
	// - 2 consecutive small 32x256 B groups trigger dropPrefetchOverflowBufs
	// - Subsequent large 32x16 KiB groups reacquire 32x16 KiB overflow bufs
	// - Close() trims 512 KiB -> 256 KiB per-iterator pool budget, releasing
	//   the remaining 16x16 KiB overflow bufs into the bounded freelist.
	reader := &recordingBatchReader{vals: make(map[page.ValuePtr][]byte), skipRecord: true}
	tr, _, expected, cleanup := buildMultiGroupMockTree(b, [][]int{
		makeUniformGroup(32, 16<<10),
		makeUniformGroup(32, 16<<10),
		makeUniformGroup(32, 256),
		makeUniformGroup(32, 256),
		makeUniformGroup(32, 16<<10),
		makeUniformGroup(32, 16<<10),
	}, reader)
	defer cleanup()

	// Warm once so steady-state pool + freelist reuse is measured cleanly.
	warm := tr.Iterator(nil, nil)
	warmCount := 0
	for warm.Valid() {
		if len(warm.UnsafeValue()) != len(expected[warmCount]) {
			_ = warm.Close()
			b.Fatalf("warmup len mismatch at %d", warmCount)
		}
		warmCount++
		warm.Next()
	}
	if err := warm.Error(); err != nil {
		_ = warm.Close()
		b.Fatalf("warmup err: %v", err)
	}
	if err := warm.Close(); err != nil {
		b.Fatalf("warmup Close: %v", err)
	}
	if warmCount != len(expected) {
		b.Fatalf("warmup count=%d want %d", warmCount, len(expected))
	}

	b.ReportAllocs()
	b.ResetTimer()
	var sink int
	for i := 0; i < b.N; i++ {
		it := tr.Iterator(nil, nil)
		for it.Valid() {
			sink += len(it.UnsafeValue())
			it.Next()
		}
		if err := it.Error(); err != nil {
			_ = it.Close()
			b.Fatalf("iter err: %v", err)
		}
		if err := it.Close(); err != nil {
			b.Fatalf("Close: %v", err)
		}
	}
	if sink == 0 {
		b.Fatal("zero sink")
	}
}
