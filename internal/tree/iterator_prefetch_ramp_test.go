package tree_test

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
)

type rampRecordingReader struct {
	vals       map[page.ValuePtr][]byte
	batchSizes []int
	singleCnt  int
	errAtPtr   map[page.ValuePtr]error
}

func (r *rampRecordingReader) Read(ptr page.ValuePtr) ([]byte, error) {
	return r.ReadUnsafe(ptr)
}

func (r *rampRecordingReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	r.singleCnt++
	if err, ok := r.errAtPtr[ptr]; ok {
		return nil, err
	}
	v, ok := r.vals[ptr]
	if !ok {
		return nil, fmt.Errorf("missing ptr %v", ptr)
	}
	return v, nil
}

func (r *rampRecordingReader) ReadUnsafeAppend(ptr page.ValuePtr, dst []byte) ([]byte, error) {
	r.singleCnt++
	if err, ok := r.errAtPtr[ptr]; ok {
		return nil, err
	}
	v, ok := r.vals[ptr]
	if !ok {
		return nil, fmt.Errorf("missing ptr %v", ptr)
	}
	return append(dst[:0], v...), nil
}

func (r *rampRecordingReader) ReadUnsafeAppendBatch(ptrs []page.ValuePtr, dst [][]byte) ([][]byte, error) {
	return r.ReadUnsafeAppendBatchBounded(ptrs, dst, 0)
}

func (r *rampRecordingReader) ReadUnsafeAppendBatchBounded(ptrs []page.ValuePtr, dst [][]byte, maxDecodedBytes int) ([][]byte, error) {
	if cap(dst) < len(ptrs) {
		dst = make([][]byte, len(ptrs))
	} else {
		dst = dst[:len(ptrs)]
	}
	decodedBytes := 0
	for i, ptr := range ptrs {
		if maxDecodedBytes > 0 && i >= 2 && decodedBytes >= maxDecodedBytes {
			r.batchSizes = append(r.batchSizes, i)
			return dst[:i], nil
		}
		if err, ok := r.errAtPtr[ptr]; ok {
			return nil, err
		}
		v, ok := r.vals[ptr]
		if !ok {
			return nil, fmt.Errorf("missing ptr %v", ptr)
		}
		if maxDecodedBytes > 0 && i >= 2 && decodedBytes+len(v) > maxDecodedBytes {
			r.batchSizes = append(r.batchSizes, i)
			return dst[:i], nil
		}
		dst[i] = append(dst[i][:0], v...)
		decodedBytes += len(v)
	}
	r.batchSizes = append(r.batchSizes, len(ptrs))
	return dst, nil
}

// buildDistinctPointerTree builds a multi-leaf B+Tree where every entry has a
// distinct ValuePtr (either non-grouped or distinct grouped record offsets) so
// prefetchPointerRun exercises the adaptive non-same-record prefetch ramp.
func buildDistinctPointerTree(tb testing.TB, leaves [][]int, grouped bool, reader *rampRecordingReader) (*tree.Tree, []page.ValuePtr, [][]byte, func()) {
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

	numLeaves := len(leaves)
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
	for g, sizes := range leaves {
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
		for j, sz := range sizes {
			fill := byte(1 + (keySeq % 250))
			val := bytes.Repeat([]byte{fill}, sz)
			var length uint32
			if grouped {
				length = page.ValuePtrMarkGrouped(uint32(sz+64), 0)
			} else {
				length = uint32(sz)
			}
			ptr := page.ValuePtr{
				FileID: fileID,
				Offset: uint64((keySeq + 1) * 4096),
				Length: length,
			}
			k := []byte(fmt.Sprintf("k/%06d", keySeq))
			if j == 0 {
				sepKeys[g] = k
			}
			if err := b.AddLeafEntry(k, nil, node.FlagPointer, ptr); err != nil {
				_ = p.Close()
				tb.Fatalf("AddLeafEntry(%d,%d): %v", g, j, err)
			}
			reader.vals[ptr] = val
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

func TestIteratorPrefetchRamp_FirstMissCappedAndSustainedScanRampsTo32(t *testing.T) {
	for _, grouped := range []bool{false, true} {
		name := "NonGrouped"
		if grouped {
			name = "DistinctGroupedRecords"
		}
		t.Run(name, func(t *testing.T) {
			reader := &rampRecordingReader{vals: make(map[page.ValuePtr][]byte)}
			// Single leaf with 96 entries (2 + 8 + 16 + 32 + 32 + 6 = 96).
			tr, _, expected, cleanup := buildDistinctPointerTree(t, [][]int{
				makeUniformGroup(96, 1024),
			}, grouped, reader)
			defer cleanup()

			// 1. Seek + LIMIT 1 must not inflate lookahead (>2).
			it := tr.Iterator([]byte("k/000000"), nil)
			if !it.Valid() {
				t.Fatalf("expected valid iterator")
			}
			if !bytes.Equal(it.UnsafeValue(), expected[0]) {
				t.Fatalf("limit 1 value mismatch")
			}
			if err := it.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if len(reader.batchSizes) != 0 || reader.singleCnt != 1 {
				t.Fatalf("Seek+LIMIT 1 read batches=%v single=%d want batches=[] single=1", reader.batchSizes, reader.singleCnt)
			}

			// 2. Full scan (start == nil): first miss must be 2, then 16 -> 32 -> 32 -> 14.
			reader.batchSizes = nil
			reader.singleCnt = 0
			it = tr.Iterator(nil, nil)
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
			if idx != len(expected) {
				t.Fatalf("count=%d want %d", idx, len(expected))
			}
			wantBatches := []int{2, 16, 32, 32, 14}
			if len(reader.batchSizes) != len(wantBatches) {
				t.Fatalf("batchSizes=%v want %v", reader.batchSizes, wantBatches)
			}
			for i := range wantBatches {
				if reader.batchSizes[i] != wantBatches[i] {
					t.Fatalf("batchSizes=%v want %v", reader.batchSizes, wantBatches)
				}
			}

			// 3. Seek on the same iterator must reset the ramp back to 2 on first miss.
			reader.batchSizes = nil
			reader.singleCnt = 0
			it.Seek([]byte("k/000010"))
			for i := 0; i < 3 && it.Valid(); i++ {
				if !bytes.Equal(it.UnsafeValue(), expected[10+i]) {
					t.Fatalf("post-seek entry %d mismatch", 10+i)
				}
				it.Next()
			}
			if err := it.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			// Entry 10: single read (Seek disarms prefetchArmed); entries 11..12: batch of 2.
			if reader.singleCnt != 1 || len(reader.batchSizes) != 1 || reader.batchSizes[0] != 2 {
				t.Fatalf("post-Seek ramp did not reset: single=%d batches=%v want single=1 batches=[2]", reader.singleCnt, reader.batchSizes)
			}

			// 4. Fresh iterator (potentially reused from iteratorPool) must start at 2 again.
			reader.batchSizes = nil
			reader.singleCnt = 0
			it2 := tr.Iterator(nil, nil)
			if !it2.Valid() {
				t.Fatalf("expected valid pooled iterator")
			}
			if !bytes.Equal(it2.UnsafeValue(), expected[0]) {
				t.Fatalf("pooled iterator entry 0 mismatch")
			}
			if err := it2.Close(); err != nil {
				t.Fatalf("Close it2: %v", err)
			}
			if len(reader.batchSizes) != 1 || reader.batchSizes[0] != 2 {
				t.Fatalf("pooled iterator first miss batches=%v want [2]", reader.batchSizes)
			}
		})
	}
}

func TestIteratorPrefetchRamp_RespectsOverflowByteBudgetForLargeValues(t *testing.T) {
	t.Run("64KiB_CappedAt16", func(t *testing.T) {
		reader := &rampRecordingReader{vals: make(map[page.ValuePtr][]byte)}
		// 64 entries of 64 KiB each: 1 MiB / 64 KiB = 16 max prefetch batch size.
		// Expected ramp: 2 -> 16 -> 16 -> 16 -> 14.
		tr, _, expected, cleanup := buildDistinctPointerTree(t, [][]int{
			makeUniformGroup(64, 64<<10),
		}, false, reader)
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
		if err := it.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		for i, sz := range reader.batchSizes {
			if sz > 16 {
				t.Fatalf("batch %d size=%d exceeded 1 MiB overflow cap (16 for 64 KiB values): batches=%v", i, sz, reader.batchSizes)
			}
		}
		want := []int{2, 16, 16, 16, 14}
		if len(reader.batchSizes) != len(want) {
			t.Fatalf("batchSizes=%v want %v", reader.batchSizes, want)
		}
		for i := range want {
			if reader.batchSizes[i] != want[i] {
				t.Fatalf("batchSizes=%v want %v", reader.batchSizes, want)
			}
		}
	})

	t.Run("128KiB_CappedAt8", func(t *testing.T) {
		reader := &rampRecordingReader{vals: make(map[page.ValuePtr][]byte)}
		// 32 entries of 128 KiB each: 1 MiB / 128 KiB = 8 max prefetch batch size.
		tr, _, expected, cleanup := buildDistinctPointerTree(t, [][]int{
			makeUniformGroup(32, 128<<10),
		}, false, reader)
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
		if err := it.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		for i, sz := range reader.batchSizes {
			if sz > 8 {
				t.Fatalf("batch %d size=%d exceeded 1 MiB overflow cap (8 for 128 KiB values): batches=%v", i, sz, reader.batchSizes)
			}
		}
	})

	t.Run("600KiB_FallsBackToSingleReadAfterFirstBatch", func(t *testing.T) {
		reader := &rampRecordingReader{vals: make(map[page.ValuePtr][]byte)}
		// 6 entries of 600 KiB: first batch observes 600 KiB (> 512 KiB = 1 MiB / 2),
		// so subsequent entries stay on single-read rather than exceeding 1 MiB live bytes.
		tr, _, expected, cleanup := buildDistinctPointerTree(t, [][]int{
			makeUniformGroup(6, 600<<10),
		}, false, reader)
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
		if err := it.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if len(reader.batchSizes) != 1 || reader.batchSizes[0] != 2 || reader.singleCnt != 4 {
			t.Fatalf("600KiB scan batches=%v single=%d want batches=[2] single=4", reader.batchSizes, reader.singleCnt)
		}
	})
}

func TestIteratorPrefetchRamp_ErrorSurfacesImmediately(t *testing.T) {
	wantErr := errors.New("injected prefetch read error")
	reader := &rampRecordingReader{
		vals:     make(map[page.ValuePtr][]byte),
		errAtPtr: make(map[page.ValuePtr]error),
	}
	tr, ptrs, expected, cleanup := buildDistinctPointerTree(t, [][]int{
		makeUniformGroup(16, 1024),
	}, false, reader)
	defer cleanup()

	// Inject error at index 5 (which falls inside the second batch [2..9]).
	reader.errAtPtr[ptrs[5]] = wantErr

	it := tr.Iterator(nil, nil)
	defer func() { _ = it.Close() }()

	// Entries 0 and 1 succeed (first batch of 2).
	for i := 0; i < 2; i++ {
		if !it.Valid() {
			t.Fatalf("entry %d unexpectedly invalid: %v", i, it.Error())
		}
		if !bytes.Equal(it.UnsafeValue(), expected[i]) {
			t.Fatalf("entry %d mismatch", i)
		}
		it.Next()
	}
	// Entry 2 triggers batch [2..9] which immediately surfaces wantErr.
	if !it.Valid() {
		t.Fatalf("expected valid before UnsafeValue at entry 2")
	}
	_ = it.UnsafeValue()
	if !errors.Is(it.Error(), wantErr) {
		t.Fatalf("Error()=%v want %v", it.Error(), wantErr)
	}
	if it.Valid() {
		t.Fatalf("expected iterator invalid after batch error")
	}
}

func TestIteratorPrefetchRamp_SmallToLargeDistinctGroupedTransitionBounded(t *testing.T) {
	reader := &rampRecordingReader{vals: make(map[page.ValuePtr][]byte)}
	// 2 small values (1 KiB) ramp runLimit up to 16, followed by 12 distinct
	// grouped records each hinting 512 KiB. Without charging distinct grouped
	// records against iteratorMaxLiveOverflowBytes, the second batch would
	// materialize 12 * 512 KiB = 6 MiB in one call.
	groups := [][]int{
		{1024}, {1024},
		{512 << 10}, {512 << 10}, {512 << 10}, {512 << 10},
		{512 << 10}, {512 << 10}, {512 << 10}, {512 << 10},
		{512 << 10}, {512 << 10}, {512 << 10}, {512 << 10},
	}
	tr, _, expected, cleanup := buildDistinctPointerTree(t, groups, true, reader)
	defer cleanup()

	it := tr.Iterator(nil, nil)
	defer func() { _ = it.Close() }()

	idx := 0
	for ; it.Valid(); it.Next() {
		if !bytes.Equal(it.UnsafeValue(), expected[idx]) {
			t.Fatalf("entry %d mismatch", idx)
		}
		idx++
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	if idx != len(expected) {
		t.Fatalf("read %d entries, want %d", idx, len(expected))
	}
	for i, sz := range reader.batchSizes {
		if i > 0 && sz > 2 {
			t.Fatalf("expected large distinct grouped transition batch[%d] <= 2 (1 MiB cap / 512 KiB), got %d (all=%v)", i, sz, reader.batchSizes)
		}
	}
}

func TestIteratorPrefetchRamp_OmittedLengthHintStaysConservative(t *testing.T) {
	for _, grouped := range []bool{false, true} {
		name := "NonGrouped"
		if grouped {
			name = "Grouped"
		}
		t.Run(name, func(t *testing.T) {
			reader := &rampRecordingReader{vals: make(map[page.ValuePtr][]byte)}
			p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 64*1024)
			if err != nil {
				t.Fatalf("pager.Open: %v", err)
			}
			defer func() { _ = p.Close() }()

			rootID, err := p.Alloc(1)
			if err != nil {
				t.Fatalf("Alloc: %v", err)
			}
			rootBuf, err := p.GetForWrite(rootID)
			if err != nil {
				t.Fatalf("GetForWrite: %v", err)
			}
			n := node.NewNode(rootBuf)
			n.SetPageID(rootID)
			n.SetType(page.PageTypeLeaf)
			n.SetCount(0)
			n.UpdateChecksum()

			// 2 small hinted entries ramp runLimit up to 16, followed by 12
			// distinct entries whose record-length hint is omitted (0), as
			// produced for oversized >8 MiB records or legacy pointers.
			var expected [][]byte
			var offset uint64 = 128
			for i := 0; i < 14; i++ {
				key := []byte(fmt.Sprintf("k/%06d", i))
				val := bytes.Repeat([]byte{byte('a' + (i % 26))}, 1024)
				var length uint32
				if i < 2 {
					if grouped {
						length = page.ValuePtrMarkGrouped(uint32(len(val)), 0)
					} else {
						length = uint32(len(val))
					}
				} else if grouped {
					length = page.ValuePtrMarkGrouped(0, 0)
				}
				ptr := page.ValuePtr{
					FileID: 1,
					Offset: offset,
					Length: length,
				}
				offset += 4096
				reader.vals[ptr] = val
				expected = append(expected, val)
				if err := n.AddLeafEntry(key, nil, node.FlagPointer, ptr); err != nil {
					t.Fatalf("AddLeafEntry %d: %v", i, err)
				}
			}
			n.UpdateChecksum()

			tr := tree.New(p, reader, rootID)
			it := tr.Iterator(nil, nil)
			defer func() { _ = it.Close() }()

			idx := 0
			for ; it.Valid(); it.Next() {
				if !bytes.Equal(it.UnsafeValue(), expected[idx]) {
					t.Fatalf("entry %d mismatch", idx)
				}
				idx++
			}
			if err := it.Error(); err != nil {
				t.Fatalf("iterator error: %v", err)
			}
			if idx != len(expected) {
				t.Fatalf("read %d entries, want %d", idx, len(expected))
			}
			for i, sz := range reader.batchSizes {
				if sz > 2 {
					t.Fatalf("omitted length-hint batch[%d] expanded to %d > 2 (all=%v)", i, sz, reader.batchSizes)
				}
			}
		})
	}
}

type unboundedOnlyBatchReader struct {
	inner *rampRecordingReader
}

func (r *unboundedOnlyBatchReader) Read(ptr page.ValuePtr) ([]byte, error) {
	return r.inner.Read(ptr)
}
func (r *unboundedOnlyBatchReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	return r.inner.ReadUnsafe(ptr)
}
func (r *unboundedOnlyBatchReader) ReadUnsafeAppend(ptr page.ValuePtr, dst []byte) ([]byte, error) {
	return r.inner.ReadUnsafeAppend(ptr, dst)
}
func (r *unboundedOnlyBatchReader) ReadUnsafeAppendBatch(ptrs []page.ValuePtr, dst [][]byte) ([][]byte, error) {
	return r.inner.ReadUnsafeAppendBatch(ptrs, dst)
}

func TestIteratorPrefetchRamp_CompressedGroupedDecodedBudgetBounded(t *testing.T) {
	for _, bounded := range []bool{true, false} {
		name := "UnboundedReaderConservative"
		if bounded {
			name = "BoundedReaderEnforcesDecodedCap"
		}
		t.Run(name, func(t *testing.T) {
			reader := &rampRecordingReader{vals: make(map[page.ValuePtr][]byte)}
			p, err := pager.Open(filepath.Join(t.TempDir(), "index.db"), 64*1024)
			if err != nil {
				t.Fatalf("pager.Open: %v", err)
			}
			defer func() { _ = p.Close() }()

			rootID, err := p.Alloc(1)
			if err != nil {
				t.Fatalf("Alloc: %v", err)
			}
			rootBuf, err := p.GetForWrite(rootID)
			if err != nil {
				t.Fatalf("GetForWrite: %v", err)
			}
			n := node.NewNode(rootBuf)
			n.SetPageID(rootID)
			n.SetType(page.PageTypeLeaf)
			n.SetCount(0)
			n.UpdateChecksum()

			// 2 small values followed by 12 distinct grouped records with tiny
			// compressed stored-length hints (128 B) that decode to 512 KiB each.
			var expected [][]byte
			var offset uint64 = 128
			for i := 0; i < 14; i++ {
				key := []byte(fmt.Sprintf("k/%06d", i))
				valLen := 1024
				if i >= 2 {
					valLen = 512 << 10
				}
				val := bytes.Repeat([]byte{byte('a' + (i % 26))}, valLen)
				ptr := page.ValuePtr{
					FileID: 1,
					Offset: offset,
					Length: page.ValuePtrMarkGrouped(128, 0),
				}
				offset += 4096
				reader.vals[ptr] = val
				expected = append(expected, val)
				if err := n.AddLeafEntry(key, nil, node.FlagPointer, ptr); err != nil {
					t.Fatalf("AddLeafEntry %d: %v", i, err)
				}
			}
			n.UpdateChecksum()

			var vr tree.ValueLogReader = reader
			if !bounded {
				vr = &unboundedOnlyBatchReader{inner: reader}
			}
			tr := tree.New(p, vr, rootID)
			it := tr.Iterator(nil, nil)
			defer func() { _ = it.Close() }()

			idx := 0
			for ; it.Valid(); it.Next() {
				if !bytes.Equal(it.UnsafeValue(), expected[idx]) {
					t.Fatalf("entry %d mismatch", idx)
				}
				idx++
			}
			if err := it.Error(); err != nil {
				t.Fatalf("iterator error: %v", err)
			}
			if idx != len(expected) {
				t.Fatalf("read %d entries, want %d", idx, len(expected))
			}
			for i, sz := range reader.batchSizes {
				if sz > 2 {
					t.Fatalf("compressed grouped batch[%d] materialized %d > 2 values (all=%v)", i, sz, reader.batchSizes)
				}
			}
		})
	}
}
