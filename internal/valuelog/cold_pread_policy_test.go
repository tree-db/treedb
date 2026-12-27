package valuelog

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"testing"

	"treedb.dev/engine/page"
	templ "treedb.dev/internal/template"
)

func TestDefaultSealedValueLogUsesPreadWhileLeafRetainsMmapBudget(t *testing.T) {
	if MaxMappedSealedSegments != 0 {
		t.Fatalf("default MaxMappedSealedSegments = %d, want 0", MaxMappedSealedSegments)
	}
	if MaxMappedLeafSealedSegments != defaultMaxMappedLeafSealed || defaultMaxMappedLeafSealed != 512 {
		t.Fatalf("default MaxMappedLeafSealedSegments = %d (const %d), want 512", MaxMappedLeafSealedSegments, defaultMaxMappedLeafSealed)
	}

	dir := t.TempDir()
	valID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(val): %v", err)
	}
	valPath := SegmentPath(dir, valID)
	w, err := NewWriter(valPath, valID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	want := bytes.Repeat([]byte("sealed-value-pread-"), 64)
	ptr, err := w.Append(0, nil, 1, want)
	if err != nil {
		_ = w.Close()
		t.Fatalf("Append: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	m, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = m.Close() }()

	got, err := m.ReadAppend(ptr, nil)
	if err != nil {
		t.Fatalf("ReadAppend: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("ReadAppend mismatch")
	}
	f := m.files[valID]
	if data, _ := f.mmapData.Load().([]byte); len(data) != 0 {
		t.Fatalf("sealed value_vlog segment should not be mmapped by default, got len=%d", len(data))
	}
	if f.totalMmapReadHits() != 0 || f.mmapReadFallbackReadAt.Load() != 1 {
		t.Fatalf("expected 0 mmap hits and 1 ReadAt fallback, got hits=%d fallbacks=%d", f.totalMmapReadHits(), f.mmapReadFallbackReadAt.Load())
	}
}

func TestReopenedColdValueSegmentSkipsCurrentWritableMmapWhileFreshSegmentMaps(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	dir := t.TempDir()

	// 1. Pre-existing >= 1 MiB value segment on disk (discovered via NewManager).
	coldID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(cold): %v", err)
	}
	coldPath := SegmentPath(dir, coldID)
	cw, err := NewWriter(coldPath, coldID)
	if err != nil {
		t.Fatalf("NewWriter(cold): %v", err)
	}
	bigVal := bytes.Repeat([]byte("C"), 64<<10)
	var coldPtr page.ValuePtr
	for i := 0; i < 20; i++ {
		coldPtr, err = cw.Append(0, nil, uint64(i+1), bigVal)
		if err != nil {
			_ = cw.Close()
			t.Fatalf("Append(cold %d): %v", i, err)
		}
	}
	if err := cw.Close(); err != nil {
		t.Fatalf("Close(cold): %v", err)
	}

	m, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = m.Close() }()
	m.SetCurrentWritableMmapEnabled(true)

	if err := m.PromoteCurrentWritable(coldID); err != nil {
		t.Fatalf("PromoteCurrentWritable(cold): %v", err)
	}
	coldFile := m.files[coldID]
	if !coldFile.reopenedColdValueSegment {
		t.Fatalf("expected discovered >=1MiB value segment to mark reopenedColdValueSegment=true")
	}
	if data, _ := coldFile.mmapData.Load().([]byte); len(data) != 0 {
		t.Fatalf("cold reopened value segment should not be mmapped, got len=%d", len(data))
	}
	got, err := m.ReadAppend(coldPtr, nil)
	if err != nil || !bytes.Equal(got, bigVal) {
		t.Fatalf("ReadAppend(cold): err=%v match=%v", err, bytes.Equal(got, bigVal))
	}
	if data, _ := coldFile.mmapData.Load().([]byte); len(data) != 0 {
		t.Fatalf("cold reopened value segment mapped after read, got len=%d", len(data))
	}

	// 2. Fresh in-process value segment registered when created (< 1 MiB at open)
	// remains eligible for CurrentWritableMmap even after growing beyond 1 MiB.
	freshID, err := EncodeFileID(1, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(fresh): %v", err)
	}
	freshPath := SegmentPath(dir, freshID)
	fw, err := NewWriter(freshPath, freshID)
	if err != nil {
		t.Fatalf("NewWriter(fresh): %v", err)
	}
	if err := m.RegisterSegment(freshPath, freshID); err != nil {
		_ = fw.Close()
		t.Fatalf("RegisterSegment(fresh): %v", err)
	}
	if err := m.PromoteCurrentWritable(freshID); err != nil {
		_ = fw.Close()
		t.Fatalf("PromoteCurrentWritable(fresh): %v", err)
	}
	var freshPtr page.ValuePtr
	for i := 0; i < 20; i++ {
		freshPtr, err = fw.Append(0, nil, uint64(100+i), bigVal)
		if err != nil {
			_ = fw.Close()
			t.Fatalf("Append(fresh %d): %v", i, err)
		}
	}
	if err := fw.Close(); err != nil {
		t.Fatalf("Close(fresh): %v", err)
	}
	freshFile := m.files[freshID]
	if freshFile.reopenedColdValueSegment {
		t.Fatalf("fresh segment opened at 0 bytes should not be marked reopenedColdValueSegment")
	}
	if data, _ := freshFile.mmapData.Load().([]byte); len(data) == 0 {
		t.Fatalf("expected fresh currentWritable value segment to be mmapped")
	}
	gotFresh, err := m.ReadAppend(freshPtr, nil)
	if err != nil || !bytes.Equal(gotFresh, bigVal) {
		t.Fatalf("ReadAppend(fresh): err=%v match=%v", err, bytes.Equal(gotFresh, bigVal))
	}
	if freshFile.totalMmapReadHits() == 0 {
		t.Fatalf("expected fresh currentWritable segment read to hit mmap")
	}
}

func TestSinglePreadGroupedReadsAndBatch_OneReadAtAndCacheAndCorruption(t *testing.T) {
	dir := t.TempDir()
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	path := SegmentPath(dir, fileID)
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(BlockCodecSnappy, true)
	records := make([]Record, 8)
	want := make([][]byte, 8)
	for i := range records {
		v := bytes.Repeat([]byte(fmt.Sprintf("rec-%02d-payload-", i)), 64)
		records[i] = Record{RID: uint64(i + 1), Value: v}
		want[i] = v
	}
	ptrs, stats, err := w.AppendFrameWithStatsInto(0, nil, records, make([]page.ValuePtr, 8))
	if err != nil {
		_ = w.Close()
		t.Fatalf("AppendFrame: %v", err)
	}
	if !stats.Kept {
		_ = w.Close()
		t.Fatalf("expected compressed grouped frame")
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	rawBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	makeCountingFile := func(data []byte) (*File, *countingReaderAt) {
		cr := &countingReaderAt{r: bytes.NewReader(data)}
		f := &File{
			ID:                        fileID,
			Path:                      path,
			remote:                    &remoteSegmentSource{reader: cr},
			groupedFrameCacheEntries:  8,
			groupedFrameCacheMaxRaw:   defaultGroupedFrameCacheMaxRawBytes,
			groupedFrameCacheMaxBytes: defaultGroupedFrameCacheMaxBytes,
			templateDecodeOpts:        templ.DecodeOptions{},
		}
		f.mmapData.Store([]byte(nil))
		return f, cr
	}

	// 1. Every point read entrypoint (Read, ReadUnsafe, ReadUnsafeTo, ReadAppend)
	// must issue exactly 1 ReadAt on grouped compressed frames (both verified and unverified).
	for _, verifyCRC := range []bool{true, false} {
		f, cr := makeCountingFile(rawBytes)
		f.setGroupedFrameCacheEntries(0)

		cr.calls.Store(0)
		got, err := f.Read(ptrs[0], verifyCRC)
		if err != nil || !bytes.Equal(got, want[0]) {
			t.Fatalf("Read(verify=%v): err=%v match=%v", verifyCRC, err, bytes.Equal(got, want[0]))
		}
		if calls := cr.calls.Load(); calls != 1 {
			t.Fatalf("Read(verify=%v) ReadAt calls=%d, want 1", verifyCRC, calls)
		}

		cr.calls.Store(0)
		got, err = f.ReadUnsafe(ptrs[1], verifyCRC)
		if err != nil || !bytes.Equal(got, want[1]) {
			t.Fatalf("ReadUnsafe(verify=%v): err=%v match=%v", verifyCRC, err, bytes.Equal(got, want[1]))
		}
		if calls := cr.calls.Load(); calls != 1 {
			t.Fatalf("ReadUnsafe(verify=%v) ReadAt calls=%d, want 1", verifyCRC, calls)
		}

		cr.calls.Store(0)
		dst := make([]byte, 0, len(want[2]))
		got, usedDst, err := f.ReadUnsafeTo(ptrs[2], verifyCRC, dst)
		if err != nil || !usedDst || !bytes.Equal(got, want[2]) {
			t.Fatalf("ReadUnsafeTo(verify=%v): err=%v usedDst=%v match=%v", verifyCRC, err, usedDst, bytes.Equal(got, want[2]))
		}
		if calls := cr.calls.Load(); calls != 1 {
			t.Fatalf("ReadUnsafeTo(verify=%v) ReadAt calls=%d, want 1", verifyCRC, calls)
		}

		cr.calls.Store(0)
		got, err = f.ReadAppend(ptrs[3], verifyCRC, nil)
		if err != nil || !bytes.Equal(got, want[3]) {
			t.Fatalf("ReadAppend(verify=%v): err=%v match=%v", verifyCRC, err, bytes.Equal(got, want[3]))
		}
		if calls := cr.calls.Load(); calls != 1 {
			t.Fatalf("ReadAppend(verify=%v) ReadAt calls=%d, want 1", verifyCRC, calls)
		}

		// Multi-pointer batch targeting the same grouped record: exactly 1 ReadAt total.
		set := &Set{Files: map[uint32]*File{fileID: f}, disableReadChecksum: !verifyCRC}
		cr.calls.Store(0)
		batchPtrs := []page.ValuePtr{ptrs[4], ptrs[5], ptrs[6], ptrs[7]}
		vals, err := set.ReadUnsafeAppendBatch(batchPtrs, nil)
		if err != nil || len(vals) != 4 {
			t.Fatalf("ReadUnsafeAppendBatch(verify=%v): err=%v len=%d", verifyCRC, err, len(vals))
		}
		for i := range batchPtrs {
			if !bytes.Equal(vals[i], want[4+i]) {
				t.Fatalf("batch[%d] mismatch", i)
			}
		}
		if calls := cr.calls.Load(); calls != 1 {
			t.Fatalf("ReadUnsafeAppendBatch(verify=%v) ReadAt calls=%d, want 1", verifyCRC, calls)
		}
	}

	// 2. ReadUnsafeTo with verifyCRC=true populates and hits groupedFrameCache on sibling sub-indices.
	fCache, crCache := makeCountingFile(rawBytes)
	dst := make([]byte, 0, len(want[0]))
	got, usedDst, err := fCache.ReadUnsafeTo(ptrs[0], true, dst)
	if err != nil || !usedDst || !bytes.Equal(got, want[0]) {
		t.Fatalf("ReadUnsafeTo cache warm: err=%v usedDst=%v", err, usedDst)
	}
	if _, _, entries, _ := fCache.groupedFrameCacheStats(); entries != 1 {
		t.Fatalf("expected groupedFrameCache entries=1, got %d", entries)
	}
	got, usedDst, err = fCache.ReadUnsafeTo(ptrs[1], true, dst[:0])
	if err != nil || !usedDst || !bytes.Equal(got, want[1]) {
		t.Fatalf("ReadUnsafeTo cache hit: err=%v usedDst=%v", err, usedDst)
	}
	if hits, _, _, _ := fCache.groupedFrameCacheStats(); hits != 1 {
		t.Fatalf("expected groupedFrameCache hits=1, got %d", hits)
	}
	if calls := crCache.calls.Load(); calls != 2 {
		t.Fatalf("verified ReadUnsafeTo should read exact frame once per call to verify CRC, got %d", calls)
	}

	// 3. RecordLength hint mismatch (oversized past EOF, too small, or wrong length) -> ErrCorrupt.
	fHint, _ := makeCountingFile(rawBytes)
	for name, badLen := range map[string]uint32{
		"oversized_past_eof": uint32(1 << 20),
		"undersized":         uint32(headerWithoutCRC + FrameHeaderSize),
		"off_by_one":         page.ValuePtrRecordLength(ptrs[0]) - 1,
	} {
		badPtr := ptrs[0]
		badPtr.Length = page.ValuePtrMarkGrouped(badLen, 0)
		if _, err := fHint.ReadAppend(badPtr, true, nil); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("hint %s ReadAppend err=%v, want ErrCorrupt", name, err)
		}
		if _, _, err := fHint.ReadUnsafeTo(badPtr, true, nil); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("hint %s ReadUnsafeTo err=%v, want ErrCorrupt", name, err)
		}
		set := &Set{Files: map[uint32]*File{fileID: fHint}}
		badPtr1 := ptrs[1]
		badPtr1.Length = page.ValuePtrMarkGrouped(badLen, 1)
		if _, err := set.ReadUnsafeAppendBatch([]page.ValuePtr{badPtr, badPtr1}, nil); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("hint %s ReadUnsafeAppendBatch err=%v, want ErrCorrupt", name, err)
		}
	}

	// 4. CRC corruption in header and payload detected on single-pread point & batch paths.
	for name, offset := range map[string]int{
		"header_flags": int(ptrs[0].Offset-4) + 5,
		"payload_byte": int(ptrs[0].Offset-4) + HeaderSize + FrameHeaderSize + 1,
	} {
		corrupt := append([]byte(nil), rawBytes...)
		corrupt[offset] ^= 0xff
		fc, _ := makeCountingFile(corrupt)
		if _, err := fc.ReadAppend(ptrs[0], true, nil); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("corrupt %s ReadAppend err=%v, want ErrCorrupt", name, err)
		}
		if _, _, err := fc.ReadUnsafeTo(ptrs[0], true, nil); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("corrupt %s ReadUnsafeTo err=%v, want ErrCorrupt", name, err)
		}
		set := &Set{Files: map[uint32]*File{fileID: fc}}
		if _, err := set.ReadUnsafeAppendBatch([]page.ValuePtr{ptrs[0], ptrs[1]}, nil); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("corrupt %s ReadUnsafeAppendBatch err=%v, want ErrCorrupt", name, err)
		}
	}

	// 5. Concurrent readers under -race across all single-pread entrypoints.
	fConc, _ := makeCountingFile(rawBytes)
	setConc := &Set{Files: map[uint32]*File{fileID: fConc}}
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			scratch := make([]byte, 0, len(want[0]))
			var batchDst [][]byte
			for iter := 0; iter < 50; iter++ {
				idx := (id + iter) % len(ptrs)
				switch iter % 5 {
				case 0:
					v, err := fConc.Read(ptrs[idx], true)
					if err != nil || !bytes.Equal(v, want[idx]) {
						errCh <- fmt.Errorf("Read mismatch: %v", err)
						return
					}
				case 1:
					v, err := fConc.ReadUnsafe(ptrs[idx], true)
					if err != nil || !bytes.Equal(v, want[idx]) {
						errCh <- fmt.Errorf("ReadUnsafe mismatch: %v", err)
						return
					}
				case 2:
					v, _, err := fConc.ReadUnsafeTo(ptrs[idx], true, scratch[:0])
					if err != nil || !bytes.Equal(v, want[idx]) {
						errCh <- fmt.Errorf("ReadUnsafeTo mismatch: %v", err)
						return
					}
				case 3:
					v, err := fConc.ReadAppend(ptrs[idx], true, scratch[:0])
					if err != nil || !bytes.Equal(v, want[idx]) {
						errCh <- fmt.Errorf("ReadAppend mismatch: %v", err)
						return
					}
				case 4:
					var err error
					batchDst, err = setConc.ReadUnsafeAppendBatch([]page.ValuePtr{ptrs[0], ptrs[3], ptrs[7]}, batchDst)
					if err != nil || !bytes.Equal(batchDst[0], want[0]) || !bytes.Equal(batchDst[1], want[3]) || !bytes.Equal(batchDst[2], want[7]) {
						errCh <- fmt.Errorf("ReadUnsafeAppendBatch mismatch: %v", err)
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}
