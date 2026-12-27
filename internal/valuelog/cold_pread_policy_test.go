package valuelog

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/rootpublication"
	templ "treedb.dev/internal/template"
)

type bytesCountingReaderAt struct {
	r         io.ReaderAt
	calls     atomic.Int64
	bytesRead atomic.Int64
}

func (c *bytesCountingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.calls.Add(1)
	n, err := c.r.ReadAt(p, off)
	if n > 0 {
		c.bytesRead.Add(int64(n))
	}
	return n, err
}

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
	if err := cw.Sync(); err != nil {
		_ = cw.Close()
		t.Fatalf("Sync(cold): %v", err)
	}
	coldInfo, err := os.Stat(coldPath)
	if err != nil {
		_ = cw.Close()
		t.Fatalf("Stat(cold): %v", err)
	}
	coldHint := RIDWatermarkEntry{
		WriterToken:     cw.HandoffToken(),
		RelPath:         RIDWatermarkSegmentRelPath(coldPath),
		Size:            coldInfo.Size(),
		ModTimeUnixNano: coldInfo.ModTime().UnixNano(),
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
	if coldFile.reopenedColdPrefixBytes() != coldInfo.Size() {
		t.Fatalf("reopenedColdPrefixBytes = %d, want %d", coldFile.reopenedColdPrefixBytes(), coldInfo.Size())
	}
	if data, _ := coldFile.mmapData.Load().([]byte); len(data) != 0 {
		t.Fatalf("cold reopened value segment should not eagerly mmap before new appends, got len=%d", len(data))
	}
	got, err := m.ReadAppend(coldPtr, nil)
	if err != nil || !bytes.Equal(got, bigVal) {
		t.Fatalf("ReadAppend(cold): err=%v match=%v", err, bytes.Equal(got, bigVal))
	}
	if data, _ := coldFile.mmapData.Load().([]byte); len(data) != 0 {
		t.Fatalf("cold reopened value segment mapped after pre-existing read, got len=%d", len(data))
	}
	if coldFile.totalMmapReadHits() != 0 || coldFile.mmapReadFallbackReadAt.Load() != 1 {
		t.Fatalf("cold pre-existing read expected hits=0 fallbacks=1, got hits=%d fallbacks=%d", coldFile.totalMmapReadHits(), coldFile.mmapReadFallbackReadAt.Load())
	}

	// 1b. Resuming appends on the same >=1 MiB segment must honor
	// CurrentWritableMmap for newly appended values while keeping pre-existing
	// cold offsets on exact-length pread64.
	pins := rootpublication.NewIdentityPinRegistry()
	defer pins.Close()
	resumed := ResumeWriter(coldPath, coldID, coldHint, pins)
	if resumed == nil {
		t.Fatalf("ResumeWriter(cold) returned nil")
	}
	newVal1 := bytes.Repeat([]byte("N"), 8<<10)
	newVal2 := bytes.Repeat([]byte("M"), 8<<10)
	newPtr1, err := resumed.Append(0, nil, 1001, newVal1)
	if err != nil {
		_ = resumed.Close()
		t.Fatalf("Append(resumed 1): %v", err)
	}
	newPtr2, err := resumed.Append(0, nil, 1002, newVal2)
	if err != nil {
		_ = resumed.Close()
		t.Fatalf("Append(resumed 2): %v", err)
	}
	if err := resumed.Close(); err != nil {
		t.Fatalf("Close(resumed): %v", err)
	}

	gotNew1, err := m.ReadAppend(newPtr1, nil)
	if err != nil || !bytes.Equal(gotNew1, newVal1) {
		t.Fatalf("ReadAppend(resumed new1): err=%v match=%v", err, bytes.Equal(gotNew1, newVal1))
	}
	if data, _ := coldFile.mmapData.Load().([]byte); len(data) == 0 {
		t.Fatalf("expected resumed currentWritable segment to map after newly appended read")
	}
	if hits, fallbacks := coldFile.totalMmapReadHits(), coldFile.mmapReadFallbackReadAt.Load(); hits != 1 || fallbacks != 1 {
		t.Fatalf("resumed new1 read expected hits=1 fallbacks=1, got hits=%d fallbacks=%d", hits, fallbacks)
	}

	gotNew2, _, err := m.ReadUnsafeTo(newPtr2, nil)
	if err != nil || !bytes.Equal(gotNew2, newVal2) {
		t.Fatalf("ReadUnsafeTo(resumed new2): err=%v match=%v", err, bytes.Equal(gotNew2, newVal2))
	}
	if hits, fallbacks := coldFile.totalMmapReadHits(), coldFile.mmapReadFallbackReadAt.Load(); hits != 2 || fallbacks != 1 {
		t.Fatalf("resumed new2 read expected hits=2 fallbacks=1, got hits=%d fallbacks=%d", hits, fallbacks)
	}

	// Pre-existing cold offsets still stay on exact-length pread64 even after
	// the resumed segment has mapped newly appended bytes.
	gotColdAgain, err := m.ReadAppend(coldPtr, nil)
	if err != nil || !bytes.Equal(gotColdAgain, bigVal) {
		t.Fatalf("ReadAppend(cold again): err=%v match=%v", err, bytes.Equal(gotColdAgain, bigVal))
	}
	if hits, fallbacks := coldFile.totalMmapReadHits(), coldFile.mmapReadFallbackReadAt.Load(); hits != 2 || fallbacks != 2 {
		t.Fatalf("pre-existing cold offset after resume expected hits=2 fallbacks=2, got hits=%d fallbacks=%d", hits, fallbacks)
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
	if freshFile.reopenedColdPrefixBytes() != 0 {
		t.Fatalf("fresh segment opened at 0 bytes should have reopenedColdPrefixBytes=0, got %d", freshFile.reopenedColdPrefixBytes())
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
	// must issue exactly 1 ReadAt on verified grouped compressed frames.
	// Unchecked reads probe 32B header+frameHeader on an unknown frame (so plain
	// frames remain sparse) and then use 1 exact-length ReadAt once known-encoded
	// or when batch-reading multiple values from the same grouped frame.
	for _, verifyCRC := range []bool{true, false} {
		f, cr := makeCountingFile(rawBytes)
		f.setGroupedFrameCacheEntries(0)
		wantPointCalls := int64(1)
		if !verifyCRC {
			wantPointCalls = 2
		}

		cr.calls.Store(0)
		got, err := f.Read(ptrs[0], verifyCRC)
		if err != nil || !bytes.Equal(got, want[0]) {
			t.Fatalf("Read(verify=%v): err=%v match=%v", verifyCRC, err, bytes.Equal(got, want[0]))
		}
		if calls := cr.calls.Load(); calls != wantPointCalls {
			t.Fatalf("Read(verify=%v) ReadAt calls=%d, want %d", verifyCRC, calls, wantPointCalls)
		}

		cr.calls.Store(0)
		got, err = f.ReadUnsafe(ptrs[1], verifyCRC)
		if err != nil || !bytes.Equal(got, want[1]) {
			t.Fatalf("ReadUnsafe(verify=%v): err=%v match=%v", verifyCRC, err, bytes.Equal(got, want[1]))
		}
		if calls := cr.calls.Load(); calls != wantPointCalls {
			t.Fatalf("ReadUnsafe(verify=%v) ReadAt calls=%d, want %d", verifyCRC, calls, wantPointCalls)
		}

		cr.calls.Store(0)
		dst := make([]byte, 0, len(want[2]))
		got, usedDst, err := f.ReadUnsafeTo(ptrs[2], verifyCRC, dst)
		if err != nil || !usedDst || !bytes.Equal(got, want[2]) {
			t.Fatalf("ReadUnsafeTo(verify=%v): err=%v usedDst=%v match=%v", verifyCRC, err, usedDst, bytes.Equal(got, want[2]))
		}
		if calls := cr.calls.Load(); calls != wantPointCalls {
			t.Fatalf("ReadUnsafeTo(verify=%v) ReadAt calls=%d, want %d", verifyCRC, calls, wantPointCalls)
		}

		cr.calls.Store(0)
		got, err = f.ReadAppend(ptrs[3], verifyCRC, nil)
		if err != nil || !bytes.Equal(got, want[3]) {
			t.Fatalf("ReadAppend(verify=%v): err=%v match=%v", verifyCRC, err, bytes.Equal(got, want[3]))
		}
		if calls := cr.calls.Load(); calls != wantPointCalls {
			t.Fatalf("ReadAppend(verify=%v) ReadAt calls=%d, want %d", verifyCRC, calls, wantPointCalls)
		}

		if !verifyCRC {
			// Now that ReadAppend knows this frame is encoded, subsequent reads
			// (even with groupedFrameCache disabled) use 1 exact-length ReadAt.
			cr.calls.Store(0)
			got, err = f.ReadAppend(ptrs[4], false, nil)
			if err != nil || !bytes.Equal(got, want[4]) {
				t.Fatalf("ReadAppend(known-encoded): err=%v match=%v", err, bytes.Equal(got, want[4]))
			}
			if calls := cr.calls.Load(); calls != 1 {
				t.Fatalf("ReadAppend(known-encoded) ReadAt calls=%d, want 1", calls)
			}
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

func TestUncheckedPlainGroupedFrame_PreservesSparseBytesRead(t *testing.T) {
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
	// Disable compression so the grouped frame is written plain (unencoded)
	// while keeping total record length well under maxUnverifiedGroupedSinglePreadBytes (256 KiB).
	w.SetBlockCompression(BlockCodecSnappy, false)

	const (
		k          = 16
		smallCount = 4
		smallLen   = 64
		largeLen   = 4 << 10
	)
	records := make([]Record, k)
	want := make([][]byte, k)
	for i := range records {
		var v []byte
		if i < smallCount {
			v = bytes.Repeat([]byte{byte('a' + i)}, smallLen)
		} else {
			v = bytes.Repeat([]byte{byte('A' + i)}, largeLen)
		}
		records[i] = Record{RID: uint64(i + 1), Value: v}
		want[i] = v
	}
	ptrs, stats, err := w.AppendFrameWithStatsInto(0, nil, records, make([]page.ValuePtr, k))
	if err != nil {
		_ = w.Close()
		t.Fatalf("AppendFrame: %v", err)
	}
	if stats.Kept {
		_ = w.Close()
		t.Fatalf("expected plain (uncompressed) grouped frame")
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	rawBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	fullRecordLen := int64(page.ValuePtrRecordLength(ptrs[0]) + 4)
	if fullRecordLen < 40<<10 || fullRecordLen > maxUnverifiedGroupedSinglePreadBytes {
		t.Fatalf("unexpected plain frame record size %d (want 40KiB..256KiB)", fullRecordLen)
	}

	makeBytesCountingFile := func() (*File, *bytesCountingReaderAt) {
		cr := &bytesCountingReaderAt{r: bytes.NewReader(rawBytes)}
		f := &File{
			ID:                        fileID,
			Path:                      path,
			remote:                    &remoteSegmentSource{reader: cr},
			groupedFrameCacheEntries:  8,
			groupedFrameCacheMaxRaw:   defaultGroupedFrameCacheMaxRawBytes,
			groupedFrameCacheMaxBytes: defaultGroupedFrameCacheMaxBytes,
			templateDecodeOpts:        templ.DecodeOptions{},
		}
		f.cacheStart.Store(-1)
		f.mmapData.Store([]byte(nil))
		return f, cr
	}

	// 1. Repeated ReadAppend(!verifyCRC) of small values in a ~49 KiB plain
	// grouped frame must stay sparse: first read pulls header+metadata+value,
	// subsequent reads hit the plain prefix cache and pull only header+value.
	f, cr := makeBytesCountingFile()
	prefixLen := int64(FrameHeaderSize + k*8 + (k+1)*4)
	got, err := f.ReadAppend(ptrs[0], false, nil)
	if err != nil || !bytes.Equal(got, want[0]) {
		t.Fatalf("ReadAppend(first plain): err=%v match=%v", err, bytes.Equal(got, want[0]))
	}
	firstBytes := cr.bytesRead.Load()
	wantFirstBytes := int64(HeaderSize) + prefixLen + smallLen
	if firstBytes != wantFirstBytes {
		t.Fatalf("ReadAppend(first plain) bytesRead=%d, want %d (full frame=%d)", firstBytes, wantFirstBytes, fullRecordLen)
	}

	var repeatedBytes int64
	for iter := 0; iter < 12; iter++ {
		idx := iter % smallCount
		cr.bytesRead.Store(0)
		got, err := f.ReadAppend(ptrs[idx], false, nil)
		if err != nil || !bytes.Equal(got, want[idx]) {
			t.Fatalf("ReadAppend(repeat %d idx=%d): err=%v match=%v", iter, idx, err, bytes.Equal(got, want[idx]))
		}
		n := cr.bytesRead.Load()
		if wantCached := int64(HeaderSize + smallLen); n != wantCached {
			t.Fatalf("ReadAppend(repeat %d idx=%d) bytesRead=%d, want %d (full frame=%d)", iter, idx, n, wantCached, fullRecordLen)
		}
		repeatedBytes += n
	}
	if total := firstBytes + repeatedBytes; total >= fullRecordLen/10 {
		t.Fatalf("total bytes read across 13 small plain reads = %d, want << %d", total, fullRecordLen)
	}

	// 2. Unchecked Read / ReadUnsafe / ReadUnsafeTo on the same plain frame must
	// also remain sparse and never read the full ~49 KiB record.
	for name, fn := range map[string]func(*File, page.ValuePtr) ([]byte, error){
		"Read": func(f *File, ptr page.ValuePtr) ([]byte, error) {
			return f.Read(ptr, false)
		},
		"ReadUnsafe": func(f *File, ptr page.ValuePtr) ([]byte, error) {
			return f.ReadUnsafe(ptr, false)
		},
		"ReadUnsafeTo": func(f *File, ptr page.ValuePtr) ([]byte, error) {
			v, _, err := f.ReadUnsafeTo(ptr, false, nil)
			return v, err
		},
	} {
		fp, crp := makeBytesCountingFile()
		v, err := fn(fp, ptrs[1])
		if err != nil || !bytes.Equal(v, want[1]) {
			t.Fatalf("%s(plain, verify=false): err=%v match=%v", name, err, bytes.Equal(v, want[1]))
		}
		if b := crp.bytesRead.Load(); b >= 2<<10 {
			t.Fatalf("%s(plain, verify=false) read %d bytes (full frame=%d), expected sparse read < 2 KiB", name, b, fullRecordLen)
		}
	}

	// 3. Verified (verifyCRC=true) reads on the same plain grouped frame must
	// still issue exactly 1 exact-length ReadAt.
	fv, crv := makeBytesCountingFile()
	got, err = fv.ReadAppend(ptrs[2], true, nil)
	if err != nil || !bytes.Equal(got, want[2]) {
		t.Fatalf("ReadAppend(plain, verify=true): err=%v match=%v", err, bytes.Equal(got, want[2]))
	}
	if calls, b := crv.calls.Load(), crv.bytesRead.Load(); calls != 1 || b != fullRecordLen {
		t.Fatalf("ReadAppend(plain, verify=true) calls=%d bytes=%d, want calls=1 bytes=%d", calls, b, fullRecordLen)
	}
}

func TestReopenedColdValueSegment_COWGroupedAndSequentialBypassMmap(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	dir := t.TempDir()

	// Create a >= 1 MiB value segment whose opening records include a grouped
	// frame so we can exercise COW, grouped batch fallback, and SequentialReader
	// against the pre-existing cold prefix.
	coldID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(cold): %v", err)
	}
	coldPath := SegmentPath(dir, coldID)
	cw, err := NewWriter(coldPath, coldID)
	if err != nil {
		t.Fatalf("NewWriter(cold): %v", err)
	}
	cw.SetBlockCompression(BlockCodecSnappy, true)
	groupedRecs := make([]Record, 4)
	groupedWant := make([][]byte, 4)
	for i := range groupedRecs {
		v := bytes.Repeat([]byte(fmt.Sprintf("cold-grouped-%02d-", i)), 128)
		groupedRecs[i] = Record{RID: uint64(i + 1), Value: v}
		groupedWant[i] = v
	}
	groupedPtrs, _, err := cw.AppendFrameWithStatsInto(0, nil, groupedRecs, make([]page.ValuePtr, 4))
	if err != nil {
		_ = cw.Close()
		t.Fatalf("AppendFrame(cold): %v", err)
	}
	cw.SetBlockCompression(BlockCodecSnappy, false)
	bigVal := bytes.Repeat([]byte("P"), 64<<10)
	var coldPtr page.ValuePtr
	for i := 0; i < 20; i++ {
		coldPtr, err = cw.Append(0, nil, uint64(100+i), bigVal)
		if err != nil {
			_ = cw.Close()
			t.Fatalf("Append(cold %d): %v", i, err)
		}
	}
	if err := cw.Sync(); err != nil {
		_ = cw.Close()
		t.Fatalf("Sync(cold): %v", err)
	}
	coldInfo, err := os.Stat(coldPath)
	if err != nil {
		_ = cw.Close()
		t.Fatalf("Stat(cold): %v", err)
	}
	coldHint := RIDWatermarkEntry{
		WriterToken:     cw.HandoffToken(),
		RelPath:         RIDWatermarkSegmentRelPath(coldPath),
		Size:            coldInfo.Size(),
		ModTimeUnixNano: coldInfo.ModTime().UnixNano(),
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
		t.Fatalf("PromoteCurrentWritable: %v", err)
	}
	f := m.files[coldID]
	if data, _ := f.mmapData.Load().([]byte); len(data) != 0 {
		t.Fatalf("expected unmapped cold reopened segment before append, got len=%d", len(data))
	}

	cowLimits := COWReadLimits{
		MaxRecordBytes: 1 << 20,
		MaxRawBytes:    1 << 20,
		MaxValueBytes:  1 << 20,
	}

	// 1. Before any append creates a mapping, cold-prefix COW reads must not
	// create a mapping via cowLoadMappedData or cowMappedRecordRange.
	if data, _ := f.cowLoadMappedData(coldPtr); data != nil {
		t.Fatalf("cowLoadMappedData returned mapping for cold offset before append")
	}
	if mapped := f.cowMappedRecordRange(coldPtr, cowLimits, uint64(page.ValuePtrRecordLength(coldPtr))+4); mapped != nil {
		t.Fatalf("cowMappedRecordRange returned mapping for cold offset before append")
	}
	beforeFallbacks := f.mmapReadFallbackReadAt.Load()
	shape, _, fromMmap, err := f.InspectCOWRecordInto(coldPtr, cowLimits, nil)
	if err != nil || fromMmap {
		t.Fatalf("InspectCOWRecordInto(cold, pre-map): err=%v fromMmap=%v", err, fromMmap)
	}
	if data, _ := f.mmapData.Load().([]byte); len(data) != 0 {
		t.Fatalf("cold COW read must not create mmap before append, got len=%d", len(data))
	}
	if f.totalMmapReadHits() != 0 || f.mmapReadFallbackReadAt.Load() <= beforeFallbacks {
		t.Fatalf("cold COW read expected 0 mmap hits and fallback increment, got hits=%d fallbacks=%d->%d", f.totalMmapReadHits(), beforeFallbacks, f.mmapReadFallbackReadAt.Load())
	}

	// Resume appends so a read of the newly appended record maps the segment.
	pins := rootpublication.NewIdentityPinRegistry()
	defer pins.Close()
	resumed := ResumeWriter(coldPath, coldID, coldHint, pins)
	if resumed == nil {
		t.Fatalf("ResumeWriter returned nil")
	}
	newVal := bytes.Repeat([]byte("Q"), 8<<10)
	newPtr, err := resumed.Append(0, nil, 9001, newVal)
	if err != nil {
		_ = resumed.Close()
		t.Fatalf("Append(new): %v", err)
	}
	if err := resumed.Close(); err != nil {
		t.Fatalf("Close(resumed): %v", err)
	}
	if got, err := m.ReadAppend(newPtr, nil); err != nil || !bytes.Equal(got, newVal) {
		t.Fatalf("ReadAppend(new): err=%v match=%v", err, bytes.Equal(got, newVal))
	}
	if data, _ := f.mmapData.Load().([]byte); len(data) == 0 {
		t.Fatalf("expected resumed segment to be mapped after reading newly appended record")
	}

	// 2. After mapping exists, cold-prefix COW reads must still bypass mmap.
	hitsBefore := f.totalMmapReadHits()
	fbBefore := f.mmapReadFallbackReadAt.Load()
	if data, _ := f.cowLoadMappedData(coldPtr); data != nil {
		t.Fatalf("cowLoadMappedData returned mapping for cold offset after append")
	}
	if mapped := f.cowMappedRecordRange(coldPtr, cowLimits, shape.RecordBytes); mapped != nil {
		t.Fatalf("cowMappedRecordRange returned mapping for cold offset after append")
	}
	_, _, fromMmap, err = f.InspectCOWRecordInto(coldPtr, cowLimits, nil)
	if err != nil || fromMmap {
		t.Fatalf("InspectCOWRecordInto(cold, post-map): err=%v fromMmap=%v", err, fromMmap)
	}
	if f.totalMmapReadHits() != hitsBefore || f.mmapReadFallbackReadAt.Load() <= fbBefore {
		t.Fatalf("post-map cold COW read touched mmap: hits=%d->%d fallbacks=%d->%d", hitsBefore, f.totalMmapReadHits(), fbBefore, f.mmapReadFallbackReadAt.Load())
	}

	// 3. Grouped batch fallback must bypass mmap for both windowed runs and
	// runs without a usable length hint.
	hitsBefore = f.totalMmapReadHits()
	fbBefore = f.mmapReadFallbackReadAt.Load()
	var win ReadAheadWindow
	dst := make([][]byte, 2)
	ok, err := f.readUnsafeAppendGroupedRecordBatchWithWindow(groupedPtrs[:2], true, dst, &win)
	if err != nil || !ok || !bytes.Equal(dst[0], groupedWant[0]) || !bytes.Equal(dst[1], groupedWant[1]) {
		t.Fatalf("windowed grouped batch cold read failed: ok=%v err=%v", ok, err)
	}
	if f.totalMmapReadHits() != hitsBefore || f.mmapReadFallbackReadAt.Load() <= fbBefore {
		t.Fatalf("windowed grouped batch touched mmap: hits=%d->%d fallbacks=%d->%d", hitsBefore, f.totalMmapReadHits(), fbBefore, f.mmapReadFallbackReadAt.Load())
	}

	noHintPtrs := []page.ValuePtr{groupedPtrs[2], groupedPtrs[3]}
	noHintPtrs[0].Length = page.ValuePtrMarkGrouped(0, page.ValuePtrSubIndex(groupedPtrs[2]))
	noHintPtrs[1].Length = page.ValuePtrMarkGrouped(0, page.ValuePtrSubIndex(groupedPtrs[3]))
	hitsBefore = f.totalMmapReadHits()
	fbBefore = f.mmapReadFallbackReadAt.Load()
	dst = make([][]byte, 2)
	ok, err = f.readUnsafeAppendGroupedRecordBatchWithWindow(noHintPtrs, true, dst, nil)
	if err != nil || !ok || !bytes.Equal(dst[0], groupedWant[2]) || !bytes.Equal(dst[1], groupedWant[3]) {
		t.Fatalf("no-hint grouped batch cold read failed: ok=%v err=%v", ok, err)
	}
	if f.totalMmapReadHits() != hitsBefore || f.mmapReadFallbackReadAt.Load() <= fbBefore {
		t.Fatalf("no-hint grouped batch touched mmap: hits=%d->%d fallbacks=%d->%d", hitsBefore, f.totalMmapReadHits(), fbBefore, f.mmapReadFallbackReadAt.Load())
	}

	// 4. SequentialReader must bypass mmap on cold grouped frames while
	// retaining its reader-local decoded-frame cache for sibling sub-indices.
	set := &Set{Files: map[uint32]*File{coldID: f}}
	sr := set.NewSequentialReader()
	defer sr.Close()
	hitsBefore = f.totalMmapReadHits()
	got0, err := sr.ReadAppend(groupedPtrs[0], nil)
	if err != nil || !bytes.Equal(got0, groupedWant[0]) {
		t.Fatalf("SequentialReader(0): err=%v match=%v", err, bytes.Equal(got0, groupedWant[0]))
	}
	if f.totalMmapReadHits() != hitsBefore {
		t.Fatalf("SequentialReader(cold) touched mmap: hits=%d->%d", hitsBefore, f.totalMmapReadHits())
	}
	if !sr.hasFrame || sr.frameStart != int64(groupedPtrs[0].Offset-valueLogRecordCRCPrefixBytes) {
		t.Fatalf("SequentialReader did not populate reader-local frame cache for cold grouped frame")
	}
	got1, err := sr.ReadAppend(groupedPtrs[1], nil)
	if err != nil || !bytes.Equal(got1, groupedWant[1]) {
		t.Fatalf("SequentialReader(1): err=%v match=%v", err, bytes.Equal(got1, groupedWant[1]))
	}
	if f.totalMmapReadHits() != hitsBefore {
		t.Fatalf("SequentialReader(1, cold cached) touched mmap: hits=%d->%d", hitsBefore, f.totalMmapReadHits())
	}
}

func TestReopenedColdValueSegment_NoWindowGroupedBatchMapsNewAppends(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("mmap unsupported on windows")
	}
	dir := t.TempDir()

	coldID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(cold): %v", err)
	}
	coldPath := SegmentPath(dir, coldID)
	cw, err := NewWriter(coldPath, coldID)
	if err != nil {
		t.Fatalf("NewWriter(cold): %v", err)
	}
	bigVal := bytes.Repeat([]byte("R"), 64<<10)
	for i := 0; i < 20; i++ {
		if _, err := cw.Append(0, nil, uint64(1+i), bigVal); err != nil {
			_ = cw.Close()
			t.Fatalf("Append(cold %d): %v", i, err)
		}
	}
	if err := cw.Sync(); err != nil {
		_ = cw.Close()
		t.Fatalf("Sync(cold): %v", err)
	}
	coldInfo, err := os.Stat(coldPath)
	if err != nil {
		_ = cw.Close()
		t.Fatalf("Stat(cold): %v", err)
	}
	coldHint := RIDWatermarkEntry{
		WriterToken:     cw.HandoffToken(),
		RelPath:         RIDWatermarkSegmentRelPath(coldPath),
		Size:            coldInfo.Size(),
		ModTimeUnixNano: coldInfo.ModTime().UnixNano(),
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
		t.Fatalf("PromoteCurrentWritable: %v", err)
	}
	f := m.files[coldID]
	if data, _ := f.mmapData.Load().([]byte); len(data) != 0 {
		t.Fatalf("expected unmapped cold reopened segment before append, got len=%d", len(data))
	}

	pins := rootpublication.NewIdentityPinRegistry()
	defer pins.Close()
	resumed := ResumeWriter(coldPath, coldID, coldHint, pins)
	if resumed == nil {
		t.Fatalf("ResumeWriter returned nil")
	}
	resumed.SetBlockCompression(BlockCodecSnappy, true)
	newRecs := make([]Record, 4)
	newWant := make([][]byte, 4)
	for i := range newRecs {
		v := bytes.Repeat([]byte(fmt.Sprintf("new-grouped-%02d-", i)), 128)
		newRecs[i] = Record{RID: uint64(5000 + i), Value: v}
		newWant[i] = v
	}
	newPtrs, _, err := resumed.AppendFrameWithStatsInto(0, nil, newRecs, make([]page.ValuePtr, 4))
	if err != nil {
		_ = resumed.Close()
		t.Fatalf("AppendFrame(new): %v", err)
	}
	if err := resumed.Close(); err != nil {
		t.Fatalf("Close(resumed): %v", err)
	}

	// No-window grouped batch read of newly appended records (without any prior
	// point read warming the mapping) must map and serve via mmap.
	set := &Set{Files: map[uint32]*File{coldID: f}}
	hitsBefore := f.totalMmapReadHits()
	vals, err := set.ReadUnsafeAppendBatch(newPtrs[:2], nil)
	if err != nil || len(vals) != 2 || !bytes.Equal(vals[0], newWant[0]) || !bytes.Equal(vals[1], newWant[1]) {
		t.Fatalf("ReadUnsafeAppendBatch(new, first): err=%v len=%d", err, len(vals))
	}
	if data, _ := f.mmapData.Load().([]byte); len(data) == 0 {
		t.Fatalf("expected no-window grouped batch on newly appended records to map segment")
	}
	if f.totalMmapReadHits() <= hitsBefore {
		t.Fatalf("expected first no-window grouped batch to hit mmap after remap, hits=%d->%d", hitsBefore, f.totalMmapReadHits())
	}
	hitsBefore = f.totalMmapReadHits()
	vals, err = set.ReadUnsafeAppendBatch(newPtrs[2:], vals[:0])
	if err != nil || len(vals) != 2 || !bytes.Equal(vals[0], newWant[2]) || !bytes.Equal(vals[1], newWant[3]) {
		t.Fatalf("ReadUnsafeAppendBatch(new, second): err=%v len=%d", err, len(vals))
	}
	if f.totalMmapReadHits() <= hitsBefore {
		t.Fatalf("expected second no-window grouped batch to hit mmap, hits=%d->%d", hitsBefore, f.totalMmapReadHits())
	}
}
