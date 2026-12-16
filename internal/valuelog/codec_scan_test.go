package valuelog

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"path/filepath"
	"sync"
	"testing"
	"unsafe"

	"treedb.dev/engine/page"
)

func TestFileSizeofUnchanged(t *testing.T) {
	if unsafe.Sizeof(uintptr(0)) != 8 {
		t.Skip("64-bit layout assertion")
	}
	const want = 3128
	if got := unsafe.Sizeof(File{}); got != want {
		t.Fatalf("unsafe.Sizeof(File{}) = %d, want %d (packed fields must stay inside existing alignment holes)", got, want)
	}
}

func writeTestBlockCodecSegmentBytes(t *testing.T, codec BlockCodec, compress bool, values [][]byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := NewWriterWithSink(&buf, page.ValueLogFileID(1))
	w.SetBlockCompression(codec, compress)
	w.SetEncodeSampleStride(0)
	recs := make([]Record, len(values))
	for i, v := range values {
		recs[i] = Record{RID: uint64(i + 1), Value: v}
	}
	dst := make([]page.ValuePtr, len(recs))
	if _, _, err := w.AppendFrameWithStatsInto(0, nil, recs, dst); err != nil {
		t.Fatalf("AppendFrameWithStatsInto(codec=%v compress=%v): %v", codec, compress, err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush(codec=%v compress=%v): %v", codec, compress, err)
	}
	return buf.Bytes()
}

func TestReaderAtHasBlockCodecFrames(t *testing.T) {
	compressible := [][]byte{
		bytes.Repeat([]byte("alpha-beta-gamma-delta-0123456789-"), 128),
		bytes.Repeat([]byte("epsilon-zeta-eta-theta-9876543210-"), 128),
	}

	codecs := []BlockCodec{
		BlockCodecMinLZ,
		BlockCodecZSTD,
		BlockCodecLZ4,
		BlockCodecSnappy,
	}

	for _, written := range codecs {
		data := writeTestBlockCodecSegmentBytes(t, written, true, compressible)
		r := bytes.NewReader(data)
		for _, target := range codecs {
			got := ReaderAtHasBlockCodecFrames(r, int64(len(data)), target)
			want := written == target
			if got != want {
				t.Fatalf("written=%v target=%v: got %v, want %v", written, target, got, want)
			}
		}
	}

	// Uncompressed/raw grouped frame must report false for every compressed codec.
	rawData := writeTestBlockCodecSegmentBytes(t, BlockCodecMinLZ, false, compressible)
	rawReader := bytes.NewReader(rawData)
	for _, target := range codecs {
		if ReaderAtHasBlockCodecFrames(rawReader, int64(len(rawData)), target) {
			t.Fatalf("uncompressed segment reported true for codec %v", target)
		}
	}

	// Mixed frames: ZSTD followed by MinLZ should detect both ZSTD and MinLZ, not LZ4.
	zstdData := writeTestBlockCodecSegmentBytes(t, BlockCodecZSTD, true, compressible)
	minlzData := writeTestBlockCodecSegmentBytes(t, BlockCodecMinLZ, true, compressible)
	mixed := append(append([]byte(nil), zstdData...), minlzData...)
	mixedReader := bytes.NewReader(mixed)
	if !ReaderAtHasBlockCodecFrames(mixedReader, int64(len(mixed)), BlockCodecZSTD) {
		t.Fatal("mixed ZSTD+MinLZ segment did not detect ZSTD")
	}
	if !ReaderAtHasBlockCodecFrames(mixedReader, int64(len(mixed)), BlockCodecMinLZ) {
		t.Fatal("mixed ZSTD+MinLZ segment did not detect MinLZ")
	}
	if ReaderAtHasBlockCodecFrames(mixedReader, int64(len(mixed)), BlockCodecLZ4) {
		t.Fatal("mixed ZSTD+MinLZ segment falsely detected LZ4")
	}

	// Nil reader, empty, truncated record/frame headers, torn tail, unknown version.
	if ReaderAtHasBlockCodecFrames(nil, 1024, BlockCodecMinLZ) {
		t.Fatal("nil reader returned true")
	}
	if ReaderAtHasBlockCodecFrames(bytes.NewReader(nil), 0, BlockCodecMinLZ) {
		t.Fatal("empty reader returned true")
	}
	if ReaderAtHasBlockCodecFrames(bytes.NewReader(minlzData[:HeaderSize-1]), int64(HeaderSize-1), BlockCodecMinLZ) {
		t.Fatal("truncated record header returned true")
	}
	if ReaderAtHasBlockCodecFrames(bytes.NewReader(minlzData[:HeaderSize+FrameHeaderSize-1]), int64(HeaderSize+FrameHeaderSize-1), BlockCodecMinLZ) {
		t.Fatal("truncated frame header returned true")
	}
	// Torn body (size smaller than declared bodyLen).
	if ReaderAtHasBlockCodecFrames(bytes.NewReader(minlzData[:len(minlzData)-1]), int64(len(minlzData)-1), BlockCodecMinLZ) {
		t.Fatal("torn record body returned true")
	}
	// Corrupt version byte.
	badVer := append([]byte(nil), minlzData...)
	badVer[4] = Version + 1
	if ReaderAtHasBlockCodecFrames(bytes.NewReader(badVer), int64(len(badVer)), BlockCodecMinLZ) {
		t.Fatal("unknown version returned true")
	}
	// Corrupt oversized bodyLen in header.
	badLen := append([]byte(nil), minlzData...)
	binary.LittleEndian.PutUint32(badLen[16:20], uint32(len(badLen)+100))
	if ReaderAtHasBlockCodecFrames(bytes.NewReader(badLen), int64(len(badLen)), BlockCodecMinLZ) {
		t.Fatal("out-of-bounds bodyLen returned true")
	}
}

func TestFileCachedSealedHasMinLZ(t *testing.T) {
	var nilFile *File
	if has, known := nilFile.CachedSealedHasMinLZ(); has || known {
		t.Fatalf("nil File.CachedSealedHasMinLZ() = (%v, %v), want (false, false)", has, known)
	}
	nilFile.SetCachedSealedHasMinLZ(true)

	f := &File{}
	// Writable segment must never latch.
	f.currentWritable.Store(true)
	if !f.IsCurrentWritable() {
		t.Fatal("expected IsCurrentWritable() == true")
	}
	f.SetCachedSealedHasMinLZ(true)
	if has, known := f.CachedSealedHasMinLZ(); has || known {
		t.Fatalf("writable File.CachedSealedHasMinLZ() = (%v, %v), want (false, false)", has, known)
	}

	// Transition writable -> sealed: still uncached until explicitly set.
	f.currentWritable.Store(false)
	if has, known := f.CachedSealedHasMinLZ(); has || known {
		t.Fatalf("newly sealed File.CachedSealedHasMinLZ() = (%v, %v), want (false, false)", has, known)
	}
	f.SetCachedSealedHasMinLZ(true)
	if has, known := f.CachedSealedHasMinLZ(); !has || !known {
		t.Fatalf("latched sealed File.CachedSealedHasMinLZ() = (%v, %v), want (true, true)", has, known)
	}

	// Verify false also latches cleanly.
	f2 := &File{}
	f2.SetCachedSealedHasMinLZ(false)
	if has, known := f2.CachedSealedHasMinLZ(); has || !known {
		t.Fatalf("latched false sealed File.CachedSealedHasMinLZ() = (%v, %v), want (false, true)", has, known)
	}

	// Concurrent race test on sealed File.
	var wg sync.WaitGroup
	fRace := &File{}
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				fRace.SetCachedSealedHasMinLZ(true)
				if has, known := fRace.CachedSealedHasMinLZ(); known && !has {
					t.Errorf("goroutine %d observed known=true has=false", id)
				}
			}
		}(i)
	}
	wg.Wait()

	// Manager PromoteCurrentWritable clears any previously latched sealed state,
	// and DemoteCurrentWritable allows re-latching cleanly.
	dir := t.TempDir()
	segPath := filepath.Join(dir, "value-l0-000001.log")
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := NewWriter(segPath, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("writer.Close: %v", err)
	}
	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()
	set := mgr.CurrentSet()
	defer func() { _ = mgr.Release(set) }()
	vf := set.Files[fileID]
	if vf == nil {
		t.Fatalf("segment %d not found in manager", fileID)
	}
	vf.SetCachedSealedHasMinLZ(true)
	if has, known := vf.CachedSealedHasMinLZ(); !has || !known {
		t.Fatalf("pre-promote CachedSealedHasMinLZ() = (%v, %v), want (true, true)", has, known)
	}
	if err := mgr.PromoteCurrentWritable(fileID); err != nil {
		t.Fatalf("PromoteCurrentWritable: %v", err)
	}
	if has, known := vf.CachedSealedHasMinLZ(); has || known {
		t.Fatalf("promoted CachedSealedHasMinLZ() = (%v, %v), want (false, false)", has, known)
	}
	mgr.DemoteCurrentWritable(fileID)
	if has, known := vf.CachedSealedHasMinLZ(); has || known {
		t.Fatalf("post-demote CachedSealedHasMinLZ() = (%v, %v), want (false, false)", has, known)
	}
	vf.SetCachedSealedHasMinLZ(false)
	if has, known := vf.CachedSealedHasMinLZ(); has || !known {
		t.Fatalf("re-latched post-demote CachedSealedHasMinLZ() = (%v, %v), want (false, true)", has, known)
	}
}

type faultInjectReaderAt struct {
	inner     io.ReaderAt
	failUntil int
	calls     int
	err       error
}

func (f *faultInjectReaderAt) ReadAt(p []byte, off int64) (int, error) {
	f.calls++
	if f.calls <= f.failUntil {
		return 0, f.err
	}
	return f.inner.ReadAt(p, off)
}

func TestReaderAtHasBlockCodecFramesContext_TransientIOErrorAndCancel(t *testing.T) {
	compressible := [][]byte{
		bytes.Repeat([]byte("alpha-beta-gamma-delta-0123456789-"), 128),
		bytes.Repeat([]byte("epsilon-zeta-eta-theta-9876543210-"), 128),
	}
	minlzData := writeTestBlockCodecSegmentBytes(t, BlockCodecMinLZ, true, compressible)

	// 1. Transient I/O error must report complete=false and err!=nil so callers
	// do not cache a false negative, and a subsequent healthy scan must succeed.
	ioErr := errors.New("simulated transient EIO")
	faulty := &faultInjectReaderAt{
		inner:     bytes.NewReader(minlzData),
		failUntil: 1,
		err:       ioErr,
	}
	vf := &File{}
	has, complete, err := ReaderAtHasBlockCodecFramesContext(context.Background(), faulty, int64(len(minlzData)), BlockCodecMinLZ)
	if has || complete || !errors.Is(err, ioErr) {
		t.Fatalf("transient I/O scan = (has=%v complete=%v err=%v), want (false, false, %v)", has, complete, err, ioErr)
	}
	if complete {
		vf.SetCachedSealedHasMinLZ(has)
	}
	if cachedHas, known := vf.CachedSealedHasMinLZ(); cachedHas || known {
		t.Fatalf("transient error must not latch cache: got (%v, %v)", cachedHas, known)
	}

	// Subsequent healthy scan on the same reader discovers MinLZ and latches.
	has, complete, err = ReaderAtHasBlockCodecFramesContext(context.Background(), faulty, int64(len(minlzData)), BlockCodecMinLZ)
	if !has || !complete || err != nil {
		t.Fatalf("healthy retry scan = (has=%v complete=%v err=%v), want (true, true, nil)", has, complete, err)
	}
	vf.SetCachedSealedHasMinLZ(has)
	if cachedHas, known := vf.CachedSealedHasMinLZ(); !cachedHas || !known {
		t.Fatalf("healthy scan should latch (true, true), got (%v, %v)", cachedHas, known)
	}

	// 2. Canceled context must return (false, false, context.Canceled) without caching.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	has, complete, err = ReaderAtHasBlockCodecFramesContext(canceledCtx, bytes.NewReader(minlzData), int64(len(minlzData)), BlockCodecMinLZ)
	if has || complete || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled scan = (has=%v complete=%v err=%v), want (false, false, context.Canceled)", has, complete, err)
	}
}

func TestReaderAtHasAnyBlockCodecFrames(t *testing.T) {
	compressible := [][]byte{
		bytes.Repeat([]byte("alpha-beta-gamma-delta-0123456789-"), 128),
		bytes.Repeat([]byte("epsilon-zeta-eta-theta-9876543210-"), 128),
	}
	zstdData := writeTestBlockCodecSegmentBytes(t, BlockCodecZSTD, true, compressible)
	lz4Data := writeTestBlockCodecSegmentBytes(t, BlockCodecLZ4, true, compressible)
	minlzData := writeTestBlockCodecSegmentBytes(t, BlockCodecMinLZ, true, compressible)
	snappyData := writeTestBlockCodecSegmentBytes(t, BlockCodecSnappy, true, compressible)

	// Single-pass fast codec detection (LZ4 | MinLZ) matches LZ4 and MinLZ, not ZSTD or Snappy.
	if !ReaderAtHasAnyBlockCodecFrames(bytes.NewReader(lz4Data), int64(len(lz4Data)), BlockCodecLZ4, BlockCodecMinLZ) {
		t.Fatal("LZ4 segment not detected by LZ4|MinLZ scan")
	}
	if !ReaderAtHasAnyBlockCodecFrames(bytes.NewReader(minlzData), int64(len(minlzData)), BlockCodecLZ4, BlockCodecMinLZ) {
		t.Fatal("MinLZ segment not detected by LZ4|MinLZ scan")
	}
	if ReaderAtHasAnyBlockCodecFrames(bytes.NewReader(zstdData), int64(len(zstdData)), BlockCodecLZ4, BlockCodecMinLZ) {
		t.Fatal("ZSTD segment falsely detected by LZ4|MinLZ scan")
	}
	if ReaderAtHasAnyBlockCodecFrames(bytes.NewReader(snappyData), int64(len(snappyData)), BlockCodecLZ4, BlockCodecMinLZ) {
		t.Fatal("Snappy segment falsely detected by LZ4|MinLZ scan")
	}
	// Mixed ZSTD + MinLZ and ZSTD + LZ4 segments both match.
	mixedMinLZ := append(append([]byte(nil), zstdData...), minlzData...)
	if !ReaderAtHasAnyBlockCodecFrames(bytes.NewReader(mixedMinLZ), int64(len(mixedMinLZ)), BlockCodecLZ4, BlockCodecMinLZ) {
		t.Fatal("mixed ZSTD+MinLZ segment not detected by LZ4|MinLZ scan")
	}
	mixedLZ4 := append(append([]byte(nil), zstdData...), lz4Data...)
	if !ReaderAtHasAnyBlockCodecFrames(bytes.NewReader(mixedLZ4), int64(len(mixedLZ4)), BlockCodecLZ4, BlockCodecMinLZ) {
		t.Fatal("mixed ZSTD+LZ4 segment not detected by LZ4|MinLZ scan")
	}
	// Empty target list returns false, complete=true, err=nil.
	if has, complete, err := ReaderAtHasAnyBlockCodecFramesContext(context.Background(), bytes.NewReader(minlzData), int64(len(minlzData))); has || !complete || err != nil {
		t.Fatalf("empty targets = (has=%v complete=%v err=%v), want (false, true, nil)", has, complete, err)
	}
}

func TestFileCachedSealedHasFastBlockCodec(t *testing.T) {
	var nilFile *File
	if has, known := nilFile.CachedSealedHasFastBlockCodec(); has || known {
		t.Fatalf("nil File.CachedSealedHasFastBlockCodec() = (%v, %v), want (false, false)", has, known)
	}
	nilFile.SetCachedSealedHasFastBlockCodec(true)

	f := &File{}
	f.currentWritable.Store(true)
	f.SetCachedSealedHasFastBlockCodec(true)
	if has, known := f.CachedSealedHasFastBlockCodec(); has || known {
		t.Fatalf("writable File.CachedSealedHasFastBlockCodec() = (%v, %v), want (false, false)", has, known)
	}
	f.currentWritable.Store(false)
	if has, known := f.CachedSealedHasFastBlockCodec(); has || known {
		t.Fatalf("newly sealed File.CachedSealedHasFastBlockCodec() = (%v, %v), want (false, false)", has, known)
	}
	f.SetCachedSealedHasFastBlockCodec(true)
	if has, known := f.CachedSealedHasFastBlockCodec(); !has || !known {
		t.Fatalf("latched sealed File.CachedSealedHasFastBlockCodec() = (%v, %v), want (true, true)", has, known)
	}
	f2 := &File{}
	f2.SetCachedSealedHasFastBlockCodec(false)
	if has, known := f2.CachedSealedHasFastBlockCodec(); has || !known {
		t.Fatalf("latched false sealed File.CachedSealedHasFastBlockCodec() = (%v, %v), want (false, true)", has, known)
	}

	// PromoteCurrentWritable clears latched state; DemoteCurrentWritable allows re-latching.
	dir := t.TempDir()
	segPath := filepath.Join(dir, "value-l255-000001.log")
	fileID, err := EncodeFileID(255, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := NewWriter(segPath, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("writer.Close: %v", err)
	}
	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()
	set := mgr.CurrentSet()
	defer func() { _ = mgr.Release(set) }()
	vf := set.Files[fileID]
	if vf == nil {
		t.Fatalf("segment %d not found in manager", fileID)
	}
	vf.SetCachedSealedHasFastBlockCodec(true)
	if has, known := vf.CachedSealedHasFastBlockCodec(); !has || !known {
		t.Fatalf("pre-promote CachedSealedHasFastBlockCodec() = (%v, %v), want (true, true)", has, known)
	}
	if err := mgr.PromoteCurrentWritable(fileID); err != nil {
		t.Fatalf("PromoteCurrentWritable: %v", err)
	}
	if has, known := vf.CachedSealedHasFastBlockCodec(); has || known {
		t.Fatalf("promoted CachedSealedHasFastBlockCodec() = (%v, %v), want (false, false)", has, known)
	}
	mgr.DemoteCurrentWritable(fileID)
	if has, known := vf.CachedSealedHasFastBlockCodec(); has || known {
		t.Fatalf("post-demote CachedSealedHasFastBlockCodec() = (%v, %v), want (false, false)", has, known)
	}
	vf.SetCachedSealedHasFastBlockCodec(false)
	if has, known := vf.CachedSealedHasFastBlockCodec(); has || !known {
		t.Fatalf("re-latched post-demote CachedSealedHasFastBlockCodec() = (%v, %v), want (false, true)", has, known)
	}
}

func TestFileSealedCodecEpochRejectsStaleLatchAcrossPromoteDemote(t *testing.T) {
	dir := t.TempDir()
	segPath := filepath.Join(dir, "value-l255-000002.log")
	fileID, err := EncodeFileID(255, 2)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := NewWriter(segPath, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("writer.Close: %v", err)
	}
	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()
	set := mgr.CurrentSet()
	defer func() { _ = mgr.Release(set) }()
	vf := set.Files[fileID]
	if vf == nil {
		t.Fatalf("segment %d not found in manager", fileID)
	}

	// Capture initial sealed epoch before a concurrent promote->demote cycle.
	epochBefore, sealed := vf.SealedCodecEpoch()
	if !sealed {
		t.Fatal("expected sealed segment to return sealed=true")
	}

	// Promote marks file writable: SealedCodecEpoch returns (_, false) and
	// stale-epoch latch attempts are rejected.
	if err := mgr.PromoteCurrentWritable(fileID); err != nil {
		t.Fatalf("PromoteCurrentWritable: %v", err)
	}
	if _, ok := vf.SealedCodecEpoch(); ok {
		t.Fatal("expected writable segment SealedCodecEpoch() to return sealed=false")
	}
	if vf.SetCachedSealedHasFastBlockCodecIfEpoch(epochBefore, false) {
		t.Fatal("writable segment accepted fast-codec latch")
	}
	if vf.SetCachedSealedHasMinLZIfEpoch(epochBefore, false) {
		t.Fatal("writable segment accepted MinLZ latch")
	}

	// Demote seals the segment at a strictly newer epoch: stale epochBefore
	// captured before promote->demote must STILL be rejected!
	mgr.DemoteCurrentWritable(fileID)
	epochAfter, sealed := vf.SealedCodecEpoch()
	if !sealed {
		t.Fatal("expected post-demote SealedCodecEpoch() to return sealed=true")
	}
	if epochAfter == epochBefore {
		t.Fatalf("expected post-demote epoch to advance past %d, got %d", epochBefore, epochAfter)
	}
	if vf.SetCachedSealedHasFastBlockCodecIfEpoch(epochBefore, false) {
		t.Fatal("stale epoch latched false negative for fast-codec cache after promote/demote")
	}
	if vf.SetCachedSealedHasMinLZIfEpoch(epochBefore, false) {
		t.Fatal("stale epoch latched false negative for MinLZ cache after promote/demote")
	}
	if has, known := vf.CachedSealedHasFastBlockCodec(); has || known {
		t.Fatalf("stale fast-codec latch leaked: got (%v, %v), want (false, false)", has, known)
	}
	if has, known := vf.CachedSealedHasMinLZ(); has || known {
		t.Fatalf("stale MinLZ latch leaked: got (%v, %v), want (false, false)", has, known)
	}

	// Matching post-demote epoch latches cleanly for both caches.
	if !vf.SetCachedSealedHasFastBlockCodecIfEpoch(epochAfter, true) {
		t.Fatal("matching epoch failed to latch fast-codec cache")
	}
	if !vf.SetCachedSealedHasMinLZIfEpoch(epochAfter, true) {
		t.Fatal("matching epoch failed to latch MinLZ cache")
	}
	if has, known := vf.CachedSealedHasFastBlockCodec(); !has || !known {
		t.Fatalf("matching fast-codec latch = (%v, %v), want (true, true)", has, known)
	}
	if has, known := vf.CachedSealedHasMinLZ(); !has || !known {
		t.Fatalf("matching MinLZ latch = (%v, %v), want (true, true)", has, known)
	}
}

type codecScanCountingReaderAt struct {
	inner     io.ReaderAt
	calls     int
	bytesRead int64
}

func (c *codecScanCountingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	c.calls++
	n, err := c.inner.ReadAt(p, off)
	c.bytesRead += int64(n)
	return n, err
}

func TestReaderAtHasAnyBlockCodecFramesContext_BufferedReadCoalescing(t *testing.T) {
	compressible := [][]byte{
		bytes.Repeat([]byte("zstd-buffered-scan-record-payload-"), 16),
	}
	zstdFrame := writeTestBlockCodecSegmentBytes(t, BlockCodecZSTD, true, compressible)
	const frameCount = 1000
	data := make([]byte, 0, len(zstdFrame)*frameCount)
	for i := 0; i < frameCount; i++ {
		data = append(data, zstdFrame...)
	}

	cr := &codecScanCountingReaderAt{inner: bytes.NewReader(data)}
	has, complete, err := ReaderAtHasAnyBlockCodecFramesContext(
		context.Background(), cr, int64(len(data)), BlockCodecLZ4, BlockCodecMinLZ,
	)
	if err != nil || !complete || has {
		t.Fatalf("scan = (has=%v complete=%v err=%v), want (false, true, nil)", has, complete, err)
	}
	// Unbuffered scanning would issue 2*frameCount (=2000) ReadAt calls; the
	// 256 KiB sequential buffer should coalesce them to a tiny handful.
	maxExpectedCalls := (len(data)/(256<<10) + 2) * 2
	if cr.calls > maxExpectedCalls {
		t.Fatalf("buffered scan issued %d ReadAt calls for %d frames (%d bytes), want <= %d", cr.calls, frameCount, len(data), maxExpectedCalls)
	}

	// Appending a single LZ4 frame at the end must still be detected across buffer boundaries.
	lz4Frame := writeTestBlockCodecSegmentBytes(t, BlockCodecLZ4, true, compressible)
	withTail := append(append([]byte(nil), data...), lz4Frame...)
	cr2 := &codecScanCountingReaderAt{inner: bytes.NewReader(withTail)}
	has, complete, err = ReaderAtHasAnyBlockCodecFramesContext(
		context.Background(), cr2, int64(len(withTail)), BlockCodecLZ4, BlockCodecMinLZ,
	)
	if err != nil || !complete || !has {
		t.Fatalf("tail LZ4 scan = (has=%v complete=%v err=%v), want (true, true, nil)", has, complete, err)
	}

	// Large records (>= 256 KiB apart): after the first record reveals large
	// spacing, subsequent header probes must read only 32 bytes instead of 256 KiB.
	const largeBodyLen = 300 << 10
	const largeRecords = 6
	largeSeg := make([]byte, (HeaderSize+largeBodyLen)*largeRecords)
	for i := 0; i < largeRecords; i++ {
		off := i * (HeaderSize + largeBodyLen)
		largeSeg[off+4] = Version
		binary.LittleEndian.PutUint32(largeSeg[off+16:off+20], uint32(largeBodyLen))
	}
	cr3 := &codecScanCountingReaderAt{inner: bytes.NewReader(largeSeg)}
	has, complete, err = ReaderAtHasAnyBlockCodecFramesContext(
		context.Background(), cr3, int64(len(largeSeg)), BlockCodecLZ4, BlockCodecMinLZ,
	)
	if err != nil || !complete || has {
		t.Fatalf("large-record scan = (has=%v complete=%v err=%v), want (false, true, nil)", has, complete, err)
	}
	// First record reads 256 KiB; remaining 5 records read 32 bytes each.
	if maxBytes := int64((256 << 10) + (largeRecords-1)*(HeaderSize+FrameHeaderSize)); cr3.bytesRead > maxBytes {
		t.Fatalf("large-record scan read %d bytes, want <= %d (avoid 256 KiB over-read on sparse large records)", cr3.bytesRead, maxBytes)
	}
}
