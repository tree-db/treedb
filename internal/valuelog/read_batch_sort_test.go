package valuelog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
)

func TestReadUnsafeAppendBatchWithWindow_InterleavedGroupedFramesCoalesce(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value-l255-000001.log")
	fileID, err := EncodeFileID(255, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(BlockCodecZSTD, true)

	const numFrames = 4
	const k = 8
	var (
		ptrs [numFrames][k]page.ValuePtr
		want [numFrames][k][]byte
		rid  uint64 = 1
	)
	for fIdx := 0; fIdx < numFrames; fIdx++ {
		recs := make([]Record, k)
		for sIdx := 0; sIdx < k; sIdx++ {
			val := bytes.Repeat([]byte(fmt.Sprintf("frame-%02d-sub-%02d-", fIdx, sIdx)), 256)
			recs[sIdx] = Record{RID: rid, Value: val}
			want[fIdx][sIdx] = val
			rid++
		}
		gotPtrs, err := w.AppendFrame(0, nil, recs)
		if err != nil {
			t.Fatalf("AppendFrame %d: %v", fIdx, err)
		}
		if len(gotPtrs) != k {
			t.Fatalf("AppendFrame %d len=%d want %d", fIdx, len(gotPtrs), k)
		}
		for sIdx := 0; sIdx < k; sIdx++ {
			ptrs[fIdx][sIdx] = gotPtrs[sIdx]
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	osFile, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = osFile.Close() }()

	// Route through countingReaderAt via remoteSegmentSource so the unmapped
	// ReadAt + ReadAheadWindow path is exercised directly and we can verify
	// interleaved pointers coalesce into one grouped decode per frame instead of
	// decoding every pointer individually.
	cra := &countingReaderAt{r: osFile}
	f := &File{
		ID:   fileID,
		Path: path,
		remote: &remoteSegmentSource{
			reader: cra,
			size:   info.Size(),
			path:   path,
		},
	}
	f.fileSize.Store(info.Size())
	set := &Set{
		Files: map[uint32]*File{fileID: f},
	}

	// Interleave pointers across frames in reverse frame order (worst case for
	// contiguous-only groupedRecordBatchRun) and include a duplicate pointer.
	var batchPtrs []page.ValuePtr
	var batchWant [][]byte
	for sIdx := 0; sIdx < k; sIdx++ {
		for fIdx := numFrames - 1; fIdx >= 0; fIdx-- {
			batchPtrs = append(batchPtrs, ptrs[fIdx][sIdx])
			batchWant = append(batchWant, want[fIdx][sIdx])
		}
	}
	batchPtrs = append(batchPtrs, ptrs[0][3])
	batchWant = append(batchWant, want[0][3])

	// Pre-allocate caller arena slices (mirroring leafRefRewriteCtx.readLeafPagesBatch).
	arena := make([]byte, len(batchPtrs)*4096)
	dst := make([][]byte, len(batchPtrs))
	for i := range dst {
		dst[i] = arena[i*4096 : i*4096 : (i+1)*4096]
	}

	var win ReadAheadWindow
	got, err := set.ReadUnsafeAppendBatchWithWindow(batchPtrs, dst, &win)
	if err != nil {
		t.Fatalf("ReadUnsafeAppendBatchWithWindow: %v", err)
	}
	if len(got) != len(batchWant) {
		t.Fatalf("len(got)=%d want %d", len(got), len(batchWant))
	}
	for i := range batchWant {
		if !bytes.Equal(got[i], batchWant[i]) {
			t.Fatalf("result[%d] mismatch: got len=%d want len=%d", i, len(got[i]), len(batchWant[i]))
		}
		if &got[i][0] != &arena[i*4096] {
			t.Fatalf("result[%d] did not reuse preallocated arena slice", i)
		}
	}
	// Verify grouped batch dispatch ran once per frame (numFrames=4), NOT once
	// per pointer (33 point fallbacks), independently of ReadAheadWindow fills.
	if fallbacks := f.mmapReadFallbackReadAt.Load(); fallbacks != numFrames {
		t.Fatalf("expected mmapReadFallbackReadAt == %d (1 grouped batch per frame), got %d", numFrames, fallbacks)
	}
	// With ReadAheadWindow + ascending sort-grouping, all 4 frames fit in 1-2
	// sequential ReadAheadWindow fills instead of >=33 uncoalesced single reads.
	if calls := cra.calls.Load(); calls > numFrames*2 {
		t.Fatalf("expected coalesced ReadAt calls <= %d, got %d", numFrames*2, calls)
	}
}

type rangeErrReaderAt struct {
	r       io.ReaderAt
	splitAt int64
	lowErr  error
	highErr error
}

func (e *rangeErrReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < e.splitAt && e.lowErr != nil {
		return 0, e.lowErr
	}
	if off >= e.splitAt && e.highErr != nil {
		return 0, e.highErr
	}
	return e.r.ReadAt(p, off)
}

func TestReadUnsafeAppendBatchWithWindow_ReorderedPreservesCallerOrderError(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value-l255-000001.log")
	fileID, err := EncodeFileID(255, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(BlockCodecZSTD, true)

	makeRecs := func(frameIdx int, baseRID uint64) []Record {
		recs := make([]Record, 4)
		for i := range recs {
			recs[i] = Record{
				RID:   baseRID + uint64(i),
				Value: bytes.Repeat([]byte(fmt.Sprintf("f%d-s%d-", frameIdx, i)), 128),
			}
		}
		return recs
	}
	ptrs0, err := w.AppendFrame(0, nil, makeRecs(0, 1))
	if err != nil {
		t.Fatalf("AppendFrame 0: %v", err)
	}
	ptrs1, err := w.AppendFrame(0, nil, makeRecs(1, 100))
	if err != nil {
		t.Fatalf("AppendFrame 1: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	t.Run("earlier_corrupt_before_missing_file", func(t *testing.T) {
		corruptPath := filepath.Join(dir, "value-l255-000002.log")
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		// Corrupt a payload byte inside frame 1 (higher offset) while leaving frame 0 intact.
		corruptOff := int(ptrs1[0].Offset) + 16
		if corruptOff >= len(raw) {
			t.Fatalf("corruptOff=%d >= len(raw)=%d", corruptOff, len(raw))
		}
		raw[corruptOff] ^= 0xff
		if err := os.WriteFile(corruptPath, raw, 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		osFile, err := os.Open(corruptPath)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = osFile.Close() }()
		info, err := osFile.Stat()
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}

		f := &File{
			ID:   fileID,
			Path: corruptPath,
			remote: &remoteSegmentSource{
				reader: osFile,
				size:   info.Size(),
				path:   corruptPath,
			},
		}
		f.fileSize.Store(info.Size())
		set := &Set{Files: map[uint32]*File{fileID: f}}

		missingPtr := ptrs0[0]
		missingPtr.FileID = fileID + 999
		// Non-monotonic order (frame 1 then frame 0 then missing file) triggers the
		// reordered path; caller-order error MUST be ErrCorrupt from ptrs[0], not
		// missing-file from ptrs[2].
		batchPtrs := []page.ValuePtr{ptrs1[0], ptrs0[0], missingPtr}
		var win ReadAheadWindow
		_, err = set.ReadUnsafeAppendBatchWithWindow(batchPtrs, nil, &win)
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got err=%v, want ErrCorrupt (caller index 0)", err)
		}
	})

	t.Run("reversed_physical_order_two_read_errors", func(t *testing.T) {
		osFile, err := os.Open(path)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = osFile.Close() }()
		info, err := osFile.Stat()
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}

		errLow := errors.New("injected low-offset read failure")
		errHigh := errors.New("injected high-offset read failure")
		splitAt := int64(ptrs1[0].Offset - valueLogRecordCRCPrefixBytes)
		f := &File{
			ID:   fileID,
			Path: path,
			remote: &remoteSegmentSource{
				reader: &rangeErrReaderAt{
					r:       osFile,
					splitAt: splitAt,
					lowErr:  errLow,
					highErr: errHigh,
				},
				size: info.Size(),
				path: path,
			},
		}
		f.fileSize.Store(info.Size())
		set := &Set{Files: map[uint32]*File{fileID: f}}

		// Caller asks for high offset (frame 1) first, then low offset (frame 0).
		// Reordered path reads frame 0 first and hits errLow, then must fall back
		// to caller order and return errHigh from ptrs[0].
		batchPtrs := []page.ValuePtr{ptrs1[0], ptrs0[0], ptrs0[1]}
		_, err = set.ReadUnsafeAppendBatchWithWindow(batchPtrs, nil, nil)
		if !errors.Is(err, errHigh) {
			t.Fatalf("got err=%v, want errHigh (caller index 0)", err)
		}
	})

	t.Run("non_nil_window_discards_speculative_refill_on_retry", func(t *testing.T) {
		corruptPath := filepath.Join(dir, "value-l255-000003.log")
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		// Corrupt a payload byte inside frame 0 (lower offset) so the low-offset
		// ReadAheadWindow refill succeeds (buffering both frame 0 and frame 1)
		// before frame 0 fails CRC validation with ErrCorrupt.
		corruptOff := int(ptrs0[0].Offset) + 16
		if corruptOff >= len(raw) {
			t.Fatalf("corruptOff=%d >= len(raw)=%d", corruptOff, len(raw))
		}
		raw[corruptOff] ^= 0xff
		if err := os.WriteFile(corruptPath, raw, 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		osFile, err := os.Open(corruptPath)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = osFile.Close() }()
		info, err := osFile.Stat()
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}

		// Fail any direct ReadAt starting at frame 1, while allowing ReadAt
		// starting at offset 0 (which buffers both frame 0 and frame 1 into win).
		errHigh := errors.New("injected high-offset read failure")
		splitAt := int64(ptrs1[0].Offset - valueLogRecordCRCPrefixBytes)
		f := &File{
			ID:   fileID,
			Path: corruptPath,
			remote: &remoteSegmentSource{
				reader: &rangeErrReaderAt{
					r:       osFile,
					splitAt: splitAt,
					highErr: errHigh,
				},
				size: info.Size(),
				path: corruptPath,
			},
		}
		f.fileSize.Store(info.Size())
		set := &Set{Files: map[uint32]*File{fileID: f}}

		batchPtrs := []page.ValuePtr{ptrs1[0], ptrs0[0], ptrs0[1]}
		var win ReadAheadWindow
		_, err = set.ReadUnsafeAppendBatchWithWindow(batchPtrs, nil, &win)
		if !errors.Is(err, errHigh) {
			t.Fatalf("got err=%v, want errHigh (speculative ReadAheadWindow must be cleared before caller-order retry)", err)
		}
	})

	t.Run("warm_window_preserved_on_preflight_missing_file", func(t *testing.T) {
		osFile, err := os.Open(path)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = osFile.Close() }()
		info, err := osFile.Stat()
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}

		errBacking := errors.New("backing read should not run for warm window hit")
		splitAt := int64(ptrs1[0].Offset - valueLogRecordCRCPrefixBytes)
		ra := &rangeErrReaderAt{
			r:       osFile,
			splitAt: splitAt,
		}
		f := &File{
			ID:   fileID,
			Path: path,
			remote: &remoteSegmentSource{
				reader: ra,
				size:   info.Size(),
				path:   path,
			},
		}
		f.fileSize.Store(info.Size())
		set := &Set{Files: map[uint32]*File{fileID: f}}

		// Warm win on frame 1 first, then poison backing ReadAt at frame 1.
		var win ReadAheadWindow
		if _, err := set.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{ptrs1[0]}, nil, &win); err != nil {
			t.Fatalf("warm read: %v", err)
		}
		ra.highErr = errBacking

		missingPtr := ptrs0[0]
		missingPtr.FileID = fileID + 999
		// Non-monotonic batch with missing file at index 2: preflight fails
		// without touching win, so caller-order retry serves ptrs1[0] from the
		// warm window and returns fileNotFoundError (NOT errBacking).
		_, err = set.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{ptrs1[0], ptrs0[0], missingPtr}, nil, &win)
		var notFound *fileNotFoundError
		if !errors.As(err, &notFound) {
			t.Fatalf("got err=%v, want fileNotFoundError (warm window preserved on preflight failure)", err)
		}
	})

	t.Run("warm_window_preserved_on_reordered_read_error", func(t *testing.T) {
		corruptPath := filepath.Join(dir, "value-l255-000004.log")
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		corruptOff := int(ptrs0[0].Offset) + 16
		raw[corruptOff] ^= 0xff
		if err := os.WriteFile(corruptPath, raw, 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		osFile, err := os.Open(corruptPath)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = osFile.Close() }()
		info, err := osFile.Stat()
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}

		errBacking := errors.New("backing read should not run for warm window hit")
		splitAt := int64(ptrs1[0].Offset - valueLogRecordCRCPrefixBytes)
		ra := &rangeErrReaderAt{
			r:       osFile,
			splitAt: splitAt,
		}
		f := &File{
			ID:   fileID,
			Path: corruptPath,
			remote: &remoteSegmentSource{
				reader: ra,
				size:   info.Size(),
				path:   corruptPath,
			},
		}
		f.fileSize.Store(info.Size())
		set := &Set{Files: map[uint32]*File{fileID: f}}

		// Pre-warm win on frame 1 (valid), then poison backing ReadAt at frame 1.
		var win ReadAheadWindow
		if _, err := set.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{ptrs1[0]}, nil, &win); err != nil {
			t.Fatalf("warm read: %v", err)
		}
		ra.highErr = errBacking

		// Reordered pass reads corrupt frame 0 into an unpinned slot and fails
		// with ErrCorrupt; rollback discards ONLY that unpinned slot while
		// preserving frame 1's warm baseline slot so caller-order retry serves
		// ptrs1[0] from win and returns ErrCorrupt from ptrs0[0] (NOT errBacking).
		_, err = set.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{ptrs1[0], ptrs0[0], ptrs0[1]}, nil, &win)
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("got err=%v, want ErrCorrupt (warm frame 1 slot preserved across rollback)", err)
		}
	})
}

func TestReadUnsafeAppendBatchWithWindow_All24SlotsWarmKeepsReadAhead(t *testing.T) {
	dir := t.TempDir()
	files := make(map[uint32]*File, readAheadWindowSlots)
	const refreshedSegs = 5
	var (
		segCRAs  [refreshedSegs]*countingReaderAt
		segFar1  [refreshedSegs][]page.ValuePtr
		segFar2  [refreshedSegs][]page.ValuePtr
		warmPtrs []page.ValuePtr
	)
	for sIdx := 0; sIdx < readAheadWindowSlots; sIdx++ {
		fileID, err := EncodeFileID(255, uint32(sIdx+1))
		if err != nil {
			t.Fatalf("EncodeFileID %d: %v", sIdx, err)
		}
		path := filepath.Join(dir, fmt.Sprintf("value-l255-%06d.log", sIdx+1))
		w, err := NewWriter(path, fileID)
		if err != nil {
			t.Fatalf("NewWriter %d: %v", sIdx, err)
		}
		// Keep uncompressed so frame offsets advance past readAheadWindowSlotBytes
		// deterministically on the refreshed segments.
		w.SetBlockCompression(BlockCodecNone, false)
		if sIdx < refreshedSegs {
			early, err := w.AppendFrame(0, nil, []Record{
				{RID: uint64(sIdx*1000 + 1), Value: bytes.Repeat([]byte("e"), 1024)},
			})
			if err != nil {
				t.Fatalf("AppendFrame early %d: %v", sIdx, err)
			}
			// Pad past the 128 KiB warm window of early[0].
			for pad := 0; pad < 20; pad++ {
				if _, err := w.AppendFrame(0, nil, []Record{
					{RID: uint64(sIdx*1000 + 10 + pad), Value: bytes.Repeat([]byte("p"), 8192)},
				}); err != nil {
					t.Fatalf("AppendFrame pad %d/%d: %v", sIdx, pad, err)
				}
			}
			segFar1[sIdx], err = w.AppendFrame(0, nil, []Record{
				{RID: uint64(sIdx*1000 + 100), Value: bytes.Repeat([]byte{byte('A' + sIdx)}, 2048)},
				{RID: uint64(sIdx*1000 + 101), Value: bytes.Repeat([]byte{byte('a' + sIdx)}, 2048)},
			})
			if err != nil {
				t.Fatalf("AppendFrame far1 %d: %v", sIdx, err)
			}
			segFar2[sIdx], err = w.AppendFrame(0, nil, []Record{
				{RID: uint64(sIdx*1000 + 102), Value: bytes.Repeat([]byte{byte('K' + sIdx)}, 2048)},
				{RID: uint64(sIdx*1000 + 103), Value: bytes.Repeat([]byte{byte('k' + sIdx)}, 2048)},
			})
			if err != nil {
				t.Fatalf("AppendFrame far2 %d: %v", sIdx, err)
			}
			warmPtrs = append(warmPtrs, early[0])
		} else {
			p, err := w.AppendFrame(0, nil, []Record{
				{RID: uint64(100000 + sIdx), Value: bytes.Repeat([]byte("w"), 256)},
			})
			if err != nil {
				t.Fatalf("AppendFrame seg %d: %v", sIdx, err)
			}
			warmPtrs = append(warmPtrs, p[0])
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close writer %d: %v", sIdx, err)
		}
		osFile, err := os.Open(path)
		if err != nil {
			t.Fatalf("Open %d: %v", sIdx, err)
		}
		t.Cleanup(func() { _ = osFile.Close() })
		info, err := osFile.Stat()
		if err != nil {
			t.Fatalf("Stat %d: %v", sIdx, err)
		}
		cra := &countingReaderAt{r: osFile}
		if sIdx < refreshedSegs {
			segCRAs[sIdx] = cra
		}
		f := &File{
			ID:   fileID,
			Path: path,
			remote: &remoteSegmentSource{
				reader: cra,
				size:   info.Size(),
				path:   path,
			},
		}
		f.fileSize.Store(info.Size())
		files[fileID] = f
	}
	set := &Set{Files: files}

	// Warm all 24 baseline slots.
	var win ReadAheadWindow
	if _, err := set.ReadUnsafeAppendBatchWithWindow(warmPtrs, nil, &win); err != nil {
		t.Fatalf("warm all 24 slots: %v", err)
	}
	var callsBefore [refreshedSegs]int64
	for sIdx := 0; sIdx < refreshedSegs; sIdx++ {
		callsBefore[sIdx] = segCRAs[sIdx].calls.Load()
	}

	// Run a single non-monotonic reordered batch refreshing 5 distinct warm
	// segments beyond their initial 128 KiB windows (two adjacent grouped frames
	// per segment). Overflow speculative read-ahead must coalesce each segment
	// into 1 ReadAt refill AND promote all 5 refreshed ranges on commit.
	var batch []page.ValuePtr
	for sIdx := refreshedSegs - 1; sIdx >= 0; sIdx-- {
		batch = append(batch, segFar2[sIdx][0], segFar1[sIdx][0], segFar2[sIdx][1], segFar1[sIdx][1])
	}
	got, err := set.ReadUnsafeAppendBatchWithWindow(batch, nil, &win)
	if err != nil {
		t.Fatalf("reordered batch with all 24 slots warm: %v", err)
	}
	if len(got) != refreshedSegs*4 {
		t.Fatalf("len(got)=%d want %d", len(got), refreshedSegs*4)
	}
	var callsAfter [refreshedSegs]int64
	for sIdx := 0; sIdx < refreshedSegs; sIdx++ {
		callsAfter[sIdx] = segCRAs[sIdx].calls.Load()
		if delta := callsAfter[sIdx] - callsBefore[sIdx]; delta != 1 {
			t.Fatalf("seg %d: expected 1 shared ReadAt refill for adjacent frames beyond warm slot, got %d", sIdx, delta)
		}
	}

	// Subsequent reads on all 5 refreshed segments must hit promoted baseline
	// slots with 0 extra ReadAt calls, and overflow backing must be released.
	if cap(win.buf) > defaultReadAheadWindowBytes || win.txBuf != nil {
		t.Fatalf("expected baseline buf <= %d and txBuf == nil after commit, got cap(buf)=%d txBuf=%d",
			defaultReadAheadWindowBytes, cap(win.buf), len(win.txBuf))
	}
	for sIdx := 0; sIdx < refreshedSegs; sIdx++ {
		if _, err := set.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{segFar2[sIdx][1]}, nil, &win); err != nil {
			t.Fatalf("follow-up read seg %d after commit: %v", sIdx, err)
		}
		if delta := segCRAs[sIdx].calls.Load() - callsAfter[sIdx]; delta != 0 {
			t.Fatalf("seg %d: expected 0 ReadAt calls after overflow slot promoted on commit, got %d", sIdx, delta)
		}
	}

	// Verify repeated all-24-warm reordered batches reuse pooled txBuf without
	// allocating a fresh 128 KiB+ overflow buffer per batch.
	dst := make([][]byte, 4)
	for i := range dst {
		dst[i] = make([]byte, 0, 4096)
	}
	repeatBatch := []page.ValuePtr{segFar2[0][0], segFar1[0][0], segFar2[0][1], segFar1[0][1]}
	// Warm the pool once with an overflow batch on segment 0 (back to early[0] then far).
	if _, err := set.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{warmPtrs[0]}, nil, &win); err != nil {
		t.Fatalf("rewarm early: %v", err)
	}
	if _, err := set.ReadUnsafeAppendBatchWithWindow(repeatBatch, dst, &win); err != nil {
		t.Fatalf("prime pool: %v", err)
	}
	if win.txBuf != nil {
		t.Fatalf("expected txBuf == nil after commit")
	}
	// Repeated saturated batches must borrow from readAheadOverflowBufPool
	// rather than allocating a fresh >=128 KiB overflow slice each batch.
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	const repeatRuns = 10
	for r := 0; r < repeatRuns; r++ {
		if _, err := set.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{warmPtrs[0]}, dst[:1], &win); err != nil {
			t.Fatalf("repeat %d rewarm: %v", r, err)
		}
		if _, err := set.ReadUnsafeAppendBatchWithWindow(repeatBatch, dst, &win); err != nil {
			t.Fatalf("repeat %d overflow: %v", r, err)
		}
	}
	runtime.ReadMemStats(&after)
	allocPerBatch := (after.TotalAlloc - before.TotalAlloc) / repeatRuns
	if allocPerBatch >= readAheadWindowSlotBytes {
		t.Fatalf("expected pooled overflow reuse (< %d B/batch), got %d B/batch", readAheadWindowSlotBytes, allocPerBatch)
	}

	// Verify a successful reordered batch hitting an older pinned slot (slot 5,
	// older than slot 6) refreshes slot 5's recency so promoting a new 25th
	// segment evicts untouched slot 6 instead of recently-hit slot 5.
	extraID, err := EncodeFileID(255, uint32(readAheadWindowSlots+10))
	if err != nil {
		t.Fatalf("EncodeFileID extra: %v", err)
	}
	extraPath := filepath.Join(dir, fmt.Sprintf("value-l255-%06d.log", readAheadWindowSlots+10))
	ew, err := NewWriter(extraPath, extraID)
	if err != nil {
		t.Fatalf("NewWriter extra: %v", err)
	}
	ew.SetBlockCompression(BlockCodecNone, false)
	extraPtrs, err := ew.AppendFrame(0, nil, []Record{{RID: 999999, Value: bytes.Repeat([]byte("z"), 256)}})
	if err != nil {
		t.Fatalf("AppendFrame extra: %v", err)
	}
	if err := ew.Close(); err != nil {
		t.Fatalf("Close extra: %v", err)
	}
	ef, err := os.Open(extraPath)
	if err != nil {
		t.Fatalf("Open extra: %v", err)
	}
	t.Cleanup(func() { _ = ef.Close() })
	eInfo, err := ef.Stat()
	if err != nil {
		t.Fatalf("Stat extra: %v", err)
	}
	eFile := &File{ID: extraID, Path: extraPath, remote: &remoteSegmentSource{reader: ef, size: eInfo.Size(), path: extraPath}}
	eFile.fileSize.Store(eInfo.Size())
	files[extraID] = eFile

	// Re-warm baseline slots 0..23 in exact order so slot 0 is oldest, slot 1 is second oldest.
	var winRecency ReadAheadWindow
	if _, err := set.ReadUnsafeAppendBatchWithWindow(warmPtrs, nil, &winRecency); err != nil {
		t.Fatalf("warm winRecency: %v", err)
	}
	// Non-monotonic batch: extra (new 25th seg) + warmPtrs[0] (oldest pinned slot 0).
	// Hitting warmPtrs[0] must refresh slot 0's tick so promoting extra evicts
	// untouched slot 1 instead of slot 0!
	if _, err := set.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{extraPtrs[0], warmPtrs[0], warmPtrs[0]}, nil, &winRecency); err != nil {
		t.Fatalf("recency batch: %v", err)
	}
	hasSlot0 := false
	hasSlot1 := false
	for i := 0; i < readAheadWindowSlots; i++ {
		if winRecency.slots[i].fileID == warmPtrs[0].FileID {
			hasSlot0 = true
		}
		if winRecency.slots[i].fileID == warmPtrs[1].FileID {
			hasSlot1 = true
		}
	}
	if !hasSlot0 || hasSlot1 {
		t.Fatalf("expected refreshed pinned slot 0 kept and untouched slot 1 evicted, got hasSlot0=%v hasSlot1=%v", hasSlot0, hasSlot1)
	}
}

func TestReadUnsafeAppendBatchWithWindow_RollbackRestoresSlotRecencyOrder(t *testing.T) {
	dir := t.TempDir()
	// Create 25 segments: 24 fill the window, segment 25 triggers an eviction
	// during caller-order retry after a failed reordered batch.
	const totalSegs = readAheadWindowSlots + 1
	files := make(map[uint32]*File, totalSegs)
	segPtrs := make([]page.ValuePtr, totalSegs)
	var seg0Ptrs []page.ValuePtr
	for sIdx := 0; sIdx < totalSegs; sIdx++ {
		fileID, err := EncodeFileID(255, uint32(sIdx+1))
		if err != nil {
			t.Fatalf("EncodeFileID %d: %v", sIdx, err)
		}
		path := filepath.Join(dir, fmt.Sprintf("value-l255-%06d.log", sIdx+1))
		w, err := NewWriter(path, fileID)
		if err != nil {
			t.Fatalf("NewWriter %d: %v", sIdx, err)
		}
		w.SetBlockCompression(BlockCodecNone, false)
		if sIdx == 0 {
			p0, err := w.AppendFrame(0, nil, []Record{{RID: 1, Value: bytes.Repeat([]byte("a"), 256)}})
			if err != nil {
				t.Fatalf("AppendFrame s0 f0: %v", err)
			}
			p1, err := w.AppendFrame(0, nil, []Record{{RID: 2, Value: bytes.Repeat([]byte("b"), 256)}})
			if err != nil {
				t.Fatalf("AppendFrame s0 f1: %v", err)
			}
			seg0Ptrs = []page.ValuePtr{p0[0], p1[0]}
			segPtrs[sIdx] = p0[0]
		} else {
			p, err := w.AppendFrame(0, nil, []Record{{RID: uint64(10 + sIdx), Value: bytes.Repeat([]byte("x"), 256)}})
			if err != nil {
				t.Fatalf("AppendFrame s%d: %v", sIdx, err)
			}
			segPtrs[sIdx] = p[0]
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close %d: %v", sIdx, err)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile %d: %v", sIdx, err)
		}
		if sIdx == 0 {
			// Corrupt frame 1 of segment 0 so the reordered pass reads seg0[0]
			// (touching slot 0's tick) and then fails on seg0[1] with ErrCorrupt.
			raw[int(seg0Ptrs[1].Offset)+16] ^= 0xff
			if err := os.WriteFile(path, raw, 0o600); err != nil {
				t.Fatalf("WriteFile corrupt s0: %v", err)
			}
		}
		osFile, err := os.Open(path)
		if err != nil {
			t.Fatalf("Open %d: %v", sIdx, err)
		}
		t.Cleanup(func() { _ = osFile.Close() })
		info, err := osFile.Stat()
		if err != nil {
			t.Fatalf("Stat %d: %v", sIdx, err)
		}
		f := &File{
			ID:   fileID,
			Path: path,
			remote: &remoteSegmentSource{
				reader: osFile,
				size:   info.Size(),
				path:   path,
			},
		}
		f.fileSize.Store(info.Size())
		files[fileID] = f
	}
	set := &Set{Files: files}

	// Build two identically warmed 24-slot windows (slot 0 is LRU, slot 23 is MRU).
	var winRetry, winInOrder ReadAheadWindow
	if _, err := set.ReadUnsafeAppendBatchWithWindow(segPtrs[:readAheadWindowSlots], nil, &winRetry); err != nil {
		t.Fatalf("warm winRetry: %v", err)
	}
	if _, err := set.ReadUnsafeAppendBatchWithWindow(segPtrs[:readAheadWindowSlots], nil, &winInOrder); err != nil {
		t.Fatalf("warm winInOrder: %v", err)
	}

	// Caller asks for seg24 (new segment, must evict LRU slot 0), then seg0[0],
	// then corrupt seg0[1]. Non-monotonic (seg24 > seg0) triggers reordered pass
	// which touches seg0[0] first before failing on seg0[1].
	batch := []page.ValuePtr{segPtrs[readAheadWindowSlots], seg0Ptrs[0], seg0Ptrs[1]}
	if _, err := set.ReadUnsafeAppendBatchWithWindow(batch, nil, &winRetry); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("reordered retry err=%v, want ErrCorrupt", err)
	}
	if _, err := set.readUnsafeAppendBatchInOrderWithWindow(batch, make([][]byte, len(batch)), &winInOrder); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("in-order err=%v, want ErrCorrupt", err)
	}
	// Eviction order after rollback must match the caller-order-only run identically.
	for i := 0; i < readAheadWindowSlots; i++ {
		if winRetry.slots[i].fileID != winInOrder.slots[i].fileID {
			t.Fatalf("slot %d fileID mismatch after rollback: got %d want %d", i, winRetry.slots[i].fileID, winInOrder.slots[i].fileID)
		}
	}
}

func TestReadUnsafeAppendBatchWithWindow_UncheckedSparsePlainFrameSelectiveReads(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value-l255-000001.log")
	fileID, err := EncodeFileID(255, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(BlockCodecNone, false)
	// Build an uncompressed plain frame > 128 KiB (8 x 32 KiB = 256 KiB).
	const k = 8
	recs := make([]Record, k)
	want := make([][]byte, k)
	for i := 0; i < k; i++ {
		v := bytes.Repeat([]byte{byte('a' + i)}, 32<<10)
		recs[i] = Record{RID: uint64(i + 1), Value: v}
		want[i] = v
	}
	ptrs, err := w.AppendFrame(0, nil, recs)
	if err != nil {
		t.Fatalf("AppendFrame: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	osFile, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = osFile.Close() }()
	info, err := osFile.Stat()
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	cra := &countingReaderAt{r: osFile}
	f := &File{
		ID:   fileID,
		Path: path,
		remote: &remoteSegmentSource{
			reader: cra,
			size:   info.Size(),
			path:   path,
		},
	}
	f.fileSize.Store(info.Size())
	set := &Set{
		Files:               map[uint32]*File{fileID: f},
		disableReadChecksum: true,
	}

	// Warm the 128 KiB window at the start of the frame (covers header, prefix, and sub 0).
	var win ReadAheadWindow
	if _, err := set.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{ptrs[0]}, nil, &win); err != nil {
		t.Fatalf("warm sub 0: %v", err)
	}
	callsAfterWarm := cra.calls.Load()

	// Duplicate pointers to sub 0 (already buffered inside win!) must be served
	// selectively from win with 0 additional backing ReadAt calls instead of
	// bypassing win with a 256 KiB full-payload read.
	got, err := set.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{ptrs[0], ptrs[0]}, nil, &win)
	if err != nil {
		t.Fatalf("selective unchecked batch: %v", err)
	}
	if !bytes.Equal(got[0], want[0]) || !bytes.Equal(got[1], want[0]) {
		t.Fatalf("payload mismatch from selective unchecked plain frame batch")
	}
	if delta := cra.calls.Load() - callsAfterWarm; delta != 0 {
		t.Fatalf("expected 0 backing ReadAt calls for buffered sparse plain sub-value, got %d", delta)
	}

	// Verify per-value leaf-log compact decoding parity on unchecked sparse plain path
	// against the full verified path.
	t.Run("decodes_per_value_compact_leaf_payload", func(t *testing.T) {
		leafDir := filepath.Join(dir, compactLeafPagePayloadDirName)
		if err := os.MkdirAll(leafDir, 0o700); err != nil {
			t.Fatalf("MkdirAll leaf_vlog: %v", err)
		}
		leafPath := filepath.Join(leafDir, "value-l255-000002.log")
		leafFileID, err := EncodeFileID(255, 2)
		if err != nil {
			t.Fatalf("EncodeFileID leaf: %v", err)
		}
		lw, err := NewWriter(leafPath, leafFileID)
		if err != nil {
			t.Fatalf("NewWriter leaf: %v", err)
		}
		lw.SetBlockCompression(BlockCodecNone, false)
		// Build a valid sparse 4 KiB leaf page encoded as a compact leaf-log payload,
		// plus large padding sub-values so total frame > 128 KiB.
		leafPage := make([]byte, page.PageSize)
		lb := node.NewBuilderWithOptions(leafPage, page.PageTypeLeaf, node.BuilderOptions{})
		lb.SetPageID(42)
		if err := lb.AddLeafEntry([]byte("k1"), []byte("v1"), node.FlagInline, page.ValuePtr{}); err != nil {
			t.Fatalf("AddLeafEntry: %v", err)
		}
		lb.Finish()
		compactLeaf, ok, err := MaybeCompactLeafLogPayload(leafPage)
		if err != nil || !ok {
			t.Fatalf("MaybeCompactLeafLogPayload: ok=%v err=%v", ok, err)
		}
		lRecs := make([]Record, 6)
		lRecs[0] = Record{RID: 1, Value: compactLeaf}
		for i := 1; i < len(lRecs); i++ {
			lRecs[i] = Record{RID: uint64(i + 1), Value: bytes.Repeat([]byte{byte('0' + i)}, 32<<10)}
		}
		lPtrs, err := lw.AppendFrame(0, nil, lRecs)
		if err != nil {
			t.Fatalf("AppendFrame leaf: %v", err)
		}
		if err := lw.Close(); err != nil {
			t.Fatalf("Close leaf writer: %v", err)
		}
		lf, err := os.Open(leafPath)
		if err != nil {
			t.Fatalf("Open leaf: %v", err)
		}
		defer func() { _ = lf.Close() }()
		lInfo, err := lf.Stat()
		if err != nil {
			t.Fatalf("Stat leaf: %v", err)
		}
		makeFile := func() *File {
			ff := &File{
				ID:   leafFileID,
				Path: leafPath,
				remote: &remoteSegmentSource{
					reader: lf,
					size:   lInfo.Size(),
					path:   leafPath,
				},
			}
			ff.fileSize.Store(lInfo.Size())
			return ff
		}
		fullSet := &Set{Files: map[uint32]*File{leafFileID: makeFile()}, disableReadChecksum: false}
		sparseSet := &Set{Files: map[uint32]*File{leafFileID: makeFile()}, disableReadChecksum: true}

		var fullWin, sparseWin ReadAheadWindow
		wantDecoded, err := fullSet.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{lPtrs[0], lPtrs[0]}, nil, &fullWin)
		if err != nil {
			t.Fatalf("full verified read: %v", err)
		}
		gotDecoded, err := sparseSet.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{lPtrs[0], lPtrs[0]}, nil, &sparseWin)
		if err != nil {
			t.Fatalf("sparse unchecked read: %v", err)
		}
		if !bytes.Equal(gotDecoded[0], leafPage) || !bytes.Equal(gotDecoded[0], wantDecoded[0]) || !bytes.Equal(gotDecoded[1], wantDecoded[1]) {
			t.Fatalf("compact leaf decode mismatch: got len=%d want len=%d", len(gotDecoded[0]), len(wantDecoded[0]))
		}
	})

	// Verify truncated unrequested tail is rejected rather than returning early sub-values.
	t.Run("rejects_truncated_unrequested_tail", func(t *testing.T) {
		truncPath := filepath.Join(dir, "value-l255-000003.log")
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		if err := os.WriteFile(truncPath, raw[:len(raw)-128], 0o600); err != nil {
			t.Fatalf("WriteFile truncated: %v", err)
		}
		tf, err := os.Open(truncPath)
		if err != nil {
			t.Fatalf("Open truncated: %v", err)
		}
		defer func() { _ = tf.Close() }()
		tInfo, err := tf.Stat()
		if err != nil {
			t.Fatalf("Stat truncated: %v", err)
		}
		ff := &File{
			ID:   fileID,
			Path: truncPath,
			remote: &remoteSegmentSource{
				reader: tf,
				size:   tInfo.Size(),
				path:   truncPath,
			},
		}
		ff.fileSize.Store(tInfo.Size())
		truncSet := &Set{
			Files:               map[uint32]*File{fileID: ff},
			disableReadChecksum: true,
		}
		var tWin ReadAheadWindow
		if _, err := truncSet.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{ptrs[0], ptrs[0]}, nil, &tWin); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("expected io.ErrUnexpectedEOF for truncated unrequested tail, got %v", err)
		}
	})

	// Verify a stale smaller positive cached fileSize does not override a
	// successful File.Stat() on a valid grown on-disk segment.
	t.Run("stat_overrides_stale_cached_filesize", func(t *testing.T) {
		sf, err := os.Open(path)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		ff := &File{
			ID:   fileID,
			Path: path,
			File: sf,
		}
		// Close via ff.Close so any background maybeScheduleRemap goroutine
		// synchronizes before closing the underlying *os.File.
		defer func() { _ = ff.Close() }()
		// Smaller positive cached size than the actual on-disk frame.
		ff.fileSize.Store(1024)
		staleSet := &Set{
			Files:               map[uint32]*File{fileID: ff},
			disableReadChecksum: true,
		}
		var sWin ReadAheadWindow
		gotStale, err := staleSet.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{ptrs[0], ptrs[0]}, nil, &sWin)
		if err != nil {
			t.Fatalf("expected Stat extent to override stale cached fileSize, got %v", err)
		}
		if !bytes.Equal(gotStale[0], want[0]) || !bytes.Equal(gotStale[1], want[0]) {
			t.Fatalf("payload mismatch with stale cached fileSize")
		}
	})

	// Verify dense grouped reads (>=50% coverage across multiple large sub-values)
	// stay on the single-ReadAt full-payload path rather than issuing separate value reads.
	t.Run("dense_plain_frame_uses_full_payload_read", func(t *testing.T) {
		densePath := filepath.Join(dir, "value-l255-000004.log")
		denseFileID, err := EncodeFileID(255, 4)
		if err != nil {
			t.Fatalf("EncodeFileID dense: %v", err)
		}
		dw, err := NewWriter(densePath, denseFileID)
		if err != nil {
			t.Fatalf("NewWriter dense: %v", err)
		}
		dw.SetBlockCompression(BlockCodecNone, false)
		v0 := bytes.Repeat([]byte("X"), 140<<10)
		v1 := bytes.Repeat([]byte("Y"), 140<<10)
		dPtrs, err := dw.AppendFrame(0, nil, []Record{{RID: 1, Value: v0}, {RID: 2, Value: v1}})
		if err != nil {
			t.Fatalf("AppendFrame dense: %v", err)
		}
		if err := dw.Close(); err != nil {
			t.Fatalf("Close dense: %v", err)
		}
		df, err := os.Open(densePath)
		if err != nil {
			t.Fatalf("Open dense: %v", err)
		}
		defer func() { _ = df.Close() }()
		dInfo, err := df.Stat()
		if err != nil {
			t.Fatalf("Stat dense: %v", err)
		}
		dcra := &countingReaderAt{r: df}
		ff := &File{
			ID:   denseFileID,
			Path: densePath,
			remote: &remoteSegmentSource{
				reader: dcra,
				size:   dInfo.Size(),
				path:   densePath,
			},
		}
		ff.fileSize.Store(dInfo.Size())
		denseSet := &Set{
			Files:               map[uint32]*File{denseFileID: ff},
			disableReadChecksum: true,
		}
		var dWin ReadAheadWindow
		gotDense, err := denseSet.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{dPtrs[0], dPtrs[1]}, nil, &dWin)
		if err != nil {
			t.Fatalf("dense unchecked batch: %v", err)
		}
		if !bytes.Equal(gotDense[0], v0) || !bytes.Equal(gotDense[1], v1) {
			t.Fatalf("dense payload mismatch")
		}
		// 1 window fill covers header + frame header + prefix, plus 1 single full-payload
		// ReadAt (total 2), instead of separate 140 KiB reads for each sub-value (3+).
		if calls := dcra.calls.Load(); calls != 2 {
			t.Fatalf("expected 2 ReadAt calls (window header/prefix + 1 full-payload read), got %d", calls)
		}
	})

	// Verify scattered small values (>128 KiB apart, <50% byte coverage) fall
	// back to 1 full-payload ReadAt instead of issuing multiple backing refills.
	t.Run("scattered_small_values_use_full_payload_read", func(t *testing.T) {
		scatPath := filepath.Join(dir, "value-l255-000005.log")
		scatFileID, err := EncodeFileID(255, 5)
		if err != nil {
			t.Fatalf("EncodeFileID scattered: %v", err)
		}
		sw, err := NewWriter(scatPath, scatFileID)
		if err != nil {
			t.Fatalf("NewWriter scattered: %v", err)
		}
		sw.SetBlockCompression(BlockCodecNone, false)
		// Sub 0 (1 KiB) + sub 1 (140 KiB) + sub 2 (1 KiB) + sub 3 (140 KiB) + sub 4 (1 KiB):
		// requesting sub 0, sub 2, sub 4 is <2% byte coverage but >128 KiB apart.
		sRecs := []Record{
			{RID: 1, Value: bytes.Repeat([]byte("a"), 1024)},
			{RID: 2, Value: bytes.Repeat([]byte("P"), 140<<10)},
			{RID: 3, Value: bytes.Repeat([]byte("b"), 1024)},
			{RID: 4, Value: bytes.Repeat([]byte("Q"), 140<<10)},
			{RID: 5, Value: bytes.Repeat([]byte("c"), 1024)},
		}
		sPtrs, err := sw.AppendFrame(0, nil, sRecs)
		if err != nil {
			t.Fatalf("AppendFrame scattered: %v", err)
		}
		if err := sw.Close(); err != nil {
			t.Fatalf("Close scattered: %v", err)
		}
		sf, err := os.Open(scatPath)
		if err != nil {
			t.Fatalf("Open scattered: %v", err)
		}
		defer func() { _ = sf.Close() }()
		sInfo, err := sf.Stat()
		if err != nil {
			t.Fatalf("Stat scattered: %v", err)
		}
		scra := &countingReaderAt{r: sf}
		ff := &File{
			ID:   scatFileID,
			Path: scatPath,
			remote: &remoteSegmentSource{
				reader: scra,
				size:   sInfo.Size(),
				path:   scatPath,
			},
		}
		ff.fileSize.Store(sInfo.Size())
		scatSet := &Set{
			Files:               map[uint32]*File{scatFileID: ff},
			disableReadChecksum: true,
		}
		var sWin ReadAheadWindow
		gotScat, err := scatSet.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{sPtrs[0], sPtrs[2], sPtrs[4]}, nil, &sWin)
		if err != nil {
			t.Fatalf("scattered unchecked batch: %v", err)
		}
		if !bytes.Equal(gotScat[0], sRecs[0].Value) || !bytes.Equal(gotScat[1], sRecs[2].Value) || !bytes.Equal(gotScat[2], sRecs[4].Value) {
			t.Fatalf("scattered payload mismatch")
		}
		// 1 window fill (header+prefix) + 1 full-payload ReadAt = 2 calls (vs 3+ refills).
		if calls := scra.calls.Load(); calls != 2 {
			t.Fatalf("expected 2 ReadAt calls (header/prefix + 1 full-payload read), got %d", calls)
		}

		// Descending sparse sub-indices [sub 4 (>280 KiB), sub 0 (<1 KiB)]:
		// reading sub 4 first replaces the initial [0, 128 KiB) header window,
		// so reading sub 0 afterward would require a second backing refill.
		// The estimator must count that backward miss and fall back to the
		// single-ReadAt full-payload path (2 total calls: header/prefix + full payload).
		scra.calls.Store(0)
		var descWin ReadAheadWindow
		gotDesc, err := scatSet.ReadUnsafeAppendBatchWithWindow([]page.ValuePtr{sPtrs[4], sPtrs[0]}, nil, &descWin)
		if err != nil {
			t.Fatalf("descending sparse unchecked batch: %v", err)
		}
		if !bytes.Equal(gotDesc[0], sRecs[4].Value) || !bytes.Equal(gotDesc[1], sRecs[0].Value) {
			t.Fatalf("descending sparse payload mismatch")
		}
		if calls := scra.calls.Load(); calls != 2 {
			t.Fatalf("expected 2 ReadAt calls for descending sparse sub-indices (header/prefix + 1 full-payload read), got %d", calls)
		}
	})
}

func TestReadAheadWindow_SpeculativeCommitKeepsNewerPinnedRange(t *testing.T) {
	// Fill all 24 baseline slots with distinct segments; segment 0 is warmed at
	// a high offset [256 KiB, 384 KiB).
	const highOff = 256 << 10
	segData := make([]byte, 512<<10)
	for i := range segData {
		segData[i] = byte(i)
	}
	var readers [readAheadWindowSlots]*countingReaderAt
	var win ReadAheadWindow
	var buf [32]byte
	for i := 0; i < readAheadWindowSlots; i++ {
		readers[i] = &countingReaderAt{r: bytes.NewReader(segData)}
		off := int64(0)
		if i == 0 {
			off = highOff
		}
		if _, err := win.Bind(uint32(i+1), readers[i]).ReadAt(buf[:], off); err != nil {
			t.Fatalf("warm baseline slot %d: %v", i, err)
		}
	}

	// During a speculative pass, first miss segment 0 at low offset 0 (allocating
	// an overflow slot), then hit segment 0's pinned baseline range at highOff
	// (refreshing the baseline slot's tick so it is strictly newer).
	win.beginSpeculative()
	if _, err := win.Bind(1, readers[0]).ReadAt(buf[:], 0); err != nil {
		t.Fatalf("speculative overflow refill at 0: %v", err)
	}
	readsBeforePinnedHit := win.Reads()
	if _, err := win.Bind(1, readers[0]).ReadAt(buf[:], highOff+64); err != nil {
		t.Fatalf("speculative hit on pinned baseline range: %v", err)
	}
	if win.Reads() != readsBeforePinnedHit {
		t.Fatalf("expected pinned baseline hit without extra Reads, got %d -> %d", readsBeforePinnedHit, win.Reads())
	}
	win.commitSpeculative()

	// Commit must keep the fresher pinned baseline range at highOff rather than
	// overwriting it with the older overflow slot at offset 0.
	readsAfterCommit := win.Reads()
	if _, err := win.Bind(1, readers[0]).ReadAt(buf[:], highOff+128); err != nil {
		t.Fatalf("follow-up read at highOff after commit: %v", err)
	}
	if win.Reads() != readsAfterCommit {
		t.Fatalf("expected follow-up read in newer pinned range to hit cache with 0 extra reads, got %d -> %d", readsAfterCommit, win.Reads())
	}
}

func TestReadAheadWindow_SpeculativeCommitSkipsOverflowOlderThanBaselineLRU(t *testing.T) {
	segData := make([]byte, 256<<10)
	for i := range segData {
		segData[i] = byte(i)
	}
	var readers [readAheadWindowSlots]*countingReaderAt
	var win ReadAheadWindow
	var buf [32]byte
	for i := 0; i < readAheadWindowSlots; i++ {
		readers[i] = &countingReaderAt{r: bytes.NewReader(segData)}
		if _, err := win.Bind(uint32(i+1), readers[i]).ReadAt(buf[:], 0); err != nil {
			t.Fatalf("warm baseline slot %d: %v", i, err)
		}
	}

	// During speculative pass, first miss a brand-new 25th segment into an
	// overflow slot, then hit all 24 warm baseline slots so every baseline slot
	// has a strictly newer tick than the overflow slot.
	extraReader := &countingReaderAt{r: bytes.NewReader(segData)}
	win.beginSpeculative()
	if _, err := win.Bind(readAheadWindowSlots+1, extraReader).ReadAt(buf[:], 0); err != nil {
		t.Fatalf("speculative overflow refill for 25th segment: %v", err)
	}
	for i := 0; i < readAheadWindowSlots; i++ {
		if _, err := win.Bind(uint32(i+1), readers[i]).ReadAt(buf[:], 64); err != nil {
			t.Fatalf("speculative hit baseline slot %d: %v", i, err)
		}
	}
	win.commitSpeculative()

	// All 24 fresher baseline slots must survive commit without eviction.
	readsAfterCommit := win.Reads()
	for i := 0; i < readAheadWindowSlots; i++ {
		if _, err := win.Bind(uint32(i+1), readers[i]).ReadAt(buf[:], 128); err != nil {
			t.Fatalf("post-commit hit baseline slot %d: %v", i, err)
		}
	}
	if win.Reads() != readsAfterCommit {
		t.Fatalf("expected all 24 newer baseline slots to remain cached with 0 extra reads, got %d -> %d", readsAfterCommit, win.Reads())
	}
}

func TestSetReadUnsafeAppendBatchWithWindow_DescendingSingletonsPreserveReverseReadahead(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value-l0-000001.log")
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	const numRecs = 24
	ptrs := make([]page.ValuePtr, numRecs)
	vals := make([][]byte, numRecs)
	for i := 0; i < numRecs; i++ {
		v := bytes.Repeat([]byte{byte('a' + (i % 26))}, 4096)
		vals[i] = v
		ptr, err := w.Append(0, nil, uint64(i+1), v)
		if err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
		ptrs[i] = ptr
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	cra := &countingReaderAt{r: f}
	ff := &File{
		ID:   fileID,
		Path: path,
		remote: &remoteSegmentSource{
			reader: cra,
			size:   info.Size(),
			path:   path,
		},
	}
	ff.fileSize.Store(info.Size())
	set := &Set{Files: map[uint32]*File{fileID: ff}}

	// Issue 6 successive descending 4-record singleton batches (~98 KiB total <
	// 128 KiB window) sharing one ReadAheadWindow. Keeping descending singletons
	// in caller order lets the reverse-aligned refill cover all subsequent
	// descending batches with <=2 backing ReadAt calls (vs 6 forward refills).
	var win ReadAheadWindow
	for end := numRecs; end > 0; end -= 4 {
		batch := []page.ValuePtr{ptrs[end-1], ptrs[end-2], ptrs[end-3], ptrs[end-4]}
		got, err := set.ReadUnsafeAppendBatchWithWindow(batch, nil, &win)
		if err != nil {
			t.Fatalf("descending batch end=%d: %v", end, err)
		}
		for j := 0; j < 4; j++ {
			if !bytes.Equal(got[j], vals[end-1-j]) {
				t.Fatalf("descending batch end=%d idx=%d payload mismatch", end, j)
			}
		}
	}
	if calls := cra.calls.Load(); calls > 2 {
		t.Fatalf("expected <=2 backing ReadAt calls across 6 descending batches sharing one 128 KiB window, got %d", calls)
	}
}

func TestReadViaMmapAppendGroupedRecordBatch_CorruptHeaderLenBeyondMapping(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value-l255-000001.log")
	fileID, err := EncodeFileID(255, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(BlockCodecZSTD, true)
	ptrs0, err := w.AppendFrame(0, nil, []Record{
		{RID: 1, Value: bytes.Repeat([]byte("a"), 256)},
		{RID: 2, Value: bytes.Repeat([]byte("b"), 256)},
	})
	if err != nil {
		t.Fatalf("AppendFrame 0: %v", err)
	}
	ptrs1, err := w.AppendFrame(0, nil, []Record{
		{RID: 3, Value: bytes.Repeat([]byte("c"), 256)},
		{RID: 4, Value: bytes.Repeat([]byte("d"), 256)},
	})
	if err != nil {
		t.Fatalf("AppendFrame 1: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	// Corrupt frame 1's on-disk record header ValueLen to exceed len(raw) while
	// staying below maxRecordSize, keeping the pointer's nonzero length hint valid.
	start := int(ptrs1[0].Offset - valueLogRecordCRCPrefixBytes)
	corruptLen := uint32(len(raw) + 4096)
	binary.LittleEndian.PutUint32(raw[start+16:start+20], corruptLen)

	osFile, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = osFile.Close() }()

	f := &File{ID: fileID, Path: path, File: osFile}
	f.mmapData.Store(raw)
	f.fileSize.Store(int64(len(raw)))

	set := &Set{Files: map[uint32]*File{fileID: f}}
	// Test both direct contiguous grouped batch and reordered interleaved batch:
	// neither may panic on slice bounds; both must return ErrCorrupt directly
	// from the mmap path without falling back to ReadAt.
	for _, tc := range []struct {
		name string
		ptrs []page.ValuePtr
	}{
		{name: "in_order_grouped", ptrs: []page.ValuePtr{ptrs1[0], ptrs1[1]}},
		{name: "reordered_grouped", ptrs: []page.ValuePtr{ptrs1[0], ptrs0[0], ptrs1[1]}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.mmapReadFallbackReadAt.Store(0)
			if _, err := set.ReadUnsafeAppendBatchWithWindow(tc.ptrs, nil, nil); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("expected ErrCorrupt for header ValueLen exceeding mapping, got %v", err)
			}
			if got := f.mmapReadFallbackReadAt.Load(); got != 0 {
				t.Fatalf("expected mmap path to return ErrCorrupt directly without ReadAt fallback, got fallbacks=%d", got)
			}
		})
	}
}
