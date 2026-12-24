package valuelog

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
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
