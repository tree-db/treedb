package db

import (
	"bytes"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/valuelog"
)

type countingBatchLeafReader struct {
	batchWindowCalls int
	batchCalls       int
	singleCalls      int
	lastWindow       *valuelog.ReadAheadWindow
	pages            map[page.ValuePtr][]byte
}

func (r *countingBatchLeafReader) Read(ptr page.ValuePtr) ([]byte, error) {
	r.singleCalls++
	return append([]byte(nil), r.pages[ptr]...), nil
}

func (r *countingBatchLeafReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	r.singleCalls++
	return r.pages[ptr], nil
}

func (r *countingBatchLeafReader) ReadUnsafeAppendBatch(ptrs []page.ValuePtr, dst [][]byte) ([][]byte, error) {
	r.batchCalls++
	for i, ptr := range ptrs {
		dst[i] = append(dst[i][:0], r.pages[ptr]...)
	}
	return dst, nil
}

func (r *countingBatchLeafReader) ReadUnsafeAppendBatchWithWindow(ptrs []page.ValuePtr, dst [][]byte, win *valuelog.ReadAheadWindow) ([][]byte, error) {
	r.batchWindowCalls++
	r.lastWindow = win
	for i, ptr := range ptrs {
		dst[i] = append(dst[i][:0], r.pages[ptr]...)
	}
	return dst, nil
}

func TestReadLeafPagesBatch_UsesSourceBatchReaderWhenPrivateReaderNonNil(t *testing.T) {
	privateReader, err := valuelog.NewEmptyManager(t.TempDir())
	if err != nil {
		t.Fatalf("NewEmptyManager: %v", err)
	}
	defer func() { _ = privateReader.Close() }()

	fileID, err := valuelog.EncodeFileID(valuelog.ReservedLeafLogLaneID, 42)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	rawFileID := page.ValueLogSegmentID(fileID)
	reader := &countingBatchLeafReader{
		pages: make(map[page.ValuePtr][]byte, 8),
	}
	ptrs := make([]page.LeafLogPtr, 8)
	for i := range ptrs {
		lp := page.LeafLogPtr{
			FileID: rawFileID,
			Offset: uint64(64 + i*64),
		}
		ptrs[i] = lp
		reader.pages[lp.ValuePtr()] = bytes.Repeat([]byte{byte('a' + i)}, page.PageSize)
	}

	ctx := &leafRefRewriteCtx{
		leafReader:                reader,
		privateLeafReader:         privateReader,
		snapshotBackedLeafReader:  true,
		enableLeafReadAheadWindow: true,
	}
	got, err := ctx.readLeafPagesBatch(ptrs)
	if err != nil {
		t.Fatalf("readLeafPagesBatch: %v", err)
	}
	if len(got) != len(ptrs) {
		t.Fatalf("len(got)=%d want %d", len(got), len(ptrs))
	}
	if reader.batchWindowCalls != 1 {
		t.Fatalf("batchWindowCalls=%d want 1 (dead else-if regression)", reader.batchWindowCalls)
	}
	if reader.batchCalls != 0 {
		t.Fatalf("batchCalls=%d want 0 when read-ahead window is enabled", reader.batchCalls)
	}
	if reader.lastWindow == nil {
		t.Fatal("expected non-nil ReadAheadWindow passed to ReadUnsafeAppendBatchWithWindow")
	}
	if reader.singleCalls != 0 {
		t.Fatalf("singleCalls=%d want 0 (expected batched grouped-frame read)", reader.singleCalls)
	}
	for i := range ptrs {
		if !bytes.Equal(got[i], reader.pages[ptrs[i].ValuePtr()]) {
			t.Fatalf("page %d mismatch", i)
		}
	}
}

func TestReadLeafPagesBatch_OrdinaryRelocationSkipsReadAheadWindow(t *testing.T) {
	fileID, err := valuelog.EncodeFileID(valuelog.ReservedLeafLogLaneID, 43)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	rawFileID := page.ValueLogSegmentID(fileID)
	reader := &countingBatchLeafReader{
		pages: make(map[page.ValuePtr][]byte, 4),
	}
	ptrs := make([]page.LeafLogPtr, 4)
	for i := range ptrs {
		lp := page.LeafLogPtr{
			FileID: rawFileID,
			Offset: uint64(64 + i*4096),
		}
		ptrs[i] = lp
		reader.pages[lp.ValuePtr()] = bytes.Repeat([]byte{byte('k' + i)}, page.PageSize)
	}

	// Ordinary relocation leaves enableLeafReadAheadWindow=false so scattered
	// B+tree reads retain grouped-frame batching without 128 KiB speculative refills.
	ctx := &leafRefRewriteCtx{
		leafReader: reader,
	}
	got, err := ctx.readLeafPagesBatch(ptrs)
	if err != nil {
		t.Fatalf("readLeafPagesBatch: %v", err)
	}
	if len(got) != len(ptrs) {
		t.Fatalf("len(got)=%d want %d", len(got), len(ptrs))
	}
	if reader.batchCalls != 1 {
		t.Fatalf("batchCalls=%d want 1", reader.batchCalls)
	}
	if reader.batchWindowCalls != 0 {
		t.Fatalf("batchWindowCalls=%d want 0 (ordinary relocation must not use read-ahead window)", reader.batchWindowCalls)
	}
	if reader.singleCalls != 0 {
		t.Fatalf("singleCalls=%d want 0", reader.singleCalls)
	}
	for i := range ptrs {
		if !bytes.Equal(got[i], reader.pages[ptrs[i].ValuePtr()]) {
			t.Fatalf("page %d mismatch", i)
		}
	}
}
