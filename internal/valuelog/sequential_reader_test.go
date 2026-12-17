package valuelog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
)

func TestSequentialReader_ParityAndZeroGroupedFrameCachePopulation(t *testing.T) {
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

	// Write a mix of grouped compressed frames (multiple records per frame),
	// grouped uncompressed frames, and singleton records.
	type rec struct {
		ptr  page.ValuePtr
		want []byte
	}
	var recs []rec
	rid := uint64(1)

	// 1. Grouped compressed frames (block-compressed, 4 records per frame, 5 frames = 20 records)
	w.SetBlockCompression(BlockCodecSnappy, true)
	var compressedPtrs []page.ValuePtr
	for frame := 0; frame < 5; frame++ {
		batch := make([]Record, 4)
		for i := range batch {
			payload := []byte(fmt.Sprintf("frame-%02d-rec-%02d-%s", frame, i, bytes.Repeat([]byte("compressible-wikipedia-text "), 40)))
			batch[i] = Record{RID: rid, Value: payload}
			rid++
		}
		ptrs, err := w.AppendFrame(0, nil, batch)
		if err != nil {
			t.Fatalf("AppendFrame(compressed %d): %v", frame, err)
		}
		for i, p := range ptrs {
			recs = append(recs, rec{ptr: p, want: batch[i].Value})
			if i == 0 {
				compressedPtrs = append(compressedPtrs, p)
			}
		}
	}

	// 2. Grouped uncompressed frames (4 records per frame, 2 frames = 8 records)
	w.SetBlockCompression(BlockCodecSnappy, false)
	for frame := 0; frame < 2; frame++ {
		batch := make([]Record, 4)
		for i := range batch {
			payload := []byte(fmt.Sprintf("raw-frame-%02d-rec-%02d-%s", frame, i, bytes.Repeat([]byte("uncompressed "), 16)))
			batch[i] = Record{RID: rid, Value: payload}
			rid++
		}
		ptrs, err := w.AppendFrame(0, nil, batch)
		if err != nil {
			t.Fatalf("AppendFrame(uncompressed %d): %v", frame, err)
		}
		for i, p := range ptrs {
			recs = append(recs, rec{ptr: p, want: batch[i].Value})
		}
	}

	// 3. Singleton records
	for i := 0; i < 4; i++ {
		payload := []byte(fmt.Sprintf("singleton-%02d-%s", i, bytes.Repeat([]byte("solo "), 20)))
		ptr, err := w.Append(0, nil, rid, payload)
		if err != nil {
			t.Fatalf("Append(singleton %d): %v", i, err)
		}
		rid++
		recs = append(recs, rec{ptr: ptr, want: payload})
	}

	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	// Verify the compressed batches actually selected on-disk frame encoding.
	rawFile, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	for i, p := range compressedPtrs {
		frameStart := int(p.Offset-valueLogRecordCRCPrefixBytes) + HeaderSize
		if frameStart+FrameHeaderSize > len(rawFile) || rawFile[frameStart+1]&frameFlagEncoded == 0 {
			t.Fatalf("compressed batch[%d] was not block-encoded on disk (flags=0x%x)", i, rawFile[frameStart+1])
		}
	}

	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	set := mgr.CurrentSet()
	defer mgr.Release(set)

	f := set.Files[fileID]
	if f == nil {
		t.Fatalf("missing file %d in set", fileID)
	}
	if f.groupedFrameCache.Load() != nil {
		t.Fatalf("expected nil groupedFrameCache before SequentialReader")
	}

	sr := set.NewSequentialReader()
	defer sr.Close()

	// Verify exact parity + non-aliasing append semantics across all records.
	var dst []byte
	var saved [][]byte
	for i, tc := range recs {
		prefix := []byte("pfx:")
		got, err := sr.ReadAppend(tc.ptr, append(dst[:0], prefix...))
		if err != nil {
			t.Fatalf("SequentialReader.ReadAppend[%d]: %v", i, err)
		}
		if !bytes.HasPrefix(got, prefix) {
			t.Fatalf("record[%d] lost dst prefix", i)
		}
		val := got[len(prefix):]
		if !bytes.Equal(val, tc.want) {
			t.Fatalf("record[%d] mismatch: got len=%d want len=%d", i, len(val), len(tc.want))
		}
		// Copy into an independent slice via ReadAppend(ptr, nil) and ensure
		// later reads do not mutate earlier returned slices.
		owned, err := sr.ReadAppend(tc.ptr, nil)
		if err != nil {
			t.Fatalf("SequentialReader.ReadAppend(nil)[%d]: %v", i, err)
		}
		saved = append(saved, owned)
	}
	for i, tc := range recs {
		if !bytes.Equal(saved[i], tc.want) {
			t.Fatalf("saved[%d] mutated by subsequent reads", i)
		}
	}

	// SequentialReader must NOT allocate or populate File's shared groupedFrameCache.
	if f.groupedFrameCache.Load() != nil {
		t.Fatalf("groupedFrameCache unexpectedly initialized by SequentialReader")
	}

	// Verify Close releases internal buffers cleanly.
	sr.Close()
	if sr.frameBuf != nil || sr.rawScratch != nil || sr.hasFrame {
		t.Fatalf("Close did not release SequentialReader buffers")
	}
}

func TestSequentialReader_CorruptMmapLengthHintReturnsErrCorrupt(t *testing.T) {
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
	w.SetBlockCompression(BlockCodecSnappy, true)
	batch := []Record{
		{RID: 1, Value: bytes.Repeat([]byte("corrupt-hint-test "), 32)},
		{RID: 2, Value: bytes.Repeat([]byte("second-record "), 32)},
	}
	ptrs, err := w.AppendFrame(0, nil, batch)
	if err != nil {
		t.Fatalf("AppendFrame: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Corrupt the on-disk record header's valueLen to extend far past the
	// file/mmap boundary while leaving ptr's valid shorter length hint intact.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	start := int(ptrs[0].Offset - valueLogRecordCRCPrefixBytes)
	binary.LittleEndian.PutUint32(raw[start+16:start+20], 1<<28)
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()

	set := mgr.CurrentSet()
	defer mgr.Release(set)

	sr := set.NewSequentialReader()
	defer sr.Close()

	_, err = sr.ReadAppend(ptrs[0], nil)
	if !errors.Is(err, ErrCorrupt) && !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("expected ErrCorrupt/ErrRecordTooLarge for corrupt header length, got %v", err)
	}
}
