package valuelog

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/engine/page"
)

type recordedWritebackHint struct {
	file   *os.File
	offset int64
	nbytes int64
}

func TestWriterAsyncWritebackThresholdAndMonotonicRanges(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value-l0-000001.log")
	fileID, err := EncodeFileID(0, 1)
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	if got := w.writebackThreshold(); got != valuelogWritebackStrideBytes {
		t.Fatalf("default writebackThreshold=%d want %d", got, valuelogWritebackStrideBytes)
	}

	const threshold = 64 << 10
	w.SetWritebackThresholdBytes(threshold)

	var hints []recordedWritebackHint
	w.writebackHintFn = func(f *os.File, offset, nbytes int64) error {
		hints = append(hints, recordedWritebackHint{file: f, offset: offset, nbytes: nbytes})
		return nil
	}

	// Small write + Flush below threshold must NOT trigger a writeback hint.
	smallVal := bytes.Repeat([]byte("a"), 16<<10)
	if _, err := w.Append(0, nil, 1, smallVal); err != nil {
		t.Fatalf("Append small: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush small: %v", err)
	}
	if len(hints) != 0 {
		t.Fatalf("expected 0 hints below threshold, got %+v", hints)
	}
	if w.writebackBytes != 0 {
		t.Fatalf("writebackBytes=%d want 0 below threshold", w.writebackBytes)
	}

	// Crossing threshold via subsequent appends + flush must hint [0, writtenFileBytes).
	for rid := uint64(2); rid <= 6; rid++ {
		if _, err := w.Append(0, nil, rid, smallVal); err != nil {
			t.Fatalf("Append rid=%d: %v", rid, err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush cross threshold: %v", err)
	}
	if len(hints) == 0 {
		t.Fatalf("expected at least 1 hint after crossing threshold")
	}

	// Also verify the raw writev path triggers monotonic non-overlapping hints.
	w.SetRawWritevStrategy(1, 2)
	recs := []Record{
		{RID: 100, Value: bytes.Repeat([]byte("b"), 40<<10)},
		{RID: 101, Value: bytes.Repeat([]byte("c"), 40<<10)},
	}
	var dst [2]page.ValuePtr
	if _, _, err := w.AppendRawFramesWritevInto(recs, 1, dst[:]); err != nil {
		t.Fatalf("AppendRawFramesWritevInto: %v", err)
	}
	if len(hints) < 2 {
		t.Fatalf("expected raw writev to emit an additional hint, got %+v", hints)
	}

	// Every hint must be strictly monotonic and non-overlapping: [prevEnd, nextEnd).
	var expectedOffset int64
	for i, h := range hints {
		if h.file != w.f {
			t.Fatalf("hint[%d].file=%p want %p", i, h.file, w.f)
		}
		if h.offset != expectedOffset {
			t.Fatalf("hint[%d].offset=%d want %d (hints=%+v)", i, h.offset, expectedOffset, hints)
		}
		if h.nbytes < threshold {
			t.Fatalf("hint[%d].nbytes=%d want >= %d", i, h.nbytes, threshold)
		}
		expectedOffset += h.nbytes
	}
	if expectedOffset != w.writebackBytes {
		t.Fatalf("hinted end=%d want writebackBytes=%d", expectedOffset, w.writebackBytes)
	}
}

func TestWriterAsyncWritebackRotationTailHint(t *testing.T) {
	dir := t.TempDir()
	path1 := filepath.Join(dir, "value-l0-000001.log")
	path2 := filepath.Join(dir, "value-l0-000002.log")
	path3 := filepath.Join(dir, "value-l0-000003.log")
	id1, _ := EncodeFileID(0, 1)
	id2, _ := EncodeFileID(0, 2)
	id3, _ := EncodeFileID(0, 3)

	w, err := NewWriter(path1, id1)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	const threshold = 64 << 10
	w.SetWritebackThresholdBytes(threshold)

	var hints []recordedWritebackHint
	w.writebackHintFn = func(f *os.File, offset, nbytes int64) error {
		hints = append(hints, recordedWritebackHint{file: f, offset: offset, nbytes: nbytes})
		return nil
	}

	// Write >1 threshold + a small below-threshold tail.
	file1 := w.f
	if _, err := w.Append(0, nil, 1, bytes.Repeat([]byte("x"), 70<<10)); err != nil {
		t.Fatalf("Append 1: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush 1: %v", err)
	}
	if len(hints) != 1 {
		t.Fatalf("hints after first chunk=%d want 1 (%+v)", len(hints), hints)
	}
	firstEnd := hints[0].offset + hints[0].nbytes

	if _, err := w.Append(0, nil, 2, bytes.Repeat([]byte("y"), 12<<10)); err != nil {
		t.Fatalf("Append tail: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush tail: %v", err)
	}
	if len(hints) != 1 {
		t.Fatalf("below-threshold tail must not hint on Flush, got %+v", hints)
	}
	seg1FinalSize := w.Size()

	// Unsynced rotation must hint the remaining tail [firstEnd, seg1FinalSize) before closing file1.
	if err := w.RotateToWithSync(path2, id2, false); err != nil {
		t.Fatalf("RotateToWithSync(false): %v", err)
	}
	if len(hints) != 2 {
		t.Fatalf("expected rotation tail hint, got %+v", hints)
	}
	tail := hints[1]
	if tail.file != file1 {
		t.Fatalf("tail hint file=%p want old file %p", tail.file, file1)
	}
	if tail.offset != firstEnd || tail.offset+tail.nbytes != seg1FinalSize {
		t.Fatalf("tail hint=[%d, %d) want [%d, %d)", tail.offset, tail.offset+tail.nbytes, firstEnd, seg1FinalSize)
	}
	if w.writebackBytes != 0 {
		t.Fatalf("writebackBytes after rotation=%d want 0", w.writebackBytes)
	}

	// New segment hints start fresh at offset 0.
	file2 := w.f
	if _, err := w.Append(0, nil, 3, bytes.Repeat([]byte("z"), 70<<10)); err != nil {
		t.Fatalf("Append seg2: %v", err)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush seg2: %v", err)
	}
	if len(hints) != 3 {
		t.Fatalf("expected seg2 hint, got %+v", hints)
	}
	if hints[2].file != file2 || hints[2].offset != 0 || hints[2].nbytes != w.Size() {
		t.Fatalf("seg2 hint=%+v want file=%p offset=0 nbytes=%d", hints[2], file2, w.Size())
	}

	// Synced rotation (syncCurrent=true) writes a small tail and fsyncs directly without redundant tail hint.
	if _, err := w.Append(0, nil, 4, bytes.Repeat([]byte("w"), 8<<10)); err != nil {
		t.Fatalf("Append seg2 tail: %v", err)
	}
	if err := w.RotateToWithSync(path3, id3, true); err != nil {
		t.Fatalf("RotateToWithSync(true): %v", err)
	}
	if len(hints) != 3 {
		t.Fatalf("synced rotation should not add extra hint before fsync, got %+v", hints)
	}
}

func TestWriterAsyncWritebackDisabledAndSyncParity(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		name := "enabled"
		if !enabled {
			name = "disabled"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "value-l0-000001.log")
			path2 := filepath.Join(dir, "value-l0-000002.log")
			id1, _ := EncodeFileID(0, 1)
			id2, _ := EncodeFileID(0, 2)

			w, err := NewWriter(path, id1)
			if err != nil {
				t.Fatalf("NewWriter: %v", err)
			}
			w.SetAsyncWriteback(enabled)
			w.SetWritebackThresholdBytes(32 << 10)

			var hints []recordedWritebackHint
			w.writebackHintFn = func(f *os.File, offset, nbytes int64) error {
				hints = append(hints, recordedWritebackHint{file: f, offset: offset, nbytes: nbytes})
				return nil
			}

			val1 := bytes.Repeat([]byte("1"), 40<<10)
			val2 := bytes.Repeat([]byte("2"), 8<<10)
			val3 := bytes.Repeat([]byte("3"), 40<<10)

			ptr1, err := w.Append(0, nil, 1, val1)
			if err != nil {
				t.Fatalf("Append 1: %v", err)
			}
			if err := w.Flush(); err != nil {
				t.Fatalf("Flush 1: %v", err)
			}
			ptr2, err := w.Append(0, nil, 2, val2)
			if err != nil {
				t.Fatalf("Append 2: %v", err)
			}
			if err := w.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			if w.writebackBytes != w.writtenFileBytes {
				t.Fatalf("Sync must advance writebackBytes=%d to writtenFileBytes=%d", w.writebackBytes, w.writtenFileBytes)
			}
			hintsAfterSync := len(hints)
			w.HintAsyncWriteback()
			if len(hints) != hintsAfterSync {
				t.Fatalf("HintAsyncWriteback after Sync must not re-hint synced bytes")
			}

			// Append another record, rotate unsynced, and sync second file.
			if err := w.RotateToWithSync(path2, id2, false); err != nil {
				t.Fatalf("RotateToWithSync: %v", err)
			}
			ptr3, err := w.Append(0, nil, 3, val3)
			if err != nil {
				t.Fatalf("Append 3: %v", err)
			}
			if err := w.Sync(); err != nil {
				t.Fatalf("Sync 2: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			if !enabled && len(hints) != 0 {
				t.Fatalf("disabled mode emitted hints: %+v", hints)
			}
			if enabled && len(hints) == 0 {
				t.Fatalf("enabled mode emitted 0 hints")
			}

			// Verify durability/read parity for every written pointer.
			mgr, err := NewManager(dir)
			if err != nil {
				t.Fatalf("NewManager: %v", err)
			}
			defer func() { _ = mgr.Close() }()

			for i, tc := range []struct {
				ptr  page.ValuePtr
				want []byte
			}{
				{ptr1, val1},
				{ptr2, val2},
				{ptr3, val3},
			} {
				got, err := mgr.Read(tc.ptr)
				if err != nil {
					t.Fatalf("Read[%d]: %v", i, err)
				}
				if !bytes.Equal(got, tc.want) {
					t.Fatalf("Read[%d] mismatch: len=%d want %d", i, len(got), len(tc.want))
				}
			}
		})
	}
}
