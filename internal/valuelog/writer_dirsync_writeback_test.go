package valuelog

import (
	"bufio"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/retainedalloc"
)

func TestNewWriterWithMetadataAndDirSync(t *testing.T) {
	dir := t.TempDir()
	var owner retainedalloc.Owner
	owner.Initialize(0)

	t.Run("InvokesCustomDirSyncAfterCreate", func(t *testing.T) {
		path := filepath.Join(dir, "value-l0-000001.log")
		fileID, err := EncodeFileID(0, 1)
		if err != nil {
			t.Fatal(err)
		}
		var calls int
		var syncedDir string
		w, err := NewWriterWithMetadataAndDirSync(path, fileID, &owner, func(gotDir string) error {
			calls++
			syncedDir = gotDir
			if _, statErr := os.Stat(path); statErr != nil {
				return statErr
			}
			return nil
		})
		if err != nil {
			t.Fatalf("NewWriterWithMetadataAndDirSync: %v", err)
		}
		stats := w.DurabilityStats()
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if runtime.GOOS != "windows" {
			if calls != 1 {
				t.Fatalf("custom dir sync calls=%d want 1", calls)
			}
			if syncedDir != filepath.Dir(path) {
				t.Fatalf("syncedDir=%q want %q", syncedDir, filepath.Dir(path))
			}
		}
		if stats.DirectorySyncCalls != 1 {
			t.Fatalf("DirectorySyncCalls=%d want 1", stats.DirectorySyncCalls)
		}
	})

	t.Run("PropagatesDirSyncErrorAndCleansUp", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("directory fsync callback is skipped on windows")
		}
		path := filepath.Join(dir, "value-l0-000002.log")
		fileID, err := EncodeFileID(0, 2)
		if err != nil {
			t.Fatal(err)
		}
		wantErr := errors.New("custom dir sync failed")
		w, err := NewWriterWithMetadataAndDirSync(path, fileID, &owner, func(string) error {
			return wantErr
		})
		if !errors.Is(err, wantErr) {
			if w != nil {
				_ = w.Close()
			}
			t.Fatalf("error=%v want %v", err, wantErr)
		}
		if w != nil {
			t.Fatalf("expected nil writer on dir sync error")
		}
	})

	t.Run("NilCustomDirSyncFallsBackToDefault", func(t *testing.T) {
		path := filepath.Join(dir, "value-l0-000003.log")
		fileID, err := EncodeFileID(0, 3)
		if err != nil {
			t.Fatal(err)
		}
		w, err := NewWriterWithMetadataAndDirSync(path, fileID, &owner, nil)
		if err != nil {
			t.Fatalf("NewWriterWithMetadataAndDirSync(nil): %v", err)
		}
		stats := w.DurabilityStats()
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if stats.DirectorySyncCalls != 1 {
			t.Fatalf("DirectorySyncCalls=%d want 1", stats.DirectorySyncCalls)
		}
	})

	if got := owner.Bytes(); got != 0 {
		t.Fatalf("retained metadata bytes=%d want 0 after closing all writers", got)
	}
}

func TestWriterFlushNoTrimAdvancesWriteback(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "value-l0-000010.log")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	defer func() {
		_ = f.Close()
	}()

	w := &Writer{
		f:      f,
		bw:     bufio.NewWriterSize(f, 64<<10),
		fileID: 10,
	}

	belowStride := make([]byte, valuelogWritebackStrideBytes/2)
	if _, err := w.bw.Write(belowStride); err != nil {
		t.Fatalf("bw.Write below stride: %v", err)
	}
	w.size += int64(len(belowStride))
	if err := w.flushNoTrim(); err != nil {
		t.Fatalf("flushNoTrim below stride: %v", err)
	}
	if w.writtenFileBytes != int64(len(belowStride)) {
		t.Fatalf("writtenFileBytes=%d want %d", w.writtenFileBytes, len(belowStride))
	}
	if w.writebackBytes != 0 {
		t.Fatalf("writebackBytes=%d want 0 below stride", w.writebackBytes)
	}

	// Crossing valuelogWritebackStrideBytes must advance writebackBytes.
	crossStride := make([]byte, valuelogWritebackStrideBytes/2)
	if _, err := w.bw.Write(crossStride); err != nil {
		t.Fatalf("bw.Write crossing stride: %v", err)
	}
	w.size += int64(len(crossStride))
	if err := w.flushNoTrim(); err != nil {
		t.Fatalf("flushNoTrim crossing stride: %v", err)
	}
	if w.writtenFileBytes != valuelogWritebackStrideBytes {
		t.Fatalf("writtenFileBytes=%d want %d", w.writtenFileBytes, valuelogWritebackStrideBytes)
	}
	if w.writebackBytes != w.writtenFileBytes {
		t.Fatalf("writebackBytes=%d want %d after crossing stride", w.writebackBytes, w.writtenFileBytes)
	}

	// While durabilitycut is enabled, flushNoTrim must not advance writebackBytes.
	restore := durabilitycut.Install(func(durabilitycut.Event) error { return nil })
	defer restore()

	nextStride := make([]byte, valuelogWritebackStrideBytes)
	if _, err := w.bw.Write(nextStride); err != nil {
		t.Fatalf("bw.Write under durabilitycut: %v", err)
	}
	w.size += int64(len(nextStride))
	if err := w.flushNoTrim(); err != nil {
		t.Fatalf("flushNoTrim under durabilitycut: %v", err)
	}
	if w.writtenFileBytes != 2*valuelogWritebackStrideBytes {
		t.Fatalf("writtenFileBytes=%d want %d", w.writtenFileBytes, 2*valuelogWritebackStrideBytes)
	}
	if w.writebackBytes != valuelogWritebackStrideBytes {
		t.Fatalf("writebackBytes=%d advanced under durabilitycut, want %d", w.writebackBytes, valuelogWritebackStrideBytes)
	}
}

func TestFramePreparerByteSplit4MatchesWriterOnGroupedRecords(t *testing.T) {
	// 4 records of 255 bytes each: each record is < byteSplit4MinBytes and not
	// 4-byte aligned, while the concatenated frame is 1020 bytes (>= 256 and
	// divisible by 4) with zero-heavy high bytes that would trigger
	// detectByteSplit4Mode on the concatenated buffer.
	records := make([]Record, 4)
	for i := range records {
		v := make([]byte, byteSplit4MinBytes-1)
		for j := 0; j < len(v); j += 4 {
			v[j] = byte((j / 4) % 8)
		}
		records[i] = Record{RID: uint64(i + 1), Value: v}
	}
	// Sanity-check that the concatenated payload WOULD trigger byteSplit4Mode
	// if FramePreparer checked the concatenated buffer instead of records[0].Value.
	var concat []byte
	for _, r := range records {
		concat = append(concat, r.Value...)
	}
	if detectByteSplit4Mode(concat) == byteSplit4None {
		t.Fatalf("test setup expected concatenated payload to trigger detectByteSplit4Mode")
	}

	p := NewFramePreparer()
	p.SetBlockCompression(BlockCodecZSTD, true)
	body, stats, err := p.PrepareFrameInto(nil, 0, nil, records)
	if err != nil {
		t.Fatalf("PrepareFrameInto: %v", err)
	}
	if !stats.Kept {
		t.Fatalf("expected compressed frame, got stats=%+v", stats)
	}
	if len(body) < FrameHeaderSize {
		t.Fatalf("frame body too short: %d", len(body))
	}
	if got := BlockCodec(body[3]); got != BlockCodecZSTD {
		t.Fatalf("prepared block codec=%v, want %v (must match Writer byteSplit4 per-record guard)", got, BlockCodecZSTD)
	}
}
