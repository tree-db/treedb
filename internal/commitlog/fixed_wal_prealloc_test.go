package commitlog

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
)

func TestWritePreallocatedFixedWAL_TDBWAL4HeaderAndReplay(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	for _, capacity := range []int64{4 << 20, 16 << 20} {
		dir := t.TempDir()
		path := filepath.Join(dir, CommandSegmentName(0, 1))
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatal(err)
		}

		oldWrite := fixedWALInitializeWrite
		var writtenBytes atomic.Int64
		fixedWALInitializeWrite = func(w io.WriterAt, p []byte, off int64) error {
			writtenBytes.Add(int64(len(p)))
			return oldWrite(w, p, off)
		}
		state, err := writePreallocatedFixedWALCancelableWithStoreID(f, capacity, 42, nil)
		fixedWALInitializeWrite = oldWrite
		if err != nil {
			_ = f.Close()
			t.Fatalf("writePreallocatedFixedWAL(%d): %v", capacity, err)
		}
		info, statErr := f.Stat()
		_ = f.Close()
		if statErr != nil {
			t.Fatal(statErr)
		}
		if info.Size() != capacity {
			t.Fatalf("file size=%d, want %d", info.Size(), capacity)
		}
		if runtime.GOOS == "darwin" || runtime.GOOS == "linux" {
			if state.v4 && writtenBytes.Load() != 2*fixedWALHeaderSize {
				t.Fatalf("preallocated TDBWAL4 wrote %d bytes, want %d (8 KiB header+stop-witness)", writtenBytes.Load(), 2*fixedWALHeaderSize)
			}
		}

		// Reopen with Writer, append records, close, and verify replay.
		w, err := NewWriterWithOptions(path, Options{StoreID: 42})
		if err != nil {
			t.Fatalf("NewWriterWithOptions: %v", err)
		}
		frame := fixedWALLifecycleFrame(t, 256)
		frame.Version = CommandFrameVersionV2
		frame.DurabilityClass = CommandDurabilityRelaxed
		for i := uint64(1); i <= 16; i++ {
			frame.LSN = i
			if err := w.AppendCommand(frame); err != nil {
				_ = w.Close()
				t.Fatalf("AppendCommand(%d): %v", i, err)
			}
		}
		if err := w.Flush(); err != nil {
			_ = w.Close()
			t.Fatalf("Flush: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		r, err := NewReaderWithOptions(path, Options{StoreID: 42})
		if err != nil {
			t.Fatalf("NewReaderWithOptions: %v", err)
		}
		var count uint64
		for {
			env, err := r.ReadCommandFrameV2()
			if err != nil {
				if errors.Is(err, io.EOF) {
					break
				}
				_ = r.Close()
				t.Fatalf("ReadCommandFrameV2: %v", err)
			}
			count++
			if env.LSN != count {
				_ = r.Close()
				t.Fatalf("replayed LSN=%d, want %d", env.LSN, count)
			}
		}
		_ = r.Close()
		if count != 16 {
			t.Fatalf("replayed %d frames, want 16", count)
		}
	}
}

func TestRelaxedAheadReserve_UsesFastPreallocZeroFullZeroFill(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skip("fast prealloc applies on darwin/linux")
	}
	dir := t.TempDir()
	j, err := OpenCommandJournal(dir, CommandJournalOptions{
		SegmentTargetBytes: 64 << 20,
		AllowFixedOnAPFS:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if j.writer.fixed == nil {
		_ = j.Close()
		t.Skip("filesystem does not use fixed WAL containers")
	}

	oldWrite := fixedWALInitializeWrite
	var aheadWrittenBytes atomic.Int64
	fixedWALInitializeWrite = func(w io.WriterAt, p []byte, off int64) error {
		aheadWrittenBytes.Add(int64(len(p)))
		return oldWrite(w, p, off)
	}
	defer func() { fixedWALInitializeWrite = oldWrite }()

	// Write small relaxed frames (< fixedWALBulkStreamMinIncoming) past the
	// 12.5% relaxed ahead-reserve trigger (512 KiB on 4 MiB container) so
	// runFixedWALAhead prepares an 8 MiB successor via fast prealloc.
	smallFrame := fixedWALLifecycleFrame(t, 4<<10)
	smallFrame.Version = CommandFrameVersionV2
	smallFrame.DurabilityClass = CommandDurabilityRelaxed
	var accepted uint64
	for i := 0; i < 200; i++ {
		if _, err := j.AppendCommand(smallFrame); err != nil {
			_ = j.Close()
			t.Fatal(err)
		}
		accepted++
		if err := j.Flush(); err != nil {
			_ = j.Close()
			t.Fatal(err)
		}
		j.mu.Lock()
		started := j.fixedAhead != nil
		j.mu.Unlock()
		if started {
			break
		}
	}
	aheadWait(t, j, func(s *fixedWALAheadSlot) bool {
		return s != nil && s.ready
	})
	j.mu.Lock()
	usedPrealloc := j.fixedAhead != nil && j.fixedAhead.reserve != nil && j.fixedAhead.reserve.state != nil && j.fixedAhead.reserve.state.v4
	j.mu.Unlock()
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	if usedPrealloc {
		if got := aheadWrittenBytes.Load(); got > 2*fixedWALHeaderSize {
			t.Fatalf("relaxed ahead-reserve wrote %d bytes (expected <= %d bytes via fast prealloc, not full zero-fill)", got, 2*fixedWALHeaderSize)
		}
	} else if got := aheadWrittenBytes.Load(); got < fixedWALDefaultCapacity {
		t.Fatalf("zero-fill fallback ahead-reserve wrote %d bytes, want >= %d", got, fixedWALDefaultCapacity)
	}
	if accepted == 0 {
		t.Fatal("expected at least one accepted frame")
	}
}

func TestDurableAheadReserve_PreservesFullZeroFill(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	dir := t.TempDir()
	j, err := OpenCommandJournal(dir, CommandJournalOptions{
		SegmentTargetBytes: 64 << 20,
		AllowFixedOnAPFS:   false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if j.writer.fixed == nil {
		_ = j.Close()
		t.Skip("filesystem does not use fixed WAL containers in durable mode")
	}

	oldWrite := fixedWALInitializeWrite
	var aheadWrittenBytes atomic.Int64
	fixedWALInitializeWrite = func(w io.WriterAt, p []byte, off int64) error {
		aheadWrittenBytes.Add(int64(len(p)))
		return oldWrite(w, p, off)
	}
	defer func() { fixedWALInitializeWrite = oldWrite }()

	frame := fixedWALLifecycleFrame(t, 256<<10)
	for i := 0; i < 12; i++ {
		if _, err := j.AppendCommand(frame); err != nil {
			_ = j.Close()
			t.Fatal(err)
		}
		if err := j.Flush(); err != nil {
			_ = j.Close()
			t.Fatal(err)
		}
	}
	aheadWait(t, j, func(s *fixedWALAheadSlot) bool {
		return s != nil && s.ready
	})
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	if got := aheadWrittenBytes.Load(); got < fixedWALDefaultCapacity {
		t.Fatalf("durable ahead-reserve wrote only %d bytes, want full zero-fill >= %d", got, fixedWALDefaultCapacity)
	}
}

func TestRelaxedCheckpointReserve_AdoptedByExplicitRotation(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}
	dir := t.TempDir()
	j, err := OpenCommandJournal(dir, CommandJournalOptions{
		SegmentTargetBytes: 64 << 20,
		AllowFixedOnAPFS:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = j.Close() }()
	if j.writer.fixed == nil {
		t.Skip("filesystem does not use fixed WAL containers")
	}

	// Simulate non-APFS (AllowFixedOnAPFS: false) relaxed-only journal so the
	// fastPreallocMismatch predicate is exercised on all platforms including macOS.
	j.mu.Lock()
	j.writer.allowFixedOnAPFS = false
	j.mu.Unlock()

	relaxedFrame := fixedWALLifecycleFrame(t, 4<<10)
	relaxedFrame.Version = CommandFrameVersionV2
	relaxedFrame.DurabilityClass = CommandDurabilityRelaxed
	if _, err := j.AppendCommand(relaxedFrame); err != nil {
		t.Fatal(err)
	}
	if err := j.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := j.PrepareFixedWALCheckpointReserve(); err != nil {
		t.Fatal(err)
	}
	aheadWait(t, j, func(s *fixedWALAheadSlot) bool {
		return s != nil && s.reason == fixedWALForcedRotation && s.fastPrealloc && s.ready
	})

	if err := j.RotateActiveSegment(true); err != nil {
		t.Fatal(err)
	}
	snap := j.writer.fixedRotation.snapshot()
	if snap.AheadMismatches != 0 {
		t.Fatalf("relaxed-only checkpoint rotation rejected fastPrealloc reserve: aheadMismatches=%d", snap.AheadMismatches)
	}
	if snap.AheadClaims < 1 {
		t.Fatalf("relaxed-only checkpoint rotation did not adopt fastPrealloc reserve: aheadClaims=%d", snap.AheadClaims)
	}

	// Once a durable append arrives on a non-APFS journal, a fastPrealloc
	// checkpoint reserve must be cancelled/rejected instead of adopted.
	dir2 := t.TempDir()
	j2, err := OpenCommandJournal(dir2, CommandJournalOptions{
		SegmentTargetBytes: 64 << 20,
		AllowFixedOnAPFS:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = j2.Close() }()
	j2.mu.Lock()
	j2.writer.allowFixedOnAPFS = false
	j2.mu.Unlock()
	if _, err := j2.AppendCommand(relaxedFrame); err != nil {
		t.Fatal(err)
	}
	if err := j2.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := j2.PrepareFixedWALCheckpointReserve(); err != nil {
		t.Fatal(err)
	}
	aheadWait(t, j2, func(s *fixedWALAheadSlot) bool {
		return s != nil && s.reason == fixedWALForcedRotation && s.fastPrealloc && s.ready
	})
	durableFrame := fixedWALLifecycleFrame(t, 4<<10)
	if _, err := j2.AppendCommand(durableFrame); err != nil {
		t.Fatal(err)
	}
	j2.mu.Lock()
	afterDurableSlot := j2.fixedAhead
	j2.mu.Unlock()
	if afterDurableSlot != nil && afterDurableSlot.fastPrealloc && !afterDurableSlot.cancelled {
		t.Fatal("expected durable append to cancel pending fastPrealloc ahead reserve")
	}
}
