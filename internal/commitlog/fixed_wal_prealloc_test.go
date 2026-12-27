package commitlog

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"treedb.dev/internal/durabilitycut"
)

func TestWriteFallocatedFixedWAL_FallbackAndRoundTrip(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed creation unsupported")
	}

	// 1. Unsupported fallocate falls back cleanly to TDBWAL3 zero-filled init.
	t.Run("unsupported_fallback_tdbwal3", func(t *testing.T) {
		orig := fixedWALPreallocate
		fixedWALPreallocate = func(*os.File, int64) (bool, error) { return false, nil }
		t.Cleanup(func() { fixedWALPreallocate = orig })

		path := filepath.Join(t.TempDir(), "fallback.wal")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer f.Close()

		const capBytes = int64(64 << 10)
		state, err := writeFallocatedFixedWALCancelableWithStoreID(f, capBytes, 42, nil)
		if err != nil {
			t.Fatalf("writeFallocated fallback: %v", err)
		}
		if state.v4 || !state.tailZeroed || state.capacity != capBytes || state.storeID != 42 {
			t.Fatalf("unexpected fallback state: %+v", state)
		}
		var magic [8]byte
		if _, err := f.ReadAt(magic[:], 0); err != nil {
			t.Fatalf("ReadAt magic: %v", err)
		}
		if magic != fixedWALMagic {
			t.Fatalf("magic=%q want %q", magic, fixedWALMagic)
		}
	})

	// 2. durabilitycut active falls back to TDBWAL3 so crash-cut tests remain unchanged.
	t.Run("durabilitycut_fallback_tdbwal3", func(t *testing.T) {
		restore := durabilitycut.Install(func(durabilitycut.Event) error { return nil })
		defer restore()

		path := filepath.Join(t.TempDir(), "cut.wal")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer f.Close()

		const capBytes = int64(64 << 10)
		state, err := writeFallocatedFixedWALCancelableWithStoreID(f, capBytes, 7, nil)
		if err != nil {
			t.Fatalf("writeFallocated durabilitycut fallback: %v", err)
		}
		if state.v4 || !state.tailZeroed {
			t.Fatalf("expected TDBWAL3 under durabilitycut, got %+v", state)
		}
	})

	// 3. On Linux, relaxed ahead pressure rotation uses fallocated TDBWAL4,
	// survives direct-mmap relaxed appends + durable Sync + reopen + LSN scan,
	// while durable pressure rotation keeps TDBWAL3.
	t.Run("linux_relaxed_tdbwal4_vs_durable_tdbwal3", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("Linux fallocate test")
		}
		dir := t.TempDir()
		j, err := OpenCommandJournal(dir, CommandJournalOptions{
			SegmentTargetBytes: 64 << 20,
		})
		if err != nil {
			t.Fatalf("OpenCommandJournal: %v", err)
		}
		if j.writer == nil || j.writer.fixed == nil {
			_ = j.Close()
			t.Skip("filesystem does not use fixed WAL containers")
		}
		// Check whether TempDir supports fallocate mode 0.
		probePath := filepath.Join(dir, ".falloc-probe")
		pf, err := os.OpenFile(probePath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			_ = j.Close()
			t.Fatalf("open probe: %v", err)
		}
		supported, preErr := preallocateFixedWAL(pf, 64<<10)
		_ = pf.Close()
		_ = os.Remove(probePath)
		if preErr != nil || !supported {
			_ = j.Close()
			t.Skipf("TempDir does not support fallocate: supported=%v err=%v", supported, preErr)
		}

		// Drive relaxed point appends past the initial 4 MiB container to trigger
		// relaxed ahead reserve + pressure rotation.
		firstPath := j.Path()
		val := bytes.Repeat([]byte("a"), 256)
		var lastLSN uint64
		for i := 0; j.Path() == firstPath && i < 20000; i++ {
			lsn, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(
				CommandDurabilityRelaxed, 0, RawKVOpSet,
				[]byte("k"), val, uint64(i+1), true, false, nil, nil,
			)
			if err != nil {
				_ = j.Close()
				t.Fatalf("relaxed append %d: %v", i, err)
			}
			lastLSN = lsn
		}
		if j.Path() == firstPath {
			_ = j.Close()
			t.Fatal("relaxed appends did not rotate past initial 4 MiB container")
		}
		j.mu.Lock()
		rotatedFixed := j.writer.fixed
		rotatedPath := j.Path()
		j.mu.Unlock()
		if rotatedFixed == nil || !rotatedFixed.v4 || !rotatedFixed.tailZeroed {
			_ = j.Close()
			t.Fatalf("expected fallocated TDBWAL4 with tailZeroed=true, got %+v", rotatedFixed)
		}

		// Follow with more relaxed point appends + one durable append + Sync.
		for i := 0; i < 64; i++ {
			lsn, _, err := j.AppendRawKVPointCommandV2ObservedAndFlush(
				CommandDurabilityRelaxed, 0, RawKVOpDelete,
				[]byte("k"), nil, uint64(100000+i), true, false, nil, nil,
			)
			if err != nil {
				_ = j.Close()
				t.Fatalf("post-rotate relaxed delete %d: %v", i, err)
			}
			lastLSN = lsn
		}
		durFrame := fixedWALLifecycleFrame(t, 256)
		durFrame.Version = CommandFrameVersionV2
		durFrame.DurabilityClass = CommandDurabilityDurable
		durLSN, err := j.AppendCommand(durFrame)
		if err != nil {
			_ = j.Close()
			t.Fatalf("durable append on fallocated TDBWAL4: %v", err)
		}
		if durLSN != lastLSN+1 {
			_ = j.Close()
			t.Fatalf("durable LSN=%d want %d", durLSN, lastLSN+1)
		}
		if err := j.Sync(); err != nil {
			_ = j.Close()
			t.Fatalf("Sync on fallocated TDBWAL4: %v", err)
		}
		if err := j.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Verify rotated segment header magic is TDBWAL4 and every frame recovers
		// cleanly under both mmap and buffered NewReader modes.
		for _, buffered := range []bool{false, true} {
			tdbwal4RecycleWithBufferedMode(buffered, func() {
				r, rerr := NewReader(rotatedPath)
				if rerr != nil {
					t.Fatalf("NewReader(buffered=%v): %v", buffered, rerr)
				}
				defer r.Close()
				if r.fixed == nil || !r.fixed.v4 || r.fixed.tailZeroed {
					t.Fatalf("reopened buffered=%v: want v4=true tailZeroed=false, got %+v", buffered, r.fixed)
				}
				var count int
				var maxRead uint64
				for {
					env, e := r.ReadCommandFrameV2()
					if errors.Is(e, io.EOF) {
						break
					}
					if e != nil {
						t.Fatalf("ReadCommandFrameV2(buffered=%v): %v", buffered, e)
					}
					count++
					maxRead = env.LSN
				}
				if count != 66 || maxRead != durLSN {
					t.Fatalf("buffered=%v: count=%d maxLSN=%d want count=66 maxLSN=%d", buffered, count, maxRead, durLSN)
				}
			})
		}

		// Durable pressure rotation on a fresh journal must keep TDBWAL3.
		durDir := t.TempDir()
		dj, err := OpenCommandJournal(durDir, CommandJournalOptions{
			SegmentTargetBytes: 64 << 20,
		})
		if err != nil {
			t.Fatalf("OpenCommandJournal(durable): %v", err)
		}
		defer dj.Close()
		durFirstPath := dj.Path()
		bigDur := fixedWALLifecycleFrame(t, 128<<10)
		bigDur.Version = CommandFrameVersionV2
		bigDur.DurabilityClass = CommandDurabilityDurable
		for i := 0; dj.Path() == durFirstPath && i < 64; i++ {
			if _, err := dj.AppendCommand(bigDur); err != nil {
				t.Fatalf("durable append %d: %v", i, err)
			}
			if err := dj.Flush(); err != nil {
				t.Fatalf("durable flush %d: %v", i, err)
			}
		}
		if dj.Path() == durFirstPath {
			t.Fatal("durable appends did not rotate")
		}
		dj.mu.Lock()
		durFixed := dj.writer.fixed
		dj.mu.Unlock()
		if durFixed == nil || durFixed.v4 || !durFixed.tailZeroed {
			t.Fatalf("expected durable rotation to remain TDBWAL3 (v4=false, tailZeroed=true), got %+v", durFixed)
		}
	})
}
