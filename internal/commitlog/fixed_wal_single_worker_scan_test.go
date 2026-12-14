package commitlog

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestTryScanFixedWALFileLSNsSingleWorkerParity(t *testing.T) {
	if !FixedWALCreationSupported() {
		t.Skip("fixed WAL creation unsupported")
	}
	if prev := runtime.GOMAXPROCS(0); prev < 2 {
		runtime.GOMAXPROCS(2)
		t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
	}

	buildV3 := func(t *testing.T, frames int) (string, []byte) {
		t.Helper()
		dir := t.TempDir()
		path := filepath.Join(dir, CommandSegmentName(0, 1))
		w, err := NewFixedWriterWithCapacity(path, 64<<10)
		if err != nil {
			t.Fatalf("NewFixedWriterWithCapacity: %v", err)
		}
		for i := 1; i <= frames; i++ {
			payload, err := EncodeRawKVBatchPayload([]RawKVOperation{{
				Op:    RawKVOpSet,
				Key:   []byte(fmt.Sprintf("scan-parity-key-%04d", i)),
				Value: bytes.Repeat([]byte{byte(i)}, 128),
			}})
			if err != nil {
				t.Fatalf("EncodeRawKVBatchPayload: %v", err)
			}
			if err := w.AppendCommandV2(CommandEnvelope{
				Version:         CommandFrameVersionV2,
				LSN:             uint64(i),
				Kind:            CommandKindRawKVBatch,
				Scope:           CommandScopeRawKV,
				PayloadFormat:   PayloadFormatRawKVBatchV1,
				DurabilityClass: CommandDurabilityRelaxed,
				Payload:         payload,
			}); err != nil {
				t.Fatalf("AppendCommandV2: %v", err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		return path, raw
	}

	assertParity := func(t *testing.T, path string, opts Options, wantHandled bool) {
		t.Helper()
		f, err := os.Open(path)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer f.Close()

		var lsns1, lsns4 []uint64
		var ends1, ends4 []int64
		log1, empty1, handled1, err1 := TryScanFixedWALFileLSNs(f, opts, 1, func(lsn uint64, logicalEnd int64) error {
			lsns1 = append(lsns1, lsn)
			ends1 = append(ends1, logicalEnd)
			return nil
		})
		log4, empty4, handled4, err4 := TryScanFixedWALFileLSNs(f, opts, 4, func(lsn uint64, logicalEnd int64) error {
			lsns4 = append(lsns4, lsn)
			ends4 = append(ends4, logicalEnd)
			return nil
		})
		if (err1 == nil) != (err4 == nil) || handled1 != handled4 || handled1 != wantHandled || empty1 != empty4 || log1 != log4 {
			t.Fatalf("parity mismatch: w1=(log=%d empty=%v handled=%v err=%v) w4=(log=%d empty=%v handled=%v err=%v) wantHandled=%v",
				log1, empty1, handled1, err1, log4, empty4, handled4, err4, wantHandled)
		}
		if !wantHandled {
			return
		}
		if len(lsns1) != len(lsns4) {
			t.Fatalf("lsn len mismatch: w1=%d w4=%d", len(lsns1), len(lsns4))
		}
		for i := range lsns1 {
			if lsns1[i] != lsns4[i] || ends1[i] != ends4[i] {
				t.Fatalf("entry[%d] mismatch: w1=(%d,%d) w4=(%d,%d)", i, lsns1[i], ends1[i], lsns4[i], ends4[i])
			}
		}
	}

	t.Run("v3_intact", func(t *testing.T) {
		path, _ := buildV3(t, 20)
		assertParity(t, path, Options{}, true)
	})

	t.Run("v3_max_segment_size_exceeded", func(t *testing.T) {
		path, _ := buildV3(t, 4)
		assertParity(t, path, Options{MaxSegmentSize: 32}, false)
	})

	t.Run("v3_nonzero_trailing_tail", func(t *testing.T) {
		_, raw := buildV3(t, 4)
		raw[len(raw)-1] = 0x7f
		corruptPath := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
		if err := os.WriteFile(corruptPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		assertParity(t, corruptPath, Options{}, false)
	})

	t.Run("v3_corrupt_extent_crc", func(t *testing.T) {
		_, raw := buildV3(t, 4)
		raw[fixedWALHeaderSize+72] ^= 0xff
		corruptPath := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
		if err := os.WriteFile(corruptPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		assertParity(t, corruptPath, Options{}, false)
	})

	t.Run("v3_uncommitted_relaxed_frontier", func(t *testing.T) {
		_, raw := buildV3(t, 4)
		binary.LittleEndian.PutUint64(raw[fixedWALRelaxedFrontierOffset:fixedWALRelaxedFrontierOffset+8], uint64(fixedWALHeaderSize))
		corruptPath := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
		if err := os.WriteFile(corruptPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		assertParity(t, corruptPath, Options{}, false)
	})

	t.Run("v4_recycled_with_stale_tail", func(t *testing.T) {
		const capacity = 64 << 10
		idOld := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
		idNew := [16]byte{16, 15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1}
		img := bytes.Repeat([]byte{0x5a}, capacity)
		tdbwal4RecycleWriteHeader(img, fixedWALMagicV4, idNew, capacity)
		pos := int64(fixedWALHeaderSize)
		logical := int64(0)
		for i := uint64(1); i <= 6; i++ {
			rec := tdbwal4RecycleEncodeFrameRecord(t, i, CommandDurabilityRelaxed, 128)
			pos, _ = tdbwal4RecycleWriteExtent(t, img, idNew, pos, logical, rec, i)
			logical += int64(len(rec))
		}
		staleRec := tdbwal4RecycleEncodeFrameRecord(t, 7, CommandDurabilityRelaxed, 128)
		tdbwal4RecycleWriteExtent(t, img, idOld, pos, logical, staleRec, 7)

		p := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
		if err := os.WriteFile(p, img, 0o600); err != nil {
			t.Fatal(err)
		}
		assertParity(t, p, Options{}, true)
	})
}

func BenchmarkTryScanFixedWALFileLSNsSingleWorker(b *testing.B) {
	if !FixedWALCreationSupported() {
		b.Skip("fixed WAL creation unsupported")
	}
	dir := b.TempDir()
	path := filepath.Join(dir, CommandSegmentName(0, 1))
	w, err := NewFixedWriterWithCapacity(path, 4<<20)
	if err != nil {
		b.Fatalf("NewFixedWriterWithCapacity: %v", err)
	}
	val := bytes.Repeat([]byte("x"), 128)
	for i := 1; i <= 2000; i++ {
		payload, err := EncodeRawKVBatchPayload([]RawKVOperation{{
			Op:    RawKVOpSet,
			Key:   []byte(fmt.Sprintf("bench-scan-key-%06d", i)),
			Value: val,
		}})
		if err != nil {
			b.Fatalf("EncodeRawKVBatchPayload: %v", err)
		}
		if err := w.AppendCommandV2(CommandEnvelope{
			Version:         CommandFrameVersionV2,
			LSN:             uint64(i),
			Kind:            CommandKindRawKVBatch,
			Scope:           CommandScopeRawKV,
			PayloadFormat:   PayloadFormatRawKVBatchV1,
			DurabilityClass: CommandDurabilityRelaxed,
			Payload:         payload,
		}); err != nil {
			b.Fatalf("AppendCommandV2: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatalf("Close: %v", err)
	}
	f, err := os.Open(path)
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer f.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, handled, err := TryScanFixedWALFileLSNs(f, Options{}, 1, func(_ uint64, _ int64) error { return nil })
		if err != nil || !handled {
			b.Fatalf("TryScanFixedWALFileLSNs=(%v, %v)", handled, err)
		}
	}
}
