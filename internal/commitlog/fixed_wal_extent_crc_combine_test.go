package commitlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/internal/crc"
)

func TestFixedWALExtentCRCCombineBoundaryParity(t *testing.T) {
	if !FixedWALCreationSupported() || !fixedWALWritableMmapArchSupported() {
		t.Skip("fixed WAL writable mmap unsupported on this platform")
	}

	// Cover sizes below 64B (point deletes / tiny sets), 64..191B, and >= 192B
	// as well as above the former 2048B threshold.
	valSizes := []int{0, 1, 4, 8, 16, 48, 56, 64, 112, 120, 128, 192, 256, 512, 2048, 4096}

	t.Run("direct_mmap_point_and_command", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
		w, err := NewFixedWriterWithCapacity(path, 256<<10)
		if err != nil {
			t.Fatalf("NewFixedWriterWithCapacity: %v", err)
		}
		defer w.Close()

		var lsn uint64
		for _, sz := range valSizes {
			lsn++
			key := []byte(fmt.Sprintf("crc-combine-point-k-%04d", sz))
			val := bytes.Repeat([]byte{byte(sz%251 + 1)}, sz)
			valLen, payloadLen, frameSize, err := trustedRawKVPointCommandFrameLens(RawKVOpSet, key, val, lsn)
			if err != nil {
				t.Fatalf("trustedRawKVPointCommandFrameLens(%d): %v", sz, err)
			}
			handled, err := w.tryAppendFixedRawKVPointCommandV2DirectMmap(CommandDurabilityRelaxed, lsn, 0, RawKVOpSet, key, val, lsn, valLen, payloadLen, frameSize)
			if err != nil || !handled {
				t.Fatalf("direct point(%d)=(%v, %v), want (true, nil)", sz, handled, err)
			}

			lsn++
			delKey := []byte(fmt.Sprintf("dk-%d", sz))
			delValLen, delPayloadLen, delFrameSize, err := trustedRawKVPointCommandFrameLens(RawKVOpDelete, delKey, nil, lsn)
			if err != nil {
				t.Fatalf("trustedRawKVPointCommandFrameLens(del %d): %v", sz, err)
			}
			handled, err = w.tryAppendFixedRawKVPointCommandV2DirectMmap(CommandDurabilityRelaxed, lsn, 0, RawKVOpDelete, delKey, nil, lsn, delValLen, delPayloadLen, delFrameSize)
			if err != nil || !handled {
				t.Fatalf("direct delete(%d)=(%v, %v), want (true, nil)", sz, handled, err)
			}

			lsn++
			batchPayload, err := EncodeRawKVBatchPayload([]RawKVOperation{{
				Op:    RawKVOpSet,
				Key:   []byte(fmt.Sprintf("crc-combine-batch-k-%04d", sz)),
				Value: val,
			}})
			if err != nil {
				t.Fatalf("EncodeRawKVBatchPayload(%d): %v", sz, err)
			}
			plan, err := prepareCommandFrameV2Encoding(CommandEnvelope{
				Version:         CommandFrameVersionV2,
				LSN:             lsn,
				Kind:            CommandKindRawKVBatch,
				Scope:           CommandScopeRawKV,
				PayloadFormat:   PayloadFormatRawKVBatchV1,
				DurabilityClass: CommandDurabilityRelaxed,
				Payload:         batchPayload,
			})
			if err != nil {
				t.Fatalf("prepareCommandFrameV2Encoding(%d): %v", sz, err)
			}
			handled, err = w.tryAppendFixedCommandV2DirectMmap(plan)
			if err != nil || !handled {
				t.Fatalf("direct command(%d)=(%v, %v), want (true, nil)", sz, handled, err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		verifyFixedWALReaderAndScan(t, path, lsn)
	})

	t.Run("flush_extent_durable", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), CommandSegmentName(0, 1))
		w, err := NewFixedWriterWithCapacity(path, 256<<10)
		if err != nil {
			t.Fatalf("NewFixedWriterWithCapacity: %v", err)
		}
		defer w.Close()

		var lsn uint64
		for _, sz := range valSizes {
			lsn++
			batchPayload, err := EncodeRawKVBatchPayload([]RawKVOperation{{
				Op:    RawKVOpSet,
				Key:   []byte(fmt.Sprintf("crc-combine-durable-k-%04d", sz)),
				Value: bytes.Repeat([]byte{byte(sz%251 + 1)}, sz),
			}})
			if err != nil {
				t.Fatalf("EncodeRawKVBatchPayload(%d): %v", sz, err)
			}
			if err := w.AppendCommandV2(CommandEnvelope{
				Version:         CommandFrameVersionV2,
				LSN:             lsn,
				Kind:            CommandKindRawKVBatch,
				Scope:           CommandScopeRawKV,
				PayloadFormat:   PayloadFormatRawKVBatchV1,
				DurabilityClass: CommandDurabilityDurable,
				Payload:         batchPayload,
			}); err != nil {
				t.Fatalf("AppendCommandV2(%d): %v", sz, err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		verifyFixedWALReaderAndScan(t, path, lsn)
	})
}

func verifyFixedWALReaderAndScan(t *testing.T, path string, wantCount uint64) {
	t.Helper()
	r, err := NewReader(path)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	defer r.Close()
	var got uint64
	for {
		env, rerr := r.ReadCommandFrameV2()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			t.Fatalf("ReadCommandFrameV2: %v", rerr)
		}
		got++
		if env.LSN != got {
			t.Fatalf("reader LSN=%d want %d", env.LSN, got)
		}
	}
	if got != wantCount {
		t.Fatalf("reader count=%d want %d", got, wantCount)
	}

	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer f.Close()
	for _, workers := range []int{1, 4} {
		var scanned uint64
		_, emptyFixed, handled, scanErr := TryScanFixedWALFileLSNs(f, Options{}, workers, func(lsn uint64, _ int64) error {
			scanned++
			if lsn != scanned {
				return fmt.Errorf("worker=%d lsn=%d want %d", workers, lsn, scanned)
			}
			return nil
		})
		if scanErr != nil || !handled || emptyFixed || scanned != wantCount {
			t.Fatalf("TryScanFixedWALFileLSNs(workers=%d)=(scanned=%d empty=%v handled=%v err=%v), want (%d, false, true, nil)",
				workers, scanned, emptyFixed, handled, scanErr, wantCount)
		}
	}
}

func TestFixedWALExtentWitnessHeaderAndCombineBitExact(t *testing.T) {
	t.Parallel()

	var state fixedWAL
	for i := range state.identity {
		state.identity[i] = byte(0x11 + i*7)
	}

	// 1. Short headers (< 92 B) must never panic and must equal crc.Checksum(header).
	var nilState *fixedWAL
	if got, want := state.extentWitnessHeaderCRC(nil), crc.Checksum(nil); got != want {
		t.Fatalf("nil header got=0x%08x want=0x%08x", got, want)
	}
	if got, want := nilState.extentWitnessHeaderCRC(nil), crc.Checksum(nil); got != want {
		t.Fatalf("nil state + nil header got=0x%08x want=0x%08x", got, want)
	}
	raw := make([]byte, fixedWALWitnessSize+16)
	for i := range raw {
		raw[i] = byte(i*29 + 3)
	}
	for _, n := range []int{0, 1, 7, 8, 23, 24, 63, 64, 91} {
		short := raw[:n]
		want := crc.Checksum(short)
		if got := state.extentWitnessHeaderCRC(short); got != want {
			t.Fatalf("short header len=%d got=0x%08x want=0x%08x", n, got, want)
		}
		if got := nilState.extentWitnessHeaderCRC(short); got != want {
			t.Fatalf("nilState short header len=%d got=0x%08x want=0x%08x", n, got, want)
		}
	}

	// 2. Canonical 96-byte witness headers, fail-closed fallbacks, and identity rotations.
	var header [fixedWALWitnessSize]byte
	copy(header[:8], fixedWALExtentMagic[:])
	copy(header[8:24], state.identity[:])
	for step := uint64(1); step <= 16; step++ {
		binary.LittleEndian.PutUint64(header[24:32], 4096+step*256)
		binary.LittleEndian.PutUint64(header[32:40], step*80)
		binary.LittleEndian.PutUint64(header[40:48], 72+step)
		binary.LittleEndian.PutUint64(header[48:56], 4352+step*256)
		binary.LittleEndian.PutUint64(header[56:64], step)
		binary.LittleEndian.PutUint64(header[64:72], step)
		binary.LittleEndian.PutUint32(header[72:76], uint32(0x9e3779b9*step))

		want := crc.Checksum(header[:92])
		if got := state.extentWitnessHeaderCRC(header[:]); got != want {
			t.Fatalf("canonical header step=%d got=0x%08x want=0x%08x", step, got, want)
		}
		if got := nilState.extentWitnessHeaderCRC(header[:]); got != want {
			t.Fatalf("nilState canonical header step=%d got=0x%08x want=0x%08x", step, got, want)
		}
	}

	// Wrong magic fallback.
	badMagic := header
	copy(badMagic[:8], fixedWALEndMagic[:])
	if got, want := state.extentWitnessHeaderCRC(badMagic[:]), crc.Checksum(badMagic[:92]); got != want {
		t.Fatalf("bad magic fallback got=0x%08x want=0x%08x", got, want)
	}

	// Wrong identity fallback.
	badID := header
	badID[15] ^= 0xff
	if got, want := state.extentWitnessHeaderCRC(badID[:]), crc.Checksum(badID[:92]); got != want {
		t.Fatalf("bad identity fallback got=0x%08x want=0x%08x", got, want)
	}

	// Rotate state.identity and ensure cached prefix refreshes automatically.
	for i := range state.identity {
		state.identity[i] ^= 0x5a
	}
	// Old header no longer matches rotated identity -> fail-closed fallback still matches.
	if got, want := state.extentWitnessHeaderCRC(header[:]), crc.Checksum(header[:92]); got != want {
		t.Fatalf("stale header after identity rotation got=0x%08x want=0x%08x", got, want)
	}
	// Updated header with new identity refreshes cache and matches bit-for-bit.
	copy(header[8:24], state.identity[:])
	binary.LittleEndian.PutUint64(header[56:64], 999)
	if got, want := state.extentWitnessHeaderCRC(header[:]), crc.Checksum(header[:92]); got != want {
		t.Fatalf("rotated identity header got=0x%08x want=0x%08x", got, want)
	}
	if !state.headerPrefixValid || state.headerPrefixIdentity != state.identity {
		t.Fatalf("headerPrefixIdentity did not refresh after identity rotation")
	}

	// 3. Unconditional 8-byte segment header + frame CRC combine parity across <64B, 64..191B, >=192B.
	for frameLen := 1; frameLen <= 512; frameLen++ {
		seg := make([]byte, segmentHeaderSize+frameLen)
		for i := segmentHeaderSize; i < len(seg); i++ {
			seg[i] = byte((i*37 + frameLen*13) & 0xff)
		}
		frame := seg[segmentHeaderSize:]
		frameCRC := crc.Checksum(frame)
		binary.LittleEndian.PutUint32(seg[:4], uint32(frameLen))
		binary.LittleEndian.PutUint32(seg[4:8], frameCRC)

		got := crc32IEEECombine(crc.Checksum(seg[:segmentHeaderSize]), frameCRC, len(frame))
		want := crc.Checksum(seg)
		if got != want {
			t.Fatalf("combine frameLen=%d (segLen=%d) got=0x%08x want=0x%08x", frameLen, len(seg), got, want)
		}
	}
}

var benchExtentCRCCombineSink uint32

func BenchmarkFixedWALExtentCRCCombineVsRehash(b *testing.B) {
	for _, payloadLen := range []int{64, 128, 192, 256, 512, 2048} {
		seg := make([]byte, segmentHeaderSize+payloadLen)
		for i := range seg {
			seg[i] = byte(i*31 + 7)
		}
		frame := seg[segmentHeaderSize:]
		frameCRC := crc.Checksum(frame)
		binary.LittleEndian.PutUint32(seg[:4], uint32(payloadLen))
		binary.LittleEndian.PutUint32(seg[4:8], frameCRC)

		b.Run(fmt.Sprintf("rehash/%dB", payloadLen), func(b *testing.B) {
			b.ReportAllocs()
			var sum uint32
			for i := 0; i < b.N; i++ {
				sum ^= crc.Checksum(seg)
			}
			benchExtentCRCCombineSink = sum
		})
		b.Run(fmt.Sprintf("combine/%dB", payloadLen), func(b *testing.B) {
			b.ReportAllocs()
			var sum uint32
			for i := 0; i < b.N; i++ {
				sum ^= crc32IEEECombine(crc.Checksum(seg[:segmentHeaderSize]), frameCRC, payloadLen)
			}
			benchExtentCRCCombineSink = sum
		})
	}
}
