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

	// Cover sizes below, at, and above fixedWALExtentCRCCombineMinLen (128B)
	// as well as above the former 2048B threshold.
	valSizes := []int{8, 16, 48, 56, 64, 112, 120, 128, 192, 256, 512, 2048, 4096}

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
