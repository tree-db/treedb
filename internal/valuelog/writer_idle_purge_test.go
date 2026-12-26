package valuelog

import (
	"bytes"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/page"
	"treedb.dev/internal/crypto"
)

func TestWriterFlushReleasesIdleAppendBufAndPurgeIdleBuffersReclaimsScratchDictAndBlockZSTD(t *testing.T) {
	var nilWriter *Writer
	if nilWriter.HasRetainedIdleBuffers() {
		t.Fatal("nil *Writer reported HasRetainedIdleBuffers() == true")
	}
	nilWriter.PurgeIdleBuffers()

	t.Run("FlushReleasesIdleAppendBufAndPreservesUnflushedPendingBytes", func(t *testing.T) {
		drainWriterAppendBufPoolForTest()
		t.Cleanup(drainWriterAppendBufPoolForTest)

		dir := t.TempDir()
		path := filepath.Join(dir, "value-000001.log")
		w, err := NewWriter(path, page.ValueLogFileID(1))
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		defer func() { _ = w.Close() }()

		if w.HasRetainedIdleBuffers() {
			t.Fatal("fresh NewWriter reported HasRetainedIdleBuffers() == true")
		}
		if allocs := testing.AllocsPerRun(50, func() {
			if w.HasRetainedIdleBuffers() {
				t.Fatal("expected false")
			}
			w.PurgeIdleBuffers()
		}); allocs != 0 {
			t.Fatalf("expected 0 allocs on empty HasRetainedIdleBuffers/PurgeIdleBuffers, got %v", allocs)
		}

		payload := bytes.Repeat([]byte("small-append-payload-"), 32)
		ptr, err := w.Append(0, nil, 1, payload)
		if err != nil {
			t.Fatalf("Append: %v", err)
		}
		if cap(w.appendBuf) != defaultBufferSize {
			t.Fatalf("expected Append to allocate defaultBufferSize appendBuf, got cap=%d", cap(w.appendBuf))
		}
		if w.PendingBytes() == 0 {
			t.Fatal("expected PendingBytes() > 0 before Flush")
		}
		// While PendingBytes() > 0, HasRetainedIdleBuffers must report false and
		// PurgeIdleBuffers must leave pending bytes untouched.
		w.scratch = make([]byte, 0, 1024)
		if w.HasRetainedIdleBuffers() {
			t.Fatal("HasRetainedIdleBuffers() reported true while PendingBytes() > 0")
		}
		pendingBefore := w.PendingBytes()
		w.PurgeIdleBuffers()
		if got := w.PendingBytes(); got != pendingBefore {
			t.Fatalf("PurgeIdleBuffers altered PendingBytes(): got %d want %d", got, pendingBefore)
		}
		if cap(w.scratch) == 0 {
			t.Fatal("PurgeIdleBuffers cleared scratch while PendingBytes() > 0")
		}

		if err := w.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if w.appendBuf != nil || cap(w.appendBuf) != 0 {
			t.Fatalf("expected Flush() to release idle appendBuf to pool, got len=%d cap=%d", len(w.appendBuf), cap(w.appendBuf))
		}
		if got := len(writerAppendBufPool); got != 1 {
			t.Fatalf("expected writerAppendBufPool len=1 after Flush(), got %d", got)
		}
		// w.scratch is still retained after Flush(), so HasRetainedIdleBuffers() == true.
		if !w.HasRetainedIdleBuffers() {
			t.Fatal("expected HasRetainedIdleBuffers() == true when w.scratch is retained after Flush()")
		}
		w.PurgeIdleBuffers()
		if w.HasRetainedIdleBuffers() || cap(w.scratch) != 0 {
			t.Fatalf("expected PurgeIdleBuffers() to clear w.scratch, cap=%d", cap(w.scratch))
		}

		// Verify flushed record reads back losslessly.
		mgr, err := NewManager(dir)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = mgr.Close() }()
		if err := mgr.RegisterSegment(path, page.ValueLogFileID(1)); err != nil {
			t.Fatalf("RegisterSegment: %v", err)
		}
		got, err := mgr.Read(ptr)
		if err != nil {
			t.Fatalf("mgr.Read: %v", err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatal("flushed record payload mismatch")
		}
	})

	t.Run("PurgeReclaimsDictEncoderAndTransientCipherScratch", func(t *testing.T) {
		samples := make([][]byte, 64)
		for i := range samples {
			samples[i] = makeSyntheticDictSampleForBench(i, 2048)
		}
		const dictID = uint64(77)
		dict, err := buildBenchDict(uint32(dictID), samples)
		if err != nil {
			t.Fatalf("buildBenchDict: %v", err)
		}

		dir := t.TempDir()
		path := filepath.Join(dir, "value-000001.log")
		fileID := page.ValueLogFileID(1)
		w, err := NewWriter(path, fileID)
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		defer func() { _ = w.Close() }()

		kr, err := crypto.NewSingleKeyRing(1, bytes.Repeat([]byte{0x33}, 32))
		if err != nil {
			t.Fatalf("NewSingleKeyRing: %v", err)
		}
		cipher, err := crypto.NewFrameCipher(kr)
		if err != nil {
			t.Fatalf("NewFrameCipher: %v", err)
		}
		w.SetCipher(cipher)

		records := []Record{
			{RID: 1, Value: samples[0]},
			{RID: 2, Value: samples[1]},
		}
		ptrs1, stats1, err := w.AppendFrameWithStats(dictID, dict, records)
		if err != nil {
			t.Fatalf("AppendFrameWithStats(1): %v", err)
		}
		if !stats1.Kept {
			t.Fatalf("expected dict-compressed frame to be kept, got %+v", stats1)
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("Flush(1): %v", err)
		}
		if w.dictEncoder == nil || w.codecs == nil {
			t.Fatalf("expected dictEncoder and codecs populated before purge: enc=%v codecs=%v", w.dictEncoder != nil, w.codecs != nil)
		}
		if cap(w.rawScratch) == 0 || cap(w.encScratch) == 0 || cap(w.cipherScratch) == 0 {
			t.Fatalf("expected rawScratch/encScratch/cipherScratch populated, caps=(%d,%d,%d)", cap(w.rawScratch), cap(w.encScratch), cap(w.cipherScratch))
		}
		if !w.HasRetainedIdleBuffers() {
			t.Fatal("expected HasRetainedIdleBuffers() == true before PurgeIdleBuffers()")
		}

		w.PurgeIdleBuffers()
		if w.HasRetainedIdleBuffers() {
			t.Fatal("expected HasRetainedIdleBuffers() == false after PurgeIdleBuffers()")
		}
		if w.dictEncoder != nil || w.codecs != nil {
			t.Fatalf("expected dictEncoder and codecs nil after PurgeIdleBuffers()")
		}
		if cap(w.appendBuf) != 0 || cap(w.scratch) != 0 || cap(w.rawScratch) != 0 || cap(w.encScratch) != 0 || cap(w.blockScratch) != 0 || cap(w.cipherScratch) != 0 {
			t.Fatal("expected all append/transient scratch buffers nil after PurgeIdleBuffers()")
		}

		// Subsequent dict write lazily re-acquires encoder from codecs.encPool.
		ptrs2, stats2, err := w.AppendFrameWithStats(dictID, dict, []Record{
			{RID: 3, Value: samples[2]},
			{RID: 4, Value: samples[3]},
		})
		if err != nil {
			t.Fatalf("AppendFrameWithStats(2): %v", err)
		}
		if !stats2.Kept {
			t.Fatalf("expected post-purge dict frame to be kept, got %+v", stats2)
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("Flush(2): %v", err)
		}

		mgr, err := NewManager(dir)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = mgr.Close() }()
		mgr.SetCipher(cipher)
		mgr.SetDictLookup(func(id uint64) ([]byte, error) {
			if id == dictID {
				return dict, nil
			}
			return nil, ErrMissingDict
		})
		if err := mgr.RegisterSegment(path, fileID); err != nil {
			t.Fatalf("RegisterSegment: %v", err)
		}
		for idx, tc := range []struct {
			ptr  page.ValuePtr
			want []byte
		}{
			{ptrs1[0], samples[0]},
			{ptrs1[1], samples[1]},
			{ptrs2[0], samples[2]},
			{ptrs2[1], samples[3]},
		} {
			got, err := mgr.Read(tc.ptr)
			if err != nil {
				t.Fatalf("Read(%d): %v", idx, err)
			}
			if !bytes.Equal(got, tc.want) {
				t.Fatalf("Read(%d) mismatch", idx)
			}
		}
	})

	t.Run("PurgeReclaimsBlockCodecScratchZSTDLevelsByteSplit4AndLZ4", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "value-000002.log")
		fileID := page.ValueLogFileID(2)
		w, err := NewWriter(path, fileID)
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		defer func() { _ = w.Close() }()

		textVal := bytes.Repeat([]byte("block-zstd-idle-purge-payload-"), 64)
		for idx, level := range []zstd.EncoderLevel{
			zstd.SpeedFastest,
			zstd.SpeedDefault,
			zstd.SpeedBetterCompression,
		} {
			w.SetBlockCompression(BlockCodecZSTD, true)
			w.SetBlockZSTDLevel(level)
			if _, stats, err := w.AppendFrameWithStats(0, nil, []Record{{RID: uint64(10 + idx), Value: textVal}}); err != nil || !stats.Kept {
				t.Fatalf("AppendFrameWithStats(ZSTD level=%v): stats=%+v err=%v", level, stats, err)
			}
		}
		if w.blockCodecScratch.zstdSmallEnc == nil || w.blockCodecScratch.zstdSmallExtraEncs[0] == nil || w.blockCodecScratch.zstdSmallExtraEncs[1] == nil {
			t.Fatal("expected all 3 blockCodecScratch ZSTD small encoders populated")
		}

		// Populate ByteSplit4 splitScratch / planeScratch via float32 vector payload.
		vecBytes := make([]byte, 512*4)
		for i := 0; i < 512; i++ {
			binary.LittleEndian.PutUint32(vecBytes[i*4:], math.Float32bits(1.0+float32(i)*0.001))
		}
		w.SetBlockCompression(BlockCodecZSTD, true)
		w.SetBlockZSTDLevel(zstd.SpeedFastest)
		if _, stats, err := w.AppendFrameWithStats(0, nil, []Record{{RID: 20, Value: vecBytes}}); err != nil || !stats.Kept {
			t.Fatalf("AppendFrameWithStats(ByteSplit4): stats=%+v err=%v", stats, err)
		}
		if cap(w.blockCodecScratch.splitScratch) == 0 && cap(w.blockCodecScratch.planeScratch) == 0 {
			t.Fatal("expected ByteSplit4 scratch populated on blockCodecScratch")
		}

		// Populate LZ4 compressor on blockCodecScratch.
		w.SetBlockCompression(BlockCodecLZ4, true)
		if _, stats, err := w.AppendFrameWithStats(0, nil, []Record{{RID: 30, Value: textVal}}); err != nil || !stats.Kept {
			t.Fatalf("AppendFrameWithStats(LZ4): stats=%+v err=%v", stats, err)
		}
		if w.blockCodecScratch.lz4Compressor == nil {
			t.Fatal("expected lz4Compressor populated on blockCodecScratch")
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		if !w.blockCodecScratch.hasRetained() || !w.HasRetainedIdleBuffers() {
			t.Fatal("expected HasRetainedIdleBuffers() == true with populated blockCodecScratch")
		}

		w.PurgeIdleBuffers()
		if w.blockCodecScratch.hasRetained() || w.HasRetainedIdleBuffers() {
			t.Fatal("expected PurgeIdleBuffers() to release all blockCodecScratch encoders and buffers")
		}

		// Re-write ZSTD after purge and verify zero-error round-trip.
		w.SetBlockCompression(BlockCodecZSTD, true)
		w.SetBlockZSTDLevel(zstd.SpeedFastest)
		ptrs, stats, err := w.AppendFrameWithStats(0, nil, []Record{{RID: 40, Value: textVal}})
		if err != nil || !stats.Kept {
			t.Fatalf("post-purge AppendFrameWithStats(ZSTD): stats=%+v err=%v", stats, err)
		}
		if err := w.Flush(); err != nil {
			t.Fatalf("post-purge Flush: %v", err)
		}
		mgr, err := NewManager(dir)
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = mgr.Close() }()
		if err := mgr.RegisterSegment(path, fileID); err != nil {
			t.Fatalf("RegisterSegment: %v", err)
		}
		got, err := mgr.Read(ptrs[0])
		if err != nil || !bytes.Equal(got, textVal) {
			t.Fatalf("post-purge ZSTD read mismatch: err=%v", err)
		}
	})

	t.Run("CloseMuTryLockContentionAndConcurrentCloseRaceSafe", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "value-000003.log")
		w, err := NewWriter(path, page.ValueLogFileID(3))
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		w.SetBlockCompression(BlockCodecZSTD, true)
		if _, _, err := w.AppendFrameWithStats(0, nil, []Record{{RID: 1, Value: bytes.Repeat([]byte("race-close-"), 64)}}); err != nil {
			_ = w.Close()
			t.Fatalf("AppendFrameWithStats: %v", err)
		}
		if err := w.Flush(); err != nil {
			_ = w.Close()
			t.Fatalf("Flush: %v", err)
		}

		// When closeMu is held, HasRetainedIdleBuffers conservatively returns true
		// and PurgeIdleBuffers is a non-blocking no-op.
		w.closeMu.Lock()
		contendedHas := w.HasRetainedIdleBuffers()
		w.PurgeIdleBuffers()
		stillHasZstd := w.blockCodecScratch.zstdSmallEnc != nil
		w.closeMu.Unlock()
		if !contendedHas {
			t.Fatal("expected HasRetainedIdleBuffers() == true when closeMu is contended")
		}
		if !stillHasZstd {
			t.Fatal("expected PurgeIdleBuffers() to be a no-op when closeMu is contended")
		}

		// Hammer HasRetainedIdleBuffers / PurgeIdleBuffers concurrently with Close().
		var stop atomic.Bool
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for !stop.Load() {
					_ = w.HasRetainedIdleBuffers()
					w.PurgeIdleBuffers()
				}
			}()
		}
		if err := w.Close(); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("Close: %v", err)
		}
		stop.Store(true)
		wg.Wait()

		if w.HasRetainedIdleBuffers() {
			t.Fatal("closed *Writer reported HasRetainedIdleBuffers() == true")
		}
		if w.blockCodecScratch.hasRetained() {
			t.Fatal("closed *Writer retained blockCodecScratch")
		}
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("Stat(%s): %v", path, err)
		}
	})
}
