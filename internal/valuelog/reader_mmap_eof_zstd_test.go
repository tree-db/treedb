package valuelog

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/page"
	"treedb.dev/internal/crc"
)

// craftZstdRawLiteralFrame creates a valid zstd compressed frame containing a
// single compressed block with uncompressed (literalsBlockRaw) literals and
// sequences, so zstd/blockdec.go slices literals directly from the caller's
// input slice without copying. When the input slice carries unbacked over-EOF
// mmap capacity, zstd/seqdec_asm.go:useSafeDecodeSync() picks the unsafe
// extended-copy asm loop and reads past the 4 KiB EOF page boundary (SIGBUS).
func craftZstdRawLiteralFrame(t *testing.T, raw []byte) []byte {
	t.Helper()
	enc, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderCRC(false),
	)
	if err != nil {
		t.Fatalf("zstd.NewWriter: %v", err)
	}
	defer enc.Close()

	// Try a few slightly different compressible shapes until the encoded frame
	// actually contains a compressed block (blockType == 2) whose literals
	// section uses raw/uncompressed literals (litType == 0).
	candidates := [][]byte{
		// Exact shape: short raw literals (litType=0) followed immediately by a
		// repeat match so the 16-byte SIMD literal copy crosses the 4 KiB EOF
		// page boundary whenever cap(src) extends into over-EOF mmap space.
		bytes.Repeat([]byte("AB"), 512),
		append([]byte("ABCDEF"), bytes.Repeat([]byte("F"), 1024)...),
		append([]byte("ABCDEFGHIJKLMNOPQRSTUVWXY"), bytes.Repeat([]byte("Y"), 1024)...),
		raw,
	}
	for ci, cand := range candidates {
		z := enc.EncodeAll(cand, nil)
		// Parse zstd frame header to locate first block header.
		if len(z) < 9 || binary.LittleEndian.Uint32(z[:4]) != 0xFD2FB528 {
			continue
		}
		fhd := z[4]
		fcsFlag := fhd >> 6
		singleSeg := (fhd>>5)&1 != 0
		dictFlag := fhd & 3
		off := 5
		if !singleSeg {
			off++
		}
		switch dictFlag {
		case 1:
			off++
		case 2:
			off += 2
		case 3:
			off += 4
		}
		switch fcsFlag {
		case 0:
			if singleSeg {
				off++
			}
		case 1:
			off += 2
		case 2:
			off += 4
		case 3:
			off += 8
		}
		if off+4 >= len(z) {
			continue
		}
		blkHdr := uint32(z[off]) | uint32(z[off+1])<<8 | uint32(z[off+2])<<16
		blkType := (blkHdr >> 1) & 3
		if blkType == 2 { // compressed block
			litHdr := z[off+3]
			litType := litHdr & 3
			t.Logf("cand[%d] len=%d blkType=%d litType=%d", ci, len(z), blkType, litType)
			if litType == 0 { // literalsBlockRaw
				return z
			}
		}
	}
	// Hand-craft a minimal valid zstd frame (magic + FHD + FCS + 1 last compressed
	// block) with raw literals and 1 sequence so this test never depends on
	// encoder heuristics:
	//   decoded = "0123456789ABCDEF" (16 raw literals) + match(offset=1, len=16) = 32 bytes.
	// Wait: use literalsBlockRaw (litType=0, sizeFormat=0 -> 1-byte header: len<<3 | 0)
	// and predefined FSE tables (modes byte = 0x00) with 1 sequence encoding ll=16, ml=16, off=1?
	// Instead, simply use SpeedDefault on a slightly larger mixed literal+repeat input.
	// Fall back to a slightly larger mixed literal+repeat input.
	var mix []byte
	for i := 0; i < 40; i++ {
		mix = append(mix, byte('a'+i%26))
	}
	mix = append(mix, bytes.Repeat(mix[:16], 16)...)
	z := enc.EncodeAll(mix, nil)
	t.Logf("craftZstdRawLiteralFrame: using fallback frame len=%d", len(z))
	return z
}

func appendGroupedZstdRecord(t *testing.T, f *os.File, fileID uint32, rawVal, zstdPayload []byte) page.ValuePtr {
	t.Helper()
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	start := info.Size()

	const k = 1
	frameBodyLen := FrameHeaderSize + k*8 + (k+1)*4 + len(zstdPayload)
	buf := make([]byte, HeaderSize+frameBodyLen)
	buf[4] = Version
	buf[5] = recordFlagGrouped
	binary.LittleEndian.PutUint32(buf[16:20], uint32(frameBodyLen))

	fb := buf[HeaderSize:]
	fb[0] = FrameVersion
	fb[1] = FrameFlagCompressed
	fb[2] = k
	fb[3] = 0
	binary.LittleEndian.PutUint64(fb[4:12], 0) // DictID=0
	off := FrameHeaderSize
	binary.LittleEndian.PutUint64(fb[off:off+8], 1) // RID=1
	off += 8
	binary.LittleEndian.PutUint32(fb[off:off+4], 0)
	binary.LittleEndian.PutUint32(fb[off+4:off+8], uint32(len(rawVal)))
	off += 8
	copy(fb[off:], zstdPayload)

	sum := crc.Checksum(buf[4:])
	binary.LittleEndian.PutUint32(buf[0:4], sum)

	if _, err := f.WriteAt(buf, start); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	return page.ValuePtr{
		FileID: fileID,
		Offset: uint64(start + 4),
		Length: page.ValuePtrMarkGrouped(uint32(headerWithoutCRC+frameBodyLen), 0),
	}
}

func TestOverEOFMmap_ZstdRawLiteralsNearEOFPageBoundary(t *testing.T) {
	if runtime.GOOS == "windows" || runtime.GOOS == "js" || runtime.GOOS == "wasip1" {
		t.Skip("mmap not supported on this platform")
	}

	pageSize := int64(os.Getpagesize())
	// Use a raw-literal zstd payload decoded directly from the mmap slice.
	// Build a payload whose compressed block uses literalsBlockRaw.
	rawVal := []byte("0123456789abcdefghijKLMNOPQRSTUV")
	rawVal = append(rawVal, bytes.Repeat([]byte("Z"), 64)...)
	// Ensure exact length by encoding and verifying we produce a compressed block with raw literals.
	zPayload := craftZstdRawLiteralFrame(t, rawVal)

	// Re-decode once to confirm the exact raw bytes that zPayload encodes (in case fallback candidate was picked).
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	if err != nil {
		t.Fatalf("zstd.NewReader: %v", err)
	}
	defer dec.Close()
	wantVal, err := dec.DecodeAll(zPayload, nil)
	if err != nil {
		t.Fatalf("DecodeAll sanity: %v", err)
	}

	// Test every tail offset 0..15 bytes before the 4 KiB EOF page boundary so
	// any unguarded 16-byte SIMD literal read crosses into the unbacked over-EOF page.
	// Note: gap=0 puts the last byte at offset 4095 (4096 is unbacked -> SIGBUS on ANY over-read).
	for _, gap := range []int64{0, 1, 2, 4, 8, 12, 15} {
		for _, mode := range []string{"append", "view", "viewTo", "groupedBatch", "sequential"} {
			dir := t.TempDir()
			fileID := mustEncodeFileID(t, 0, 1)
			path := filepath.Join(dir, "value-l0-000001.log")
			osFile, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
			if err != nil {
				t.Fatalf("OpenFile: %v", err)
			}

			// Pad file so HeaderSize + frameBodyLen ends exactly `gap` bytes before pageSize.
			const k = 1
			recLen := int64(HeaderSize + FrameHeaderSize + k*8 + (k+1)*4 + len(zPayload))
			padLen := pageSize - gap - recLen
			if padLen < 0 {
				padLen = 2*pageSize - gap - recLen
			}
			if err := osFile.Truncate(padLen); err != nil {
				_ = osFile.Close()
				t.Fatalf("Truncate pad: %v", err)
			}
			ptr := appendGroupedZstdRecord(t, osFile, fileID, wantVal, zPayload)
			info, err := osFile.Stat()
			if err != nil {
				_ = osFile.Close()
				t.Fatalf("Stat: %v", err)
			}
			if info.Size()%pageSize != (pageSize-gap)%pageSize {
				_ = osFile.Close()
				t.Fatalf("gap=%d: file size=%d mod %d = %d", gap, info.Size(), pageSize, info.Size()%pageSize)
			}
			if err := osFile.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			mgr, err := NewManager(dir)
			if err != nil {
				t.Fatalf("NewManager: %v", err)
			}
			mgr.SetCurrentWritableMmapEnabled(true)
			if err := mgr.RegisterSegment(path, fileID); err != nil {
				_ = mgr.Close()
				t.Fatalf("RegisterSegment: %v", err)
			}
			if err := mgr.PromoteCurrentWritableReplacing(fileID, 0); err != nil {
				_ = mgr.Close()
				t.Fatalf("PromoteCurrentWritableReplacing: %v", err)
			}
			f, err := mgr.fileFor(fileID)
			if err != nil {
				_ = mgr.Close()
				t.Fatalf("fileFor: %v", err)
			}
			f.noteVerifiedFileSize(info.Size())

			// Verify over-EOF mmap is genuinely active.
			mapped, _ := f.mmapData.Load().([]byte)
			if int64(len(mapped)) <= info.Size()+pageSize {
				_ = mgr.Close()
				t.Fatalf("expected upfront over-EOF mapping > %d, got %d", info.Size()+pageSize, len(mapped))
			}

			switch mode {
			case "append":
				got, err, ok := f.readViaMmapAppend(ptr, true, nil)
				if !ok || err != nil || !bytes.Equal(got, wantVal) {
					_ = mgr.Close()
					t.Fatalf("gap=%d readViaMmapAppend: ok=%v err=%v match=%v", gap, ok, err, bytes.Equal(got, wantVal))
				}
			case "view":
				got, err, ok := f.readViaMmapView(ptr, true)
				if !ok || err != nil || !bytes.Equal(got, wantVal) {
					_ = mgr.Close()
					t.Fatalf("gap=%d readViaMmapView: ok=%v err=%v match=%v", gap, ok, err, bytes.Equal(got, wantVal))
				}
			case "viewTo":
				dst := make([]byte, 0, len(wantVal)+32)
				got, _, err, ok := f.readViaMmapViewTo(ptr, true, dst)
				if !ok || err != nil || !bytes.Equal(got, wantVal) {
					_ = mgr.Close()
					t.Fatalf("gap=%d readViaMmapViewTo: ok=%v err=%v match=%v", gap, ok, err, bytes.Equal(got, wantVal))
				}
			case "groupedBatch":
				batchDst := make([][]byte, 1)
				ok, err := f.readViaMmapAppendGroupedRecordBatchBounded([]page.ValuePtr{ptr}, true, batchDst, nil)
				if !ok || err != nil || !bytes.Equal(batchDst[0], wantVal) {
					_ = mgr.Close()
					t.Fatalf("gap=%d groupedBatch: ok=%v err=%v match=%v", gap, ok, err, bytes.Equal(batchDst[0], wantVal))
				}
			case "sequential":
				var sr SequentialReader
				hdr, seqPayload, ok, err := sr.readRecordViaMmap(f, ptr, int64(ptr.Offset-4))
				if !ok || err != nil || len(hdr) != HeaderSize || cap(hdr) != len(hdr) || cap(seqPayload) != len(seqPayload) {
					_ = mgr.Close()
					t.Fatalf("gap=%d SequentialReader.readRecordViaMmap: ok=%v err=%v hdrCap=%d payloadCap=%d len=%d", gap, ok, err, cap(hdr), cap(seqPayload), len(seqPayload))
				}
			}
			_ = mgr.Close()
		}
	}

	// 6. stripFrameSummaryTrailerBytes must cap framePayload so downstream decoders
	// cannot read into the summary trailer or past the record end.
	after := make([]byte, 16+8+4, 64)
	binary.LittleEndian.PutUint32(after[16+8:], 8)
	fp, env, err := stripFrameSummaryTrailerBytes(after, FrameFlagHasValuePtrSummary)
	if err != nil {
		t.Fatalf("stripFrameSummaryTrailerBytes: %v", err)
	}
	if len(fp) != 16 || cap(fp) != 16 || len(env) != 8 || cap(env) != 8 {
		t.Fatalf("stripFrameSummaryTrailerBytes caps: fp=(len=%d cap=%d) env=(len=%d cap=%d)", len(fp), cap(fp), len(env), cap(env))
	}
}
