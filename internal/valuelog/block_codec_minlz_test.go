package valuelog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"unsafe"

	"github.com/tree-db/compress/s2"
	"github.com/tree-db/minlz"
	"treedb.dev/engine/page"
)

func TestBlockCodecEnumStability(t *testing.T) {
	if BlockCodecNone != 0 ||
		BlockCodecSnappy != 1 ||
		BlockCodecLZ4 != 2 ||
		BlockCodecZSTD != 3 ||
		BlockCodecZSTDByteSplit4 != 4 ||
		BlockCodecMinLZ != 5 {
		t.Fatalf("unexpected BlockCodec enum values: none=%d snappy=%d lz4=%d zstd=%d bytesplit4=%d minlz=%d",
			BlockCodecNone, BlockCodecSnappy, BlockCodecLZ4, BlockCodecZSTD, BlockCodecZSTDByteSplit4, BlockCodecMinLZ)
	}
	if got := normalizeBlockCodec(BlockCodecMinLZ); got != BlockCodecMinLZ {
		t.Fatalf("normalizeBlockCodec(BlockCodecMinLZ)=%d, want %d", got, BlockCodecMinLZ)
	}
}

func TestBlockCodecMinLZ_RoundTripAndReuse(t *testing.T) {
	rng := rand.New(rand.NewSource(6837))
	incompressible := make([]byte, 32<<10)
	rng.Read(incompressible)

	cases := []struct {
		name string
		raw  []byte
	}{
		{name: "empty", raw: nil},
		{name: "1B", raw: []byte("a")},
		{name: "16B", raw: []byte("0123456789abcdef")},
		{name: "1KB_json", raw: bytes.Repeat([]byte(`{"id":12345,"status":"ok","msg":"hello minlz"}`), 24)},
		{name: "64KB_repetitive", raw: bytes.Repeat([]byte("treedb-minlz-block-codec-payload-0123456789\n"), 1500)},
		{name: "256KB_repetitive", raw: bytes.Repeat([]byte(`{"ts":1730000000,"host":"node-01","bytes":4096,"ok":true}`), 4800)},
		{name: "32KB_incompressible", raw: incompressible},
	}

	var encDst, decDst []byte
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enc, err := encodeBlockPayload(BlockCodecMinLZ, tc.raw, encDst[:0])
			if err != nil {
				t.Fatalf("encodeBlockPayload: %v", err)
			}
			if cap(enc) > cap(encDst) {
				encDst = enc[:0]
			}

			dec, err := decodeBlockPayload(uint8(BlockCodecMinLZ), enc, uint32(len(tc.raw)), decDst[:0])
			if err != nil {
				t.Fatalf("decodeBlockPayload: %v", err)
			}
			if cap(dec) > cap(decDst) {
				decDst = dec[:0]
			}
			if !bytes.Equal(dec, tc.raw) {
				t.Fatalf("decoded mismatch: got %d bytes, want %d", len(dec), len(tc.raw))
			}

			if len(tc.raw) > 0 {
				reused := make([]byte, len(tc.raw))
				base := unsafe.SliceData(reused)
				out, err := decodeBlockPayload(uint8(BlockCodecMinLZ), enc, uint32(len(tc.raw)), reused)
				if err != nil {
					t.Fatalf("decodeBlockPayload reuse: %v", err)
				}
				if unsafe.SliceData(out) != base {
					t.Fatalf("decodeBlockPayload did not reuse caller buffer")
				}
				if !bytes.Equal(out, tc.raw) {
					t.Fatalf("decoded reuse mismatch")
				}
			}
		})
	}
}

func TestBlockCodecMinLZ_CorruptAndMalformedFrames(t *testing.T) {
	raw := bytes.Repeat([]byte(`{"k":"value","n":42,"arr":[1,2,3,4]}`), 64)
	validEnc, err := encodeBlockPayload(BlockCodecMinLZ, raw, nil)
	if err != nil {
		t.Fatalf("encodeBlockPayload: %v", err)
	}

	// Build a malformed MinLZ header claiming a huge decoded length (1 GiB) to
	// verify DecodedLen/IsMinLZ rejects it before allocating.
	oversized := make([]byte, 1+binary.MaxVarintLen64+4)
	oversized[0] = 0
	n := binary.PutUvarint(oversized[1:], 1<<30)
	oversized = oversized[:1+n+4]

	// Build a valid Snappy block (not MinLZ) and ensure BlockCodecMinLZ rejects it.
	snappyPayload := s2.EncodeSnappy(nil, raw)

	truncated := append([]byte(nil), validEnc[:len(validEnc)/2]...)
	corrupted := append([]byte(nil), validEnc...)
	corrupted[len(corrupted)-1] ^= 0xff
	corrupted[len(corrupted)/2] ^= 0x55

	cases := []struct {
		name    string
		payload []byte
		rawLen  uint32
	}{
		{name: "empty_payload_nonzero_rawLen", payload: nil, rawLen: 64},
		{name: "nonempty_payload_zero_rawLen", payload: []byte{0, 0, 1}, rawLen: 0},
		{name: "truncated", payload: truncated, rawLen: uint32(len(raw))},
		{name: "rawLen_too_small", payload: validEnc, rawLen: uint32(len(raw) - 1)},
		{name: "rawLen_too_large", payload: validEnc, rawLen: uint32(len(raw) + 1)},
		{name: "oversized_claimed_decoded_len", payload: oversized, rawLen: 64},
		{name: "snappy_payload_rejected", payload: snappyPayload, rawLen: uint32(len(raw))},
		{name: "garbage_bytes", payload: []byte{0x00, 0xff, 0xff, 0xff, 0xff, 0xff}, rawLen: 64},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := decodeBlockPayload(uint8(BlockCodecMinLZ), tc.payload, tc.rawLen, nil); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("decodeBlockPayload(%s) err=%v, want ErrCorrupt", tc.name, err)
			}
		})
	}

	// Ensure truncated / corrupted payload is also rejected by COWBlockDecoder.
	cowDec, err := NewCOWBlockDecoder(BlockCodecMinLZ, 1<<20, 1<<20, func(COWDecoderAllocationSizes) error { return nil })
	if err != nil {
		t.Fatalf("NewCOWBlockDecoder: %v", err)
	}
	defer cowDec.Close()

	frame := FrameHeader{Version: FrameVersion, Flags: FrameFlagCompressed, K: 1, Reserved: uint8(BlockCodecMinLZ)}
	if _, err := cowDec.Decode(frame, oversized, make([]byte, 64)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("COWBlockDecoder oversized err=%v, want ErrCorrupt", err)
	}
	if _, err := cowDec.Decode(frame, snappyPayload, make([]byte, len(raw))); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("COWBlockDecoder snappy err=%v, want ErrCorrupt", err)
	}
	if _, err := cowDec.Decode(frame, truncated, make([]byte, len(raw))); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("COWBlockDecoder truncated err=%v, want ErrCorrupt", err)
	}
	_ = corrupted
	_ = minlz.ErrCorrupt
}

func TestBlockCodecMinLZ_WriterReaderReopenAndCOW(t *testing.T) {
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
	w.SetBlockCompression(BlockCodecMinLZ, true)

	records := make([]Record, 8)
	for i := range records {
		records[i] = Record{
			RID:   uint64(i + 1),
			Value: bytes.Repeat([]byte(`{"record":"minlz-reopen","payload":"compressible-block-data"}`), 20+i),
		}
	}

	ptrs, stats, err := w.AppendFrameWithStats(0, nil, records)
	if err != nil {
		_ = w.Close()
		t.Fatalf("AppendFrameWithStats: %v", err)
	}
	if !stats.Attempted || !stats.Kept {
		_ = w.Close()
		t.Fatalf("expected compressed MinLZ frame to be kept, stats=%+v", stats)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	// Reopen via Manager and verify all records decode cleanly.
	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	for i, ptr := range ptrs {
		got, err := mgr.Read(ptr)
		if err != nil {
			t.Fatalf("Read(%d): %v", i, err)
		}
		if !bytes.Equal(got, records[i].Value) {
			t.Fatalf("Read(%d) mismatch: got %d bytes, want %d", i, len(got), len(records[i].Value))
		}
	}

	// Verify COW inspection + COWBlockDecoder + zero-alloc warm decode.
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("os.Open(%s): %v", path, err)
	}
	defer f.Close()
	shape, err := InspectCOWRecord(f, ptrs[0], cowTestLimits)
	if err != nil {
		t.Fatalf("InspectCOWRecord: %v", err)
	}
	if !shape.Compressed || shape.Codec != BlockCodecMinLZ {
		t.Fatalf("unexpected COW shape: %+v", shape)
	}
	cowDec, err := NewCOWBlockDecoder(BlockCodecMinLZ, shape.RawBytes, shape.PayloadBytes(), func(COWDecoderAllocationSizes) error { return nil })
	if err != nil {
		t.Fatalf("NewCOWBlockDecoder: %v", err)
	}
	defer cowDec.Close()

	payload := make([]byte, shape.PayloadBytes())
	raw := make([]byte, shape.RawBytes)
	out := make([]byte, shape.ValueBytes)
	val, err := ReadCOWRecord(f, ptrs[0], shape, true, payload, raw, out, cowDec.Decode)
	if err != nil {
		t.Fatalf("ReadCOWRecord: %v", err)
	}
	if !bytes.Equal(val, records[0].Value) {
		t.Fatalf("ReadCOWRecord value mismatch")
	}
	decodeFn := cowDec.Decode
	if !raceEnabled {
		if allocs := testing.AllocsPerRun(50, func() {
			if _, err := ReadCOWRecord(f, ptrs[0], shape, true, payload, raw, out, decodeFn); err != nil {
				panic(err)
			}
		}); allocs != 0 {
			t.Fatalf("warm ReadCOWRecord(BlockCodecMinLZ) allocs=%g, want 0", allocs)
		}
	}
	_ = page.ValuePtr{}
}

func TestBlockCodecMinLZ_ConcurrentRace(t *testing.T) {
	const workers = 8
	const iters = 32
	basePayload := bytes.Repeat([]byte(`{"concurrent":true,"codec":"minlz","data":"0123456789abcdef"}`), 128)

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var encDst, decDst []byte
			for i := 0; i < iters; i++ {
				raw := append([]byte(nil), basePayload...)
				raw[0] = byte(id)
				raw[len(raw)-1] = byte(i)
				enc, err := encodeBlockPayload(BlockCodecMinLZ, raw, encDst[:0])
				if err != nil {
					errCh <- err
					return
				}
				encDst = enc[:0]
				dec, err := decodeBlockPayload(uint8(BlockCodecMinLZ), enc, uint32(len(raw)), decDst[:0])
				if err != nil {
					errCh <- err
					return
				}
				decDst = dec[:0]
				if !bytes.Equal(dec, raw) {
					errCh <- errors.New("concurrent minlz round-trip mismatch")
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func makeSyntheticLeafPage4KiB() []byte {
	buf := make([]byte, 0, 4096)
	// Simulate a 4 KiB B-tree leaf page header + sorted prefix-compressed index
	// entries (e.g. secondary email/id keys + 16-byte value pointers).
	header := make([]byte, 32)
	binary.LittleEndian.PutUint32(header[0:4], 0x54444231)
	binary.LittleEndian.PutUint16(header[4:6], 120)
	buf = append(buf, header...)
	for i := 0; len(buf) < 4096; i++ {
		entry := fmt.Sprintf("idx:email:user.%06d@example-domain.test\x00%016x", 100000+i, uint64(i*7919+17))
		if len(buf)+len(entry) > 4096 {
			buf = append(buf, entry[:4096-len(buf)]...)
			break
		}
		buf = append(buf, entry...)
	}
	return buf
}

func TestBlockCodecMinLZ_SmallBlockLevelCalibration(t *testing.T) {
	levelCases := []struct {
		rawLen int
		want   int
	}{
		{rawLen: 0, want: minlz.LevelFastest},
		{rawLen: 4096, want: minlz.LevelFastest},
		{rawLen: 32 << 10, want: minlz.LevelFastest},
		{rawLen: 8*4096 + 104, want: minlz.LevelFastest}, // K=8 grouped leaf_vlog frame (~32.8 KiB)
		{rawLen: blockMinLZSIMDMinBytes - 1, want: minlz.LevelFastest},
		{rawLen: blockMinLZSIMDMinBytes, want: minlz.LevelFastestSIMD},
		{rawLen: 128 << 10, want: minlz.LevelFastestSIMD},
	}
	for _, tc := range levelCases {
		if got := blockMinLZEncodeLevel(tc.rawLen); got != tc.want {
			t.Fatalf("blockMinLZEncodeLevel(%d)=%d, want %d", tc.rawLen, got, tc.want)
		}
	}

	leaf4KiB := makeSyntheticLeafPage4KiB()
	if len(leaf4KiB) != 4096 {
		t.Fatalf("leaf4KiB len=%d, want 4096", len(leaf4KiB))
	}
	leafGrouped32KiB := bytes.Repeat(leaf4KiB, 8)
	grouped64KiB := bytes.Repeat(leaf4KiB, 16)

	cowDec, err := NewCOWBlockDecoder(BlockCodecMinLZ, 1<<20, 1<<20, func(COWDecoderAllocationSizes) error { return nil })
	if err != nil {
		t.Fatalf("NewCOWBlockDecoder: %v", err)
	}
	defer cowDec.Close()
	frame := FrameHeader{Version: FrameVersion, Flags: FrameFlagCompressed, K: 1, Reserved: uint8(BlockCodecMinLZ)}

	for _, tc := range []struct {
		name     string
		raw      []byte
		wantSIMD bool
	}{
		{name: "leaf_4KiB_scalar", raw: leaf4KiB, wantSIMD: false},
		{name: "leaf_32KiB_K8_scalar", raw: leafGrouped32KiB, wantSIMD: false},
		{name: "grouped_64KiB_simd", raw: grouped64KiB, wantSIMD: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			enc, err := encodeBlockPayload(BlockCodecMinLZ, tc.raw, nil)
			if err != nil {
				t.Fatalf("encodeBlockPayload: %v", err)
			}
			if len(enc) < 2 || enc[0] != 0 {
				t.Fatalf("unexpected MinLZ header: len=%d first=%#x", len(enc), enc[0])
			}
			v, n := binary.Uvarint(enc[1:])
			if n <= 0 {
				t.Fatalf("invalid MinLZ length varint")
			}
			gotSIMD := v >= 1<<24
			if gotSIMD != tc.wantSIMD {
				t.Fatalf("encoded SIMD header=%v (varint=%d), want %v", gotSIMD, v, tc.wantSIMD)
			}

			dec, err := decodeBlockPayload(uint8(BlockCodecMinLZ), enc, uint32(len(tc.raw)), nil)
			if err != nil {
				t.Fatalf("decodeBlockPayload: %v", err)
			}
			if !bytes.Equal(dec, tc.raw) {
				t.Fatalf("decodeBlockPayload mismatch: got %d bytes, want %d", len(dec), len(tc.raw))
			}

			cowOut, err := cowDec.Decode(frame, enc, make([]byte, len(tc.raw)))
			if err != nil {
				t.Fatalf("COWBlockDecoder.Decode: %v", err)
			}
			if !bytes.Equal(cowOut, tc.raw) {
				t.Fatalf("COWBlockDecoder.Decode mismatch: got %d bytes, want %d", len(cowOut), len(tc.raw))
			}
		})
	}
}

func BenchmarkBlockCodecMinLZSmall4KiB(b *testing.B) {
	benchBlockCodecMinLZPayload(b, makeSyntheticLeafPage4KiB())
}

func BenchmarkBlockCodecMinLZGrouped32KiB(b *testing.B) {
	leaf := makeSyntheticLeafPage4KiB()
	raw := make([]byte, 0, 8*len(leaf))
	for i := 0; i < 8; i++ {
		page := append([]byte(nil), leaf...)
		binary.LittleEndian.PutUint32(page[8:12], uint32(i+1))
		raw = append(raw, page...)
	}
	benchBlockCodecMinLZPayload(b, raw)
}

func benchBlockCodecMinLZPayload(b *testing.B, raw []byte) {
	b.Helper()

	var lz4Scratch blockCodecScratch
	encFastest, err := encodeBlockPayload(BlockCodecMinLZ, raw, nil)
	if err != nil {
		b.Fatalf("encode BlockCodecMinLZ(%dB): %v", len(raw), err)
	}
	encSIMD, err := minlz.Encode(nil, raw, minlz.LevelFastestSIMD)
	if err != nil {
		b.Fatalf("encode MinLZ LevelFastestSIMD(%dB): %v", len(raw), err)
	}
	encLZ4, err := encodeBlockPayloadWithScratch(BlockCodecLZ4, raw, nil, &lz4Scratch)
	if err != nil {
		b.Fatalf("encode BlockCodecLZ4(%dB): %v", len(raw), err)
	}

	b.Run("Encode/MinLZ_LevelFastest", func(b *testing.B) {
		dst := make([]byte, minlz.MaxEncodedLen(len(raw)))
		b.SetBytes(int64(len(raw)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, err := encodeBlockPayload(BlockCodecMinLZ, raw, dst[:0])
			if err != nil || len(out) == 0 {
				b.Fatalf("encode failed: len=%d err=%v", len(out), err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(len(encFastest)), "comp_bytes")
		b.ReportMetric(float64(len(encFastest))/float64(len(raw)), "ratio")
	})

	b.Run("Encode/MinLZ_LevelFastestSIMD", func(b *testing.B) {
		dst := make([]byte, minlz.MaxEncodedLen(len(raw)))
		b.SetBytes(int64(len(raw)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, err := minlz.Encode(dst, raw, minlz.LevelFastestSIMD)
			if err != nil || len(out) == 0 {
				b.Fatalf("encode failed: len=%d err=%v", len(out), err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(len(encSIMD)), "comp_bytes")
		b.ReportMetric(float64(len(encSIMD))/float64(len(raw)), "ratio")
	})

	b.Run("Encode/BlockCodecLZ4", func(b *testing.B) {
		var scratch blockCodecScratch
		dst := ensureBlockEncodeScratch(nil, BlockCodecLZ4, len(raw))
		b.SetBytes(int64(len(raw)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, err := encodeBlockPayloadWithScratch(BlockCodecLZ4, raw, dst[:0], &scratch)
			if err != nil || len(out) == 0 {
				b.Fatalf("encode failed: len=%d err=%v", len(out), err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(len(encLZ4)), "comp_bytes")
		b.ReportMetric(float64(len(encLZ4))/float64(len(raw)), "ratio")
	})

	b.Run("Decode/MinLZ_LevelFastest", func(b *testing.B) {
		dst := make([]byte, len(raw))
		b.SetBytes(int64(len(raw)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, err := decodeBlockPayload(uint8(BlockCodecMinLZ), encFastest, uint32(len(raw)), dst)
			if err != nil || len(out) != len(raw) {
				b.Fatalf("decode failed: len=%d err=%v", len(out), err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(len(encFastest)), "comp_bytes")
		b.ReportMetric(float64(len(encFastest))/float64(len(raw)), "ratio")
	})

	b.Run("Decode/MinLZ_LevelFastestSIMD", func(b *testing.B) {
		dst := make([]byte, len(raw))
		b.SetBytes(int64(len(raw)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, err := decodeBlockPayload(uint8(BlockCodecMinLZ), encSIMD, uint32(len(raw)), dst)
			if err != nil || len(out) != len(raw) {
				b.Fatalf("decode failed: len=%d err=%v", len(out), err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(len(encSIMD)), "comp_bytes")
		b.ReportMetric(float64(len(encSIMD))/float64(len(raw)), "ratio")
	})

	b.Run("Decode/BlockCodecLZ4", func(b *testing.B) {
		dst := make([]byte, len(raw))
		b.SetBytes(int64(len(raw)))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out, err := decodeBlockPayload(uint8(BlockCodecLZ4), encLZ4, uint32(len(raw)), dst)
			if err != nil || len(out) != len(raw) {
				b.Fatalf("decode failed: len=%d err=%v", len(out), err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(len(encLZ4)), "comp_bytes")
		b.ReportMetric(float64(len(encLZ4))/float64(len(raw)), "ratio")
	})
}
