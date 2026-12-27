package valuelog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/tree-db/compress/zstd"
	"github.com/tree-db/minlz"
	"treedb.dev/engine/page"
)

func makeRealisticJSONBSONFrame(targetBytes int) ([]Record, []byte) {
	var records []Record
	raw := make([]byte, 0, targetBytes+2048)
	for i := 0; len(raw) < targetBytes; i++ {
		// Semi-structured JSON/BSON-like user event payload with repeating schema
		// keys, moderate entropy IDs/timestamps, and mixed status/region strings.
		status := []string{"active", "pending", "settled", "archived"}[i%4]
		region := []string{"us-east-1", "us-west-2", "eu-central-1", "ap-northeast-1"}[(i/3)%4]
		tier := []string{"starter", "pro", "enterprise"}[(i/7)%3]
		doc := fmt.Sprintf(
			`{"_id":"evt_%08d_%04x","tenant":"org_%03d","region":"%s","tier":"%s","status":"%s","seq":%d,"ts":%d,"amount_cents":%d,"tags":["billing","ingest","shard_%02d"],"meta":{"source":"gateway-v2","attempt":%d,"checksum":"%08x","note":"order event payload for tenant %03d region %s"}}`,
			i, (i*2654435761)&0xffff, i%97, region, tier, status,
			100000+i, 1797380000+i*13, (i*37)%100000, i%16,
			i%3, uint32(i*7919+1337), i%97, region,
		)
		val := []byte(doc)
		records = append(records, Record{RID: uint64(i + 1), Value: val})
		raw = append(raw, val...)
		if len(records) == MaxFrameK {
			break
		}
	}
	return records, raw
}

func TestMinLZAutoCalibration(t *testing.T) {
	for _, tc := range []struct {
		rawLen int
		want   int
	}{
		{0, minlz.LevelFastest},
		{4 << 10, minlz.LevelFastest},
		{MinLZSIMDMinBytes - 1, minlz.LevelFastest},
		{MinLZSIMDMinBytes, minlz.LevelFastestSIMD},
		{256 << 10, minlz.LevelFastestSIMD},
	} {
		if got := MinLZEncodeLevel(tc.rawLen); got != tc.want {
			t.Fatalf("MinLZEncodeLevel(%d)=%d want %d", tc.rawLen, got, tc.want)
		}
	}

	for _, tc := range []struct {
		name     string
		size     int
		wantSIMD bool
	}{
		{name: "4KiB_scalar", size: 4 << 10, wantSIMD: false},
		{name: "32KiB_scalar", size: 32 << 10, wantSIMD: false},
		{name: "64KiB_simd", size: 64 << 10, wantSIMD: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, raw := makeRealisticJSONBSONFrame(tc.size)
			if len(raw) < tc.size {
				raw = bytes.Repeat(raw, tc.size/len(raw)+1)
			}
			raw = raw[:tc.size]
			dst := make([]byte, minlz.MaxEncodedLen(len(raw)))
			enc, err := EncodeMinLZAuto(dst, raw)
			if err != nil {
				t.Fatalf("EncodeMinLZAuto: %v", err)
			}
			if len(enc) < 2 || enc[0] != 0 {
				t.Fatalf("unexpected MinLZ header: len=%d first=%#x", len(enc), enc[0])
			}
			v, n := binary.Uvarint(enc[1:])
			if n <= 0 {
				t.Fatalf("invalid MinLZ length varint")
			}
			if gotSIMD := v >= 1<<24; gotSIMD != tc.wantSIMD {
				t.Fatalf("EncodeMinLZAuto(%d) SIMD=%v want %v", tc.size, gotSIMD, tc.wantSIMD)
			}
			dec, err := minlz.Decode(nil, enc)
			if err != nil {
				t.Fatalf("minlz.Decode: %v", err)
			}
			if !bytes.Equal(dec, raw) {
				t.Fatalf("EncodeMinLZAuto round-trip mismatch")
			}
		})
	}

	// Oversized input (> minlz.MaxBlockSize) must return minlz.ErrTooLarge.
	oversized := make([]byte, minlz.MaxBlockSize+1)
	if _, err := EncodeMinLZAuto(nil, oversized); !errors.Is(err, minlz.ErrTooLarge) {
		t.Fatalf("EncodeMinLZAuto(oversized) err=%v want minlz.ErrTooLarge", err)
	}
}

func TestBlockZSTDLevel_RoundTripAndParity(t *testing.T) {
	if got := normalizeBlockZSTDLevel(0); got != zstd.SpeedFastest {
		t.Fatalf("normalizeBlockZSTDLevel(0)=%v want SpeedFastest", got)
	}
	if got := normalizeBlockZSTDLevel(zstd.EncoderLevel(99)); got != zstd.SpeedFastest {
		t.Fatalf("normalizeBlockZSTDLevel(99)=%v want SpeedFastest", got)
	}
	if got := normalizeBlockZSTDLevel(zstd.SpeedBestCompression); got != zstd.SpeedBestCompression {
		t.Fatalf("normalizeBlockZSTDLevel(SpeedBestCompression)=%v want SpeedBestCompression", got)
	}

	levels := []struct {
		name  string
		level zstd.EncoderLevel
	}{
		{name: "DefaultZero", level: 0},
		{name: "SpeedFastest", level: zstd.SpeedFastest},
		{name: "SpeedDefault", level: zstd.SpeedDefault},
		{name: "SpeedBetterCompression", level: zstd.SpeedBetterCompression},
		{name: "SpeedBestCompression", level: zstd.SpeedBestCompression},
		{name: "UnknownFallback", level: zstd.EncoderLevel(99)},
	}

	cowDec, err := NewCOWDecoder(0, nil, 1<<20, 1<<20, 1<<20, func(COWDecoderAllocationSizes) error { return nil })
	if err != nil {
		t.Fatalf("NewCOWDecoder: %v", err)
	}
	defer cowDec.Close()
	frame := FrameHeader{Version: FrameVersion, Flags: FrameFlagCompressed, K: 1, Reserved: uint8(BlockCodecZSTD)}

	// 1. Direct encodeBlockPayloadWithLevelAndScratch across small (<=256 KiB,
	// both scratch and pooled) and large (>256 KiB, pooled) payloads.
	smallRecs, smallRaw := makeRealisticJSONBSONFrame(64 << 10)
	largeRaw := bytes.Repeat(smallRaw, (blockZstdSmallMaxBytes/len(smallRaw))+2)
	if len(largeRaw) <= blockZstdSmallMaxBytes {
		t.Fatalf("test setup expected >256 KiB payload, got %d", len(largeRaw))
	}

	var scratch blockCodecScratch
	storedByLevelSmall := make(map[zstd.EncoderLevel]int)

	for _, tc := range levels {
		t.Run("Direct/"+tc.name, func(t *testing.T) {
			for _, sub := range []struct {
				name    string
				raw     []byte
				scratch *blockCodecScratch
			}{
				{name: "small_scratch", raw: smallRaw, scratch: &scratch},
				{name: "small_pool", raw: smallRaw, scratch: nil},
				{name: "large_pool", raw: largeRaw, scratch: &scratch},
			} {
				enc, err := encodeBlockPayloadWithLevelAndScratch(BlockCodecZSTD, tc.level, sub.raw, nil, sub.scratch)
				if err != nil {
					t.Fatalf("encode(%s): %v", sub.name, err)
				}
				if sub.name == "small_scratch" {
					storedByLevelSmall[tc.level] = len(enc)
				}
				dec, err := decodeBlockPayload(uint8(BlockCodecZSTD), enc, uint32(len(sub.raw)), nil)
				if err != nil {
					t.Fatalf("decodeBlockPayload(%s): %v", sub.name, err)
				}
				if !bytes.Equal(dec, sub.raw) {
					t.Fatalf("decodeBlockPayload(%s) mismatch", sub.name)
				}
				cowOut, err := cowDec.Decode(frame, enc, make([]byte, len(sub.raw)))
				if err != nil {
					t.Fatalf("COWBlockDecoder.Decode(%s): %v", sub.name, err)
				}
				if !bytes.Equal(cowOut, sub.raw) {
					t.Fatalf("COWBlockDecoder.Decode(%s) mismatch", sub.name)
				}
			}
		})
	}

	if storedByLevelSmall[0] != storedByLevelSmall[zstd.SpeedFastest] {
		t.Fatalf("zero level stored=%d != SpeedFastest stored=%d", storedByLevelSmall[0], storedByLevelSmall[zstd.SpeedFastest])
	}
	if storedByLevelSmall[zstd.EncoderLevel(99)] != storedByLevelSmall[zstd.SpeedFastest] {
		t.Fatalf("unknown level stored=%d != SpeedFastest stored=%d", storedByLevelSmall[zstd.EncoderLevel(99)], storedByLevelSmall[zstd.SpeedFastest])
	}
	// Verify bit-exact parity against standalone zstd encoders at each configured level.
	for _, lvl := range []zstd.EncoderLevel{zstd.SpeedFastest, zstd.SpeedDefault, zstd.SpeedBetterCompression} {
		refEnc, err := zstd.NewWriter(nil,
			zstd.WithEncoderLevel(lvl),
			zstd.WithWindowSize(blockZstdSmallMaxBytes),
			zstd.WithEncoderConcurrency(1),
			zstd.WithEncoderCRC(false),
		)
		if err != nil {
			t.Fatalf("reference zstd.NewWriter(%v): %v", lvl, err)
		}
		refBytes := refEnc.EncodeAll(smallRaw, nil)
		gotBytes, err := encodeBlockPayloadWithLevelAndScratch(BlockCodecZSTD, lvl, smallRaw, nil, &scratch)
		if err != nil {
			t.Fatalf("encodeBlockPayloadWithLevelAndScratch(%v): %v", lvl, err)
		}
		if !bytes.Equal(gotBytes, refBytes) {
			t.Fatalf("level=%v encoded output differs from standalone zstd encoder (got %d B, want %d B)", lvl, len(gotBytes), len(refBytes))
		}
	}
	if storedByLevelSmall[zstd.SpeedBetterCompression] == storedByLevelSmall[zstd.SpeedFastest] &&
		storedByLevelSmall[zstd.SpeedDefault] == storedByLevelSmall[zstd.SpeedFastest] {
		t.Fatalf("expected configured ZSTD levels to differ from SpeedFastest (%d B)", storedByLevelSmall[zstd.SpeedFastest])
	}
	if scratch.zstdSmallEnc == nil || scratch.zstdSmallExtraEncs[0] == nil || scratch.zstdSmallExtraEncs[1] == nil {
		t.Fatalf("expected all 3 per-level small encoders to be populated on blockCodecScratch")
	}

	// 2. FramePreparer parity across all 3 levels + ResetForReuse resets level to SpeedFastest.
	prep := NewFramePreparer()
	prep.SetBlockCompression(BlockCodecZSTD, true)
	prep.SetEncodeSampleStride(0)
	var prepFastestStored int
	for _, lvl := range []zstd.EncoderLevel{zstd.SpeedFastest, zstd.SpeedDefault, zstd.SpeedBetterCompression} {
		prep.SetBlockZSTDLevel(lvl)
		body, stats, err := prep.PrepareFrameInto(nil, 0, nil, smallRecs)
		if err != nil {
			t.Fatalf("PrepareFrameInto(level=%v): %v", lvl, err)
		}
		if !stats.Kept {
			t.Fatalf("PrepareFrameInto(level=%v) expected Kept=true, got %+v", lvl, stats)
		}
		if lvl == zstd.SpeedFastest {
			prepFastestStored = stats.StoredPayloadBytes
		}
		if stats.StoredPayloadBytes != storedByLevelSmall[lvl] {
			t.Fatalf("FramePreparer level=%v stored=%d want %d", lvl, stats.StoredPayloadBytes, storedByLevelSmall[lvl])
		}
		hdr, _, offsets, payload, err := DecodeFrame(body)
		if err != nil {
			t.Fatalf("DecodeFrame(level=%v): %v", lvl, err)
		}
		rawLen := offsets[len(offsets)-1]
		dec, err := decodeBlockPayload(hdr.Reserved, payload, rawLen, nil)
		if err != nil {
			t.Fatalf("decodeBlockPayload(level=%v): %v", lvl, err)
		}
		if !bytes.Equal(dec, smallRaw) {
			t.Fatalf("FramePreparer decodeBlockPayload(level=%v) mismatch", lvl)
		}
		cowOut, err := cowDec.Decode(hdr, payload, make([]byte, rawLen))
		if err != nil {
			t.Fatalf("FramePreparer COWBlockDecoder(level=%v): %v", lvl, err)
		}
		if !bytes.Equal(cowOut, smallRaw) {
			t.Fatalf("FramePreparer COWBlockDecoder(level=%v) mismatch", lvl)
		}
	}
	prep.ResetForReuse()
	prep.SetBlockCompression(BlockCodecZSTD, true)
	prep.SetEncodeSampleStride(0)
	_, resetStats, err := prep.PrepareFrameInto(nil, 0, nil, smallRecs)
	if err != nil {
		t.Fatalf("PrepareFrameInto(after ResetForReuse): %v", err)
	}
	if resetStats.StoredPayloadBytes != prepFastestStored {
		t.Fatalf("after ResetForReuse stored=%d want SpeedFastest %d", resetStats.StoredPayloadBytes, prepFastestStored)
	}

	// 3. Writer parity across all 3 levels (both standard small-record path and
	// useNoCopyParts large multi-record streaming path).
	noCopyRecs := []Record{
		{RID: 1, Value: bytes.Repeat(smallRaw, 2)},
		{RID: 2, Value: bytes.Repeat(smallRaw, 2)},
	}
	var noCopyRaw []byte
	for _, r := range noCopyRecs {
		noCopyRaw = append(noCopyRaw, r.Value...)
	}
	if !shouldUseEncodeAllParts(noCopyRecs, len(noCopyRaw)) {
		t.Fatalf("test setup expected noCopyRecs (%d B) to trigger useNoCopyParts path", len(noCopyRaw))
	}

	for _, lvl := range []zstd.EncoderLevel{zstd.SpeedFastest, zstd.SpeedDefault, zstd.SpeedBetterCompression} {
		for _, pathCase := range []struct {
			name string
			recs []Record
			raw  []byte
		}{
			{name: "standard", recs: smallRecs, raw: smallRaw},
			{name: "noCopyParts", recs: noCopyRecs, raw: noCopyRaw},
		} {
			t.Run(fmt.Sprintf("Writer/%v/%s", lvl, pathCase.name), func(t *testing.T) {
				var buf bytes.Buffer
				w := NewWriterWithSink(&buf, page.ValueLogFileID(1))
				w.SetBlockCompression(BlockCodecZSTD, true)
				w.SetBlockZSTDLevel(lvl)
				w.SetEncodeSampleStride(0)
				dstPtrs := make([]page.ValuePtr, len(pathCase.recs))
				_, stats, err := w.AppendFrameWithStatsInto(0, nil, pathCase.recs, dstPtrs)
				if err != nil {
					t.Fatalf("AppendFrameWithStatsInto: %v", err)
				}
				if !stats.Kept {
					t.Fatalf("expected compressed frame, got %+v", stats)
				}
				if err := w.Flush(); err != nil {
					t.Fatalf("Flush: %v", err)
				}
				rawSeg := buf.Bytes()
				if len(rawSeg) <= HeaderSize {
					t.Fatalf("unexpected short segment: %d", len(rawSeg))
				}
				body := rawSeg[HeaderSize:]
				hdr, _, offsets, payload, err := DecodeFrame(body)
				if err != nil {
					t.Fatalf("DecodeFrame: %v", err)
				}
				rawLen := offsets[len(offsets)-1]
				if int(rawLen) != len(pathCase.raw) {
					t.Fatalf("rawLen=%d want %d", rawLen, len(pathCase.raw))
				}
				if pathCase.name == "standard" && stats.StoredPayloadBytes != storedByLevelSmall[lvl] {
					t.Fatalf("Writer standard level=%v stored=%d want %d", lvl, stats.StoredPayloadBytes, storedByLevelSmall[lvl])
				}
				dec, err := decodeBlockPayload(hdr.Reserved, payload, rawLen, nil)
				if err != nil {
					t.Fatalf("decodeBlockPayload: %v", err)
				}
				if !bytes.Equal(dec, pathCase.raw) {
					t.Fatalf("decodeBlockPayload mismatch")
				}
				cowOut, err := cowDec.Decode(hdr, payload, make([]byte, rawLen))
				if err != nil {
					t.Fatalf("COWBlockDecoder.Decode: %v", err)
				}
				if !bytes.Equal(cowOut, pathCase.raw) {
					t.Fatalf("COWBlockDecoder.Decode mismatch")
				}
			})
		}
	}
}

func BenchmarkBlockZSTDLevels(b *testing.B) {
	sizes := []struct {
		name  string
		bytes int
	}{
		{name: "16KiB", bytes: 16 << 10},
		{name: "64KiB", bytes: 64 << 10},
	}
	levels := []struct {
		name  string
		level zstd.EncoderLevel
	}{
		{name: "SpeedFastest", level: zstd.SpeedFastest},
		{name: "SpeedDefault", level: zstd.SpeedDefault},
		{name: "SpeedBetterCompression", level: zstd.SpeedBetterCompression},
	}

	for _, sz := range sizes {
		_, raw := makeRealisticJSONBSONFrame(sz.bytes)
		if len(raw) < sz.bytes {
			raw = bytes.Repeat(raw, sz.bytes/len(raw)+1)
		}
		raw = raw[:sz.bytes]

		for _, lvl := range levels {
			var scratch blockCodecScratch
			encoded, err := encodeBlockPayloadWithLevelAndScratch(BlockCodecZSTD, lvl.level, raw, nil, &scratch)
			if err != nil {
				b.Fatalf("encode(%s,%s): %v", sz.name, lvl.name, err)
			}
			ratio := float64(len(encoded)) / float64(len(raw))

			b.Run(fmt.Sprintf("Encode/%s/%s", sz.name, lvl.name), func(b *testing.B) {
				dst := make([]byte, 0, len(raw))
				var s blockCodecScratch
				// Warm up per-level encoder on scratch before timing.
				if _, err := encodeBlockPayloadWithLevelAndScratch(BlockCodecZSTD, lvl.level, raw, dst[:0], &s); err != nil {
					b.Fatal(err)
				}
				b.SetBytes(int64(len(raw)))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, err := encodeBlockPayloadWithLevelAndScratch(BlockCodecZSTD, lvl.level, raw, dst[:0], &s)
					if err != nil {
						b.Fatal(err)
					}
					dst = out[:0]
				}
				b.ReportMetric(ratio, "stored/raw")
			})

			b.Run(fmt.Sprintf("Decode/%s/%s", sz.name, lvl.name), func(b *testing.B) {
				dst := make([]byte, 0, zstdDecodeDstCap(uint32(len(raw))))
				b.SetBytes(int64(len(raw)))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, err := decodeBlockPayload(uint8(BlockCodecZSTD), encoded, uint32(len(raw)), dst[:0])
					if err != nil {
						b.Fatal(err)
					}
					dst = out[:0]
				}
				b.ReportMetric(ratio, "stored/raw")
			})
		}
	}
}
