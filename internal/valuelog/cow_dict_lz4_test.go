package valuelog

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/page"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/retainedalloc"
)

func testDictIDFor(def []byte) uint64 {
	digest := sha256.Sum256(def)
	return binary.BigEndian.Uint64(digest[:8])
}

func makeRawLZ4HistoryDict(size int) []byte {
	pattern := []byte(`{"tenant":"acme-corp","region":"us-east-1","service":"billing","event":"invoice_paid","currency":"USD","status":"settled","tier":"enterprise"}`)
	out := make([]byte, size)
	for off := 0; off < size; {
		off += copy(out[off:], pattern)
	}
	// Guarantee non-ZSTD magic (0xEC30A437 LE).
	out[0], out[1], out[2], out[3] = 'L', 'Z', '4', 'D'
	return out
}

func makeDictLZ4Records(count int) []Record {
	recs := make([]Record, count)
	for i := range recs {
		recs[i] = Record{
			RID: uint64(i + 1),
			Value: []byte(`{"tenant":"acme-corp","region":"us-east-1","service":"billing","event":"invoice_paid","currency":"USD","status":"settled","tier":"enterprise","seq":` +
				string(rune('0'+(i%10))) + `}`),
		}
	}
	return recs
}

func writeDictLZ4SegmentFile(t *testing.T, dictID uint64, dict []byte, recs []Record) (*os.File, page.ValuePtr, []byte) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "dict_lz4.vlog")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })

	var buf bytes.Buffer
	w := NewWriterWithSink(&buf, page.ValueLogFileID(1))
	w.SetDictCodec(BlockCodecLZ4)
	w.SetEncodeSampleStride(0)
	ptrs := make([]page.ValuePtr, len(recs))
	if _, stats, err := w.AppendFrameWithStatsInto(dictID, dict, recs, ptrs); err != nil {
		t.Fatalf("AppendFrameWithStatsInto(dict_lz4): %v", err)
	} else if !stats.Kept {
		t.Fatalf("expected dict_lz4 frame to compress and be kept, stats=%+v", stats)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	seg := buf.Bytes()
	if _, err := f.WriteAt(seg, 0); err != nil {
		t.Fatal(err)
	}
	return f, ptrs[0], seg
}

func TestCOWReader_DictLZ4RoundTripBudgetAndCorruptReject(t *testing.T) {
	samples := make([][]byte, 16)
	for i := range samples {
		samples[i] = bytes.Repeat([]byte("cow-dict-lz4-zstd-formatted-dict-sample-"), 128)
		samples[i][0] = byte(i)
	}
	zstdDict, err := buildBenchDict(419, samples)
	if err != nil {
		t.Fatalf("buildBenchDict: %v", err)
	}
	rawDict := makeRawLZ4HistoryDict(32 << 10)

	cases := []struct {
		name string
		dict []byte
	}{
		{name: "raw_lz4_history_dict", dict: rawDict},
		{name: "zstd_formatted_dict", dict: zstdDict},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dictID := testDictIDFor(tc.dict)
			recs := makeDictLZ4Records(8)
			f, ptr, seg := writeDictLZ4SegmentFile(t, dictID, tc.dict, recs)

			shape, err := InspectCOWRecord(f, ptr, cowTestLimits)
			if err != nil {
				t.Fatalf("InspectCOWRecord: %v", err)
			}
			if !shape.Compressed || shape.DictID != dictID || shape.Codec != BlockCodecLZ4 {
				t.Fatalf("unexpected shape: compressed=%t dictID=%d (want %d) codec=%v", shape.Compressed, shape.DictID, dictID, shape.Codec)
			}

			// Budget admission must be invoked and non-nil.
			if _, err := NewCOWDictLZ4Decoder(dictID, tc.dict, shape.RawBytes, shape.PayloadBytes(), nil); !errors.Is(err, ErrCOWReadCapacity) {
				t.Fatalf("nil admit err=%v want ErrCOWReadCapacity", err)
			}
			var admitted COWDecoderAllocationSizes
			dec, err := NewCOWDictLZ4Decoder(dictID, tc.dict, shape.RawBytes, shape.PayloadBytes(), func(s COWDecoderAllocationSizes) error {
				admitted = s
				return nil
			})
			if err != nil {
				t.Fatalf("NewCOWDictLZ4Decoder: %v", err)
			}
			defer dec.Close()
			if admitted.DefinitionCopy != uint64(len(tc.dict)) {
				t.Fatalf("admitted DefinitionCopy=%d want %d", admitted.DefinitionCopy, len(tc.dict))
			}

			// Verify round-trip read via ReadCOWRecord.
			got := cowTestRead(t, f, ptr, shape, dec.Decode)
			if !bytes.Equal(got, recs[0].Value) {
				t.Fatalf("round-trip mismatch:\ngot:  %q\nwant: %q", got, recs[0].Value)
			}

			// Wrong dictID / empty dict / bad digest rejected.
			if _, err := NewCOWDictLZ4Decoder(dictID, nil, 1024, 1024, func(COWDecoderAllocationSizes) error { return nil }); !errors.Is(err, ErrMissingDict) {
				t.Fatalf("empty dict err=%v want ErrMissingDict", err)
			}
			if _, err := NewCOWDictLZ4Decoder(dictID^1, tc.dict, 1024, 1024, func(COWDecoderAllocationSizes) error { return nil }); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("bad digest err=%v want ErrCorrupt", err)
			}
			if _, err := dec.Decode(FrameHeader{Version: FrameVersion, Flags: FrameFlagCompressed, K: 1, Reserved: uint8(BlockCodecLZ4), DictID: dictID ^ 1}, []byte{0}, make([]byte, 8)); !errors.Is(err, ErrMissingDict) {
				t.Fatalf("wrong dictID err=%v want ErrMissingDict", err)
			}

			// Corrupt payload rejected.
			if _, err := dec.Decode(shape.frame, []byte{0xff, 0xff, 0xff}, make([]byte, shape.RawBytes)); err == nil {
				t.Fatalf("expected error on corrupt dict_lz4 payload")
			}

			// Invalid Reserved codec tags with DictID != 0 must fail closed.
			for _, badCodec := range []BlockCodec{BlockCodecSnappy, BlockCodecZSTD, BlockCodecZSTDByteSplit4, BlockCodecMinLZ, BlockCodec(6)} {
				corruptSeg := append([]byte(nil), seg...)
				corruptSeg[HeaderSize+3] = byte(badCodec)
				cf, err := os.Create(filepath.Join(t.TempDir(), "bad_codec.vlog"))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := cf.WriteAt(corruptSeg, 0); err != nil {
					_ = cf.Close()
					t.Fatal(err)
				}
				_, err = InspectCOWRecord(cf, ptr, cowTestLimits)
				_ = cf.Close()
				if !errors.Is(err, ErrCOWReadUnsupported) {
					t.Fatalf("bad dict codec tag %d: err=%v want ErrCOWReadUnsupported", badCodec, err)
				}
			}
		})
	}
}

func TestCOWBoundedDecoder_RawLZ4HistoryDictAndBudgetExhaustion(t *testing.T) {
	samples := make([][]byte, 16)
	for i := range samples {
		samples[i] = bytes.Repeat([]byte("bounded-dict-lz4-zstd-formatted-sample--"), 128)
		samples[i][0] = byte(i)
	}
	zstdDict, err := buildBenchDict(421, samples)
	if err != nil {
		t.Fatalf("buildBenchDict: %v", err)
	}
	rawDict := makeRawLZ4HistoryDict(32 << 10)

	for _, tc := range []struct {
		name string
		dict []byte
	}{
		{name: "raw_lz4_history_dict", dict: rawDict},
		{name: "zstd_formatted_dict", dict: zstdDict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dictID := testDictIDFor(tc.dict)
			recs := makeDictLZ4Records(8)
			f, ptr, _ := writeDictLZ4SegmentFile(t, dictID, tc.dict, recs)

			shape, err := InspectCOWRecord(f, ptr, cowTestLimits)
			if err != nil {
				t.Fatalf("InspectCOWRecord: %v", err)
			}

			rawCap := max(shape.RawBytes, uint64(4096))
			inCap := max(shape.PayloadBytes(), uint64(4096))
			budget, lease, base := cowBoundedTestOwner(t, rawCap, inCap)

			// Base smaller than required floor must be rejected.
			if _, err := NewCOWBoundedDictLZ4Decoder(dictID, tc.dict, &tc.dict, rawCap, inCap, lease, base-1); !errors.Is(err, ErrCOWReadCapacity) {
				t.Fatalf("undersized base err=%v want ErrCOWReadCapacity", err)
			}

			d, err := NewCOWBoundedDictLZ4Decoder(dictID, tc.dict, &tc.dict, rawCap, inCap, lease, base)
			if err != nil {
				t.Fatalf("NewCOWBoundedDictLZ4Decoder: %v", err)
			}
			// Must NOT allocate any zstd.Decoder.
			if d.decoder != nil || d.fast != nil {
				t.Fatalf("expected nil zstd decoders for dict_lz4, got decoder=%p fast=%p", d.decoder, d.fast)
			}

			got := cowTestRead(t, f, ptr, shape, d.Decode)
			if !bytes.Equal(got, recs[0].Value) {
				t.Fatalf("round-trip mismatch:\ngot:  %q\nwant: %q", got, recs[0].Value)
			}

			// Budget exhaustion on constructor receipt refusal.
			stats := budget.Stats()
			headroom := budget.Limits().MaxInFlightBytes - stats.ReservedBytes
			if headroom > 1024 {
				blocker, err := budget.AcquireExternal(headroom - 1024)
				if err != nil {
					t.Fatal(err)
				}
				sizes, err := COWBoundedDecoderRetentionSizes(rawCap, inCap, max(rawCap, 2048))
				if err != nil {
					blocker.Close()
					t.Fatal(err)
				}
				bigBase := base + retainedalloc.AllocationCharge(sizes.OwnerWrapper) + headroom
				if d2, err := NewCOWBoundedDictLZ4Decoder(dictID, tc.dict, &tc.dict, rawCap, inCap, lease, bigBase); d2 != nil || !errors.Is(err, memtable.ErrCOWCapacity) {
					blocker.Close()
					t.Fatalf("budget exhaustion err=%v want ErrCOWCapacity", err)
				}
				blocker.Close()
			}

			// Corrupt payload closes decoder.
			if _, err := d.Decode(shape.frame, []byte{0xff, 0xff, 0xff}, make([]byte, shape.RawBytes)); err == nil {
				t.Fatalf("expected error on corrupt payload")
			}
			if !d.Closed() {
				t.Fatalf("expected decoder to close on decode error")
			}
			d.Close()
		})
	}
}

func TestWriter_ObserveProducedFrameReportsByteSplit4(t *testing.T) {
	// Normalized float32 vectors trigger dynamic ByteSplit4 over plain ZSTD.
	vecs := makeNormalizedFloat32Vectors(77, 1, 1024)
	val := vecs[0]

	var buf bytes.Buffer
	w := NewWriterWithSink(&buf, page.ValueLogFileID(1))
	w.SetBlockCompression(BlockCodecZSTD, true)
	w.SetBlockZSTDLevel(zstd.SpeedDefault)
	w.SetEncodeSampleStride(0)

	var observed FrameHeader
	var observedCount int
	prev := w.SwapProducedFrameObserver(func(h FrameHeader, _ page.ValuePtr, count int) {
		observed = h
		observedCount = count
	})
	defer w.SwapProducedFrameObserver(prev)

	dst := make([]page.ValuePtr, 1)
	if _, stats, err := w.AppendFrameWithStatsInto(0, nil, []Record{{RID: 1, Value: val}}, dst); err != nil {
		t.Fatalf("AppendFrameWithStatsInto: %v", err)
	} else if !stats.Kept {
		t.Fatalf("expected frame to compress and be kept, stats=%+v", stats)
	}
	if err := w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	seg := buf.Bytes()
	onDiskCodec := BlockCodec(seg[HeaderSize+3])
	if onDiskCodec != BlockCodecZSTDByteSplit4 {
		t.Fatalf("fixture did not select ByteSplit4 on disk: got %v", onDiskCodec)
	}
	if observedCount != 1 {
		t.Fatalf("observedCount=%d want 1", observedCount)
	}
	if BlockCodec(observed.Reserved) != onDiskCodec {
		t.Fatalf("observeProducedFrame reported Reserved=%v want on-disk %v", BlockCodec(observed.Reserved), onDiskCodec)
	}
}
