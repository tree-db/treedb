package valuelog

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"runtime"
	"sync"
	"testing"

	"github.com/tree-db/compress/zstd"
	"github.com/tree-db/minlz"
)

// appendW8BSONString appends a BSON UTF-8 string element (type 0x02).
func appendW8BSONString(dst []byte, key, val string) []byte {
	dst = append(dst, 0x02)
	dst = append(dst, key...)
	dst = append(dst, 0x00)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(val)+1))
	dst = append(dst, val...)
	dst = append(dst, 0x00)
	return dst
}

// appendW8BSONInt32 appends a BSON int32 element (type 0x10).
func appendW8BSONInt32(dst []byte, key string, val int32) []byte {
	dst = append(dst, 0x10)
	dst = append(dst, key...)
	dst = append(dst, 0x00)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(val))
	return dst
}

// appendW8BSONBool appends a BSON boolean element (type 0x08).
func appendW8BSONBool(dst []byte, key string, val bool) []byte {
	dst = append(dst, 0x08)
	dst = append(dst, key...)
	dst = append(dst, 0x00)
	if val {
		dst = append(dst, 0x01)
	} else {
		dst = append(dst, 0x00)
	}
	return dst
}

// buildW8GatewayBSONRecords constructs 128 realistic ~1 KiB gateway-shaped BSON
// documents (~126 KiB total raw payload) matching mongo_gateway_bench fields:
// _id, email, city, active, age, idx_f03..idx_f31, payload.
func buildW8GatewayBSONRecords(count int) ([]Record, []byte) {
	cities := [...]string{
		"san-francisco", "new-york", "chicago", "seattle",
		"austin", "boston", "denver", "miami",
		"portland", "atlanta", "dallas", "phoenix",
		"detroit", "minneapolis", "philadelphia", "san-diego",
	}
	records := make([]Record, count)
	var concat []byte
	for i := 0; i < count; i++ {
		buf := make([]byte, 4, 1024)
		buf = appendW8BSONString(buf, "_id", fmt.Sprintf("doc-%08d", i))
		buf = appendW8BSONString(buf, "email", fmt.Sprintf("user%08d@example.com", i))
		buf = appendW8BSONString(buf, "city", cities[i%len(cities)])
		buf = appendW8BSONBool(buf, "active", i%2 == 0)
		buf = appendW8BSONInt32(buf, "age", int32(18+(i%65)))
		for f := 3; f <= 31; f++ {
			key := fmt.Sprintf("idx_f%02d", f)
			if f%3 == 0 {
				buf = appendW8BSONInt32(buf, key, int32((i*31+f*17)%10000))
			} else {
				buf = appendW8BSONString(buf, key, fmt.Sprintf("val-%02d-%04d", f, (i*29+f*13)%1000))
			}
		}
		payload := fmt.Sprintf(
			"gateway-profile-v1 region=%s shard=%02d tenant=t%03d seq=%08d notes=steady-benchmark-document-payload-for-valuelog-block-codec-evaluation-%04x-%04x",
			cities[(i*7)%len(cities)], i%16, i%250, i, (i*2654435761)&0xffff, (i*40503+17)&0xffff,
		)
		buf = appendW8BSONString(buf, "payload", payload)
		buf = append(buf, 0x00)
		binary.LittleEndian.PutUint32(buf[0:4], uint32(len(buf)))

		records[i] = Record{RID: uint64(i + 1), Value: buf}
		concat = append(concat, buf...)
	}
	return records, concat
}

func newW8ZstdEncoder(window int, noEntropy bool) (*zstd.Encoder, error) {
	opts := []zstd.EOption{
		zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithWindowSize(window),
		zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderCRC(false),
	}
	if noEntropy {
		opts = append(opts, zstd.WithNoEntropyCompression(true))
	}
	return zstd.NewWriter(nil, opts...)
}

func BenchmarkW8BlockZSTD128K(b *testing.B) {
	const recordCount = 128
	_, raw := buildW8GatewayBSONRecords(recordCount)
	rawBytes := len(raw)

	type variant struct {
		name  string
		setup func(b *testing.B) (encode func(dst []byte) ([]byte, error), codec BlockCodec)
	}

	variants := []variant{
		{
			name: "A_baseline_1m_pool",
			setup: func(b *testing.B) (func(dst []byte) ([]byte, error), BlockCodec) {
				var pool sync.Pool
				return func(dst []byte) ([]byte, error) {
					var enc *zstd.Encoder
					if v := pool.Get(); v != nil {
						enc = v.(*zstd.Encoder)
					} else {
						var err error
						enc, err = newW8ZstdEncoder(1<<20, false)
						if err != nil {
							return nil, err
						}
					}
					out := enc.EncodeAll(raw, dst[:0])
					pool.Put(enc)
					return out, nil
				}, BlockCodecZSTD
			},
		},
		{
			name: "B_scratch_256k_entropy",
			setup: func(b *testing.B) (func(dst []byte) ([]byte, error), BlockCodec) {
				enc, err := newW8ZstdEncoder(256<<10, false)
				if err != nil {
					b.Fatal(err)
				}
				return func(dst []byte) ([]byte, error) {
					return enc.EncodeAll(raw, dst[:0]), nil
				}, BlockCodecZSTD
			},
		},
		{
			name: "C_scratch_256k_no_entropy",
			setup: func(b *testing.B) (func(dst []byte) ([]byte, error), BlockCodec) {
				enc, err := newW8ZstdEncoder(256<<10, true)
				if err != nil {
					b.Fatal(err)
				}
				return func(dst []byte) ([]byte, error) {
					return enc.EncodeAll(raw, dst[:0]), nil
				}, BlockCodecZSTD
			},
		},
		{
			name: "D_minlz_fastest",
			setup: func(b *testing.B) (func(dst []byte) ([]byte, error), BlockCodec) {
				need := minlz.MaxEncodedLen(rawBytes)
				return func(dst []byte) ([]byte, error) {
					if cap(dst) < need {
						dst = make([]byte, need)
					} else {
						dst = dst[:need]
					}
					return minlz.Encode(dst, raw, minlz.LevelFastestSIMD)
				}, BlockCodecMinLZ
			},
		},
	}

	for _, v := range variants {
		b.Run("serial/"+v.name, func(b *testing.B) {
			encFn, codec := v.setup(b)
			dst := make([]byte, 0, rawBytes)
			out, err := encFn(dst)
			if err != nil {
				b.Fatalf("warm encode: %v", err)
			}
			decoded, err := decodeBlockPayload(uint8(codec), out, uint32(rawBytes), nil)
			if err != nil {
				b.Fatalf("verify decode: %v", err)
			}
			if !bytes.Equal(decoded, raw) {
				b.Fatalf("round-trip mismatch")
			}
			storedBytes := len(out)
			dst = out[:0]

			b.ReportAllocs()
			b.SetBytes(int64(rawBytes))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, err = encFn(dst)
				if err != nil {
					b.Fatal(err)
				}
				dst = out[:0]
			}
			b.ReportMetric(float64(storedBytes)/float64(rawBytes), "stored/raw")
			b.ReportMetric(float64(rawBytes), "raw_B")
			b.ReportMetric(float64(storedBytes), "stored_B")
		})

		b.Run("parallel/"+v.name, func(b *testing.B) {
			// Verify ratio once before parallel run.
			encCheck, codec := v.setup(b)
			outCheck, err := encCheck(make([]byte, 0, rawBytes))
			if err != nil {
				b.Fatalf("warm encode: %v", err)
			}
			decoded, err := decodeBlockPayload(uint8(codec), outCheck, uint32(rawBytes), nil)
			if err != nil || !bytes.Equal(decoded, raw) {
				b.Fatalf("verify decode: err=%v match=%v", err, bytes.Equal(decoded, raw))
			}
			storedBytes := len(outCheck)

			// For baseline_1m_pool, share a single pool across all goroutines to
			// measure real sync.Pool contention; for scratch_* variants, each
			// goroutine owns its own encoder just like per-worker FramePreparers.
			var sharedPool sync.Pool
			b.ReportAllocs()
			b.SetBytes(int64(rawBytes))
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				dst := make([]byte, 0, rawBytes)
				var encFn func(dst []byte) ([]byte, error)
				if v.name == "A_baseline_1m_pool" {
					encFn = func(dst []byte) ([]byte, error) {
						var enc *zstd.Encoder
						if val := sharedPool.Get(); val != nil {
							enc = val.(*zstd.Encoder)
						} else {
							var err error
							enc, err = newW8ZstdEncoder(1<<20, false)
							if err != nil {
								return nil, err
							}
						}
						out := enc.EncodeAll(raw, dst[:0])
						sharedPool.Put(enc)
						return out, nil
					}
				} else {
					encFn, _ = v.setup(b)
				}
				for pb.Next() {
					out, err := encFn(dst)
					if err != nil {
						b.Error(err)
						return
					}
					dst = out[:0]
				}
			})
			b.ReportMetric(float64(storedBytes)/float64(rawBytes), "stored/raw")
			b.ReportMetric(float64(rawBytes), "raw_B")
			b.ReportMetric(float64(storedBytes), "stored_B")
		})
	}
}

func BenchmarkW8FramePreparerZSTD128K(b *testing.B) {
	const recordCount = 128
	records, raw := buildW8GatewayBSONRecords(recordCount)
	rawBytes := len(raw)

	b.Run("serial", func(b *testing.B) {
		prep := NewFramePreparer()
		prep.SetBlockCompression(BlockCodecZSTD, true)
		prep.SetEncodeSampleStride(0)
		dst, stats, err := prep.PrepareFrameInto(nil, 0, nil, records)
		if err != nil {
			b.Fatalf("warm PrepareFrameInto: %v", err)
		}
		if !stats.Kept {
			b.Fatalf("compression not kept: %+v", stats)
		}
		storedBytes := stats.StoredPayloadBytes

		b.ReportAllocs()
		b.SetBytes(int64(rawBytes))
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			dst, stats, err = prep.PrepareFrameInto(dst[:0], 0, nil, records)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(storedBytes)/float64(rawBytes), "stored/raw")
	})

	b.Run("parallel", func(b *testing.B) {
		prepWarm := NewFramePreparer()
		prepWarm.SetBlockCompression(BlockCodecZSTD, true)
		prepWarm.SetEncodeSampleStride(0)
		_, statsWarm, err := prepWarm.PrepareFrameInto(nil, 0, nil, records)
		if err != nil {
			b.Fatalf("warm PrepareFrameInto: %v", err)
		}
		storedBytes := statsWarm.StoredPayloadBytes

		b.ReportAllocs()
		b.SetBytes(int64(rawBytes))
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			prep := NewFramePreparer()
			prep.SetBlockCompression(BlockCodecZSTD, true)
			prep.SetEncodeSampleStride(0)
			dst, _, err := prep.PrepareFrameInto(nil, 0, nil, records)
			if err != nil {
				b.Error(err)
				return
			}
			for pb.Next() {
				dst, _, err = prep.PrepareFrameInto(dst[:0], 0, nil, records)
				if err != nil {
					b.Error(err)
					return
				}
			}
		})
		b.ReportMetric(float64(storedBytes)/float64(rawBytes), "stored/raw")
	})
}

func TestFramePreparer_ZSTDBlockSmallEncoderReusedUpTo256KiB(t *testing.T) {
	records, raw := buildW8GatewayBSONRecords(128)
	if len(raw) <= 64<<10 || len(raw) > blockZstdSmallMaxBytes {
		t.Fatalf("expected gateway BSON frame in (64 KiB, %d B], got %d B", blockZstdSmallMaxBytes, len(raw))
	}

	p := NewFramePreparer()
	p.SetBlockCompression(BlockCodecZSTD, true)
	p.SetEncodeSampleStride(0)

	body, stats, err := p.PrepareFrameInto(nil, 0, nil, records)
	if err != nil {
		t.Fatalf("PrepareFrameInto(gateway): %v", err)
	}
	if !stats.Kept {
		t.Fatalf("expected compressed frame, got %+v", stats)
	}
	firstEnc := p.blockCodecScratch.zstdSmallEnc
	if firstEnc == nil {
		t.Fatalf("expected blockCodecScratch.zstdSmallEnc to be populated for %d B frame", len(raw))
	}

	// Verify 100% lossless ratio parity with the 1 MiB baseline encoder.
	refEnc, err := newBlockZstdEncoder(1 << 20)
	if err != nil {
		t.Fatalf("newBlockZstdEncoder(1MiB): %v", err)
	}
	refEncoded := refEnc.EncodeAll(raw, nil)
	if stats.StoredPayloadBytes != len(refEncoded) {
		t.Fatalf("256 KiB encoder stored=%d != 1 MiB baseline stored=%d", stats.StoredPayloadBytes, len(refEncoded))
	}

	// Verify encoder survives GC and is reused at exact 256 KiB boundary.
	runtime.GC()
	exact256 := bytes.Repeat([]byte("gateway-bson-256k-"), (blockZstdSmallMaxBytes/18)+1)[:blockZstdSmallMaxBytes]
	body, stats256, err := p.PrepareFrameInto(body[:0], 0, nil, []Record{{RID: 1001, Value: exact256}})
	if err != nil {
		t.Fatalf("PrepareFrameInto(256KiB): %v", err)
	}
	if !stats256.Kept {
		t.Fatalf("expected 256 KiB frame to compress, got %+v", stats256)
	}
	if p.blockCodecScratch.zstdSmallEnc != firstEnc {
		t.Fatalf("expected per-preparer zstdSmallEnc pointer reuse across GC and 256 KiB frame")
	}

	// Verify round-trip decode for >256 KiB fallback path as well.
	over256 := bytes.Repeat([]byte("gateway-bson-over-"), ((blockZstdSmallMaxBytes+1024)/18)+1)[:blockZstdSmallMaxBytes+1024]
	bodyOver, statsOver, err := p.PrepareFrameInto(body[:0], 0, nil, []Record{{RID: 1002, Value: over256}})
	if err != nil {
		t.Fatalf("PrepareFrameInto(>256KiB): %v", err)
	}
	if !statsOver.Kept {
		t.Fatalf("expected >256 KiB frame to compress, got %+v", statsOver)
	}
	header, _, _, payload, err := DecodeFrame(bodyOver)
	if err != nil {
		t.Fatalf("DecodeFrame(>256KiB): %v", err)
	}
	gotOver, err := decodeBlockPayload(header.Reserved, payload, uint32(len(over256)), nil)
	if err != nil {
		t.Fatalf("decodeBlockPayload(>256KiB): %v", err)
	}
	if !bytes.Equal(gotOver, over256) {
		t.Fatalf(">256 KiB round-trip mismatch")
	}
}
