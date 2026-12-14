package commitlog

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/tree-db/compress/s2"
	"github.com/tree-db/compress/zstd"
	"github.com/tree-db/minlz"
)

func rawKVCompressBenchSplitMix64(state *uint64) uint64 {
	*state += 0x9e3779b97f4a7c15
	z := *state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func rawKVCompressBenchFillSplitMix64(dst []byte, state *uint64) {
	i := 0
	for ; i+8 <= len(dst); i += 8 {
		binary.LittleEndian.PutUint64(dst[i:i+8], rawKVCompressBenchSplitMix64(state))
	}
	if i < len(dst) {
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], rawKVCompressBenchSplitMix64(state))
		copy(dst[i:], tmp[:len(dst)-i])
	}
}

func rawKVCompressBenchBuildPayload(tb testing.TB, pattern string, count int, valSize int) []byte {
	tb.Helper()
	tmpl := make([]byte, valSize)
	pat := []byte(`{"key":"value","active":true}`)
	for i := 0; i < len(tmpl); {
		i += copy(tmpl[i:], pat)
	}
	var pool [][]byte
	if pattern == "repeat_tail64_pool2048" {
		pool = make([][]byte, 2048)
		for i := range pool {
			v := make([]byte, valSize)
			copy(v, tmpl)
			st := uint64(0x123456789abcdef0) ^ uint64(i+1)*0x9e3779b97f4a7c15
			rawKVCompressBenchFillSplitMix64(v[valSize-64:], &st)
			pool[i] = v
		}
	}

	var b RawKVBatchPayloadBuilder
	if err := b.ResetWithHint(count, count*(42+valSize)); err != nil {
		tb.Fatalf("ResetWithHint: %v", err)
	}
	b.EnableEntryRevisions()
	keyBuf := make([]byte, 42)
	valBuf := make([]byte, valSize)
	for i := 0; i < count; i++ {
		copy(keyBuf, "user:tenant-0001:records:bucket-00:")
		binary.BigEndian.PutUint64(keyBuf[34:42], uint64(i))
		switch pattern {
		case "repeat_tail64_pool2048":
			copy(valBuf, pool[i%len(pool)])
		case "repeat_tail64_unique":
			copy(valBuf, tmpl)
			st := uint64(0x123456789abcdef0) ^ uint64(i+1)*0x9e3779b97f4a7c15
			rawKVCompressBenchFillSplitMix64(valBuf[valSize-64:], &st)
		case "random":
			st := uint64(0xfeedfacecafebeef) ^ uint64(i+1)*0x9e3779b97f4a7c15
			rawKVCompressBenchFillSplitMix64(valBuf, &st)
		case "random_incompressible":
			st := uint64(0xfeedfacecafebeef) ^ uint64(i+1)*0x9e3779b97f4a7c15
			rawKVCompressBenchFillSplitMix64(keyBuf, &st)
			rawKVCompressBenchFillSplitMix64(valBuf, &st)
		default:
			tb.Fatalf("unknown pattern %q", pattern)
		}
		if _, _, err := b.Append(RawKVOperation{
			Op:       RawKVOpSet,
			Key:      keyBuf,
			Value:    valBuf,
			Revision: uint64(i + 1),
		}); err != nil {
			tb.Fatalf("Append(%d): %v", i, err)
		}
	}
	return append([]byte(nil), b.Payload()...)
}

func BenchmarkRawKVBatchPayloadCodecSelection(b *testing.B) {
	patterns := []string{
		"repeat_tail64_pool2048",
		"repeat_tail64_unique",
		"random",
		"random_incompressible",
	}
	zstdEnc, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderCRC(false),
		zstd.WithWindowSize(512<<10),
	)
	if err != nil {
		b.Fatalf("zstd.NewWriter: %v", err)
	}
	defer zstdEnc.Close()

	for _, pat := range patterns {
		raw := rawKVCompressBenchBuildPayload(b, pat, 8000, 256)
		b.Run(fmt.Sprintf("%s/minlz_fastest", pat), func(b *testing.B) {
			maxLen := minlz.MaxEncodedLen(len(raw))
			dst := make([]byte, maxLen)
			out := minlz.TryEncode(dst, raw, minlz.LevelFastest)
			outLen := len(out)
			ratio := 1.0
			if outLen > 0 {
				ratio = float64(len(raw)) / float64(outLen)
			}
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out = minlz.TryEncode(dst, raw, minlz.LevelFastest)
			}
			b.ReportMetric(float64(len(raw)), "raw_B")
			b.ReportMetric(float64(outLen), "comp_B")
			b.ReportMetric(ratio, "ratio_x")
		})
		b.Run(fmt.Sprintf("%s/minlz_fastest_simd", pat), func(b *testing.B) {
			maxLen := minlz.MaxEncodedLen(len(raw))
			dst := make([]byte, maxLen)
			out := minlz.TryEncode(dst, raw, minlz.LevelFastestSIMD)
			outLen := len(out)
			ratio := 1.0
			if outLen > 0 {
				ratio = float64(len(raw)) / float64(outLen)
			}
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out = minlz.TryEncode(dst, raw, minlz.LevelFastestSIMD)
			}
			b.ReportMetric(float64(len(raw)), "raw_B")
			b.ReportMetric(float64(outLen), "comp_B")
			b.ReportMetric(ratio, "ratio_x")
		})
		b.Run(fmt.Sprintf("%s/minlz_superfast", pat), func(b *testing.B) {
			maxLen := minlz.MaxEncodedLen(len(raw))
			dst := make([]byte, maxLen)
			out := minlz.TryEncode(dst, raw, minlz.LevelSuperFast)
			outLen := len(out)
			ratio := 1.0
			if outLen > 0 {
				ratio = float64(len(raw)) / float64(outLen)
			}
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out = minlz.TryEncode(dst, raw, minlz.LevelSuperFast)
			}
			b.ReportMetric(float64(len(raw)), "raw_B")
			b.ReportMetric(float64(outLen), "comp_B")
			b.ReportMetric(ratio, "ratio_x")
		})
		b.Run(fmt.Sprintf("%s/s2_encode", pat), func(b *testing.B) {
			maxLen := s2.MaxEncodedLen(len(raw))
			dst := make([]byte, maxLen)
			out := s2.Encode(dst, raw)
			outLen := len(out)
			ratio := float64(len(raw)) / float64(outLen)
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out = s2.Encode(dst, raw)
			}
			b.ReportMetric(float64(len(raw)), "raw_B")
			b.ReportMetric(float64(outLen), "comp_B")
			b.ReportMetric(ratio, "ratio_x")
		})
		b.Run(fmt.Sprintf("%s/zstd_fastest", pat), func(b *testing.B) {
			dst := make([]byte, 0, len(raw)+64<<10)
			out := zstdEnc.EncodeAll(raw, dst[:0])
			outLen := len(out)
			ratio := float64(len(raw)) / float64(outLen)
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out = zstdEnc.EncodeAll(raw, dst[:0])
			}
			b.ReportMetric(float64(len(raw)), "raw_B")
			b.ReportMetric(float64(outLen), "comp_B")
			b.ReportMetric(ratio, "ratio_x")
		})
	}
}

func BenchmarkCompressRawKVBatchPayloadTo(b *testing.B) {
	patterns := []string{
		"repeat_tail64_pool2048",
		"repeat_tail64_unique",
		"random",
		"random_incompressible",
	}
	for _, pat := range patterns {
		raw := rawKVCompressBenchBuildPayload(b, pat, 8000, 256)
		b.Run(pat, func(b *testing.B) {
			dst := make([]byte, 0, RawKVBatchCompressedScratchCap(len(raw)))
			out, compressed := CompressRawKVBatchPayloadTo(dst, raw)
			outLen := len(out)
			ratio := float64(len(raw)) / float64(outLen)
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, compressed = CompressRawKVBatchPayloadTo(dst, raw)
			}
			_ = compressed
			b.ReportMetric(float64(len(raw)), "raw_B")
			b.ReportMetric(float64(outLen), "out_B")
			b.ReportMetric(ratio, "ratio_x")
		})
	}
}
