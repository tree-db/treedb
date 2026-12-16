package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/tree-db/minlz"
)

func isMinLZSIMDStream(t *testing.T, enc []byte) bool {
	t.Helper()
	if len(enc) < 2 || enc[0] != 0 {
		t.Fatalf("unexpected MinLZ stream header: len=%d first=%#x", len(enc), enc[0])
	}
	v, n := binary.Uvarint(enc[1:])
	if n <= 0 {
		t.Fatalf("invalid MinLZ length varint")
	}
	return v >= 1<<24
}

func makeTypedColumnSyntheticPayload(size int) []byte {
	buf := make([]byte, 0, size+128)
	for i := 0; len(buf) < size; i++ {
		buf = append(buf, fmt.Sprintf("col:tenant_%03d:event_%06d:region=us-east-1:status=ok\x00", i%64, i)...)
	}
	return buf[:size]
}

func TestTypedColumnMinLZCalibration(t *testing.T) {
	for _, tc := range []struct {
		rawLen int
		want   int
	}{
		{0, minlz.LevelFastest},
		{4 << 10, minlz.LevelFastest},
		{typedColumnMinLZSIMDMinBytes - 1, minlz.LevelFastest},
		{typedColumnMinLZSIMDMinBytes, minlz.LevelFastestSIMD},
		{256 << 10, minlz.LevelFastestSIMD},
	} {
		if got := typedColumnMinLZEncodeLevel(tc.rawLen); got != tc.want {
			t.Fatalf("typedColumnMinLZEncodeLevel(%d)=%d want %d", tc.rawLen, got, tc.want)
		}
	}

	// Verify both EncodeAutoBlock (Speed profile fast-accept) and
	// admitCompressionInto (explicit CompressionMinLZ) emit scalar MinLZ for
	// <64 KiB and SIMD MinLZ for >=64 KiB.
	for _, tc := range []struct {
		name     string
		size     int
		wantSIMD bool
	}{
		{name: "4KiB_scalar", size: 4 << 10, wantSIMD: false},
		{name: "16KiB_scalar", size: 16 << 10, wantSIMD: false},
		{name: "64KiB_simd", size: 64 << 10, wantSIMD: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := makeTypedColumnSyntheticPayload(tc.size)

			comp, enc, err := EncodeAutoBlock(nil, raw, AutoCodecOptions{Profile: AutoCodecSpeed})
			if err != nil {
				t.Fatalf("EncodeAutoBlock: %v", err)
			}
			if comp != CompressionMinLZ {
				t.Fatalf("EncodeAutoBlock(%d) codec=%v want CompressionMinLZ", tc.size, comp)
			}
			if got := isMinLZSIMDStream(t, enc); got != tc.wantSIMD {
				t.Fatalf("EncodeAutoBlock(%d) SIMD=%v want %v", tc.size, got, tc.wantSIMD)
			}
			dec, err := minlz.Decode(nil, enc)
			if err != nil {
				t.Fatalf("minlz.Decode(autocodec): %v", err)
			}
			if !bytes.Equal(dec, raw) {
				t.Fatalf("EncodeAutoBlock round-trip mismatch")
			}

			sel, err := admitCompressionInto(nil, raw, EncodingRawBytesOffsets, CompressionMinLZ)
			if err != nil {
				t.Fatalf("admitCompressionInto: %v", err)
			}
			if sel.Actual != CompressionMinLZ {
				t.Fatalf("admitCompressionInto(%d) actual=%v want CompressionMinLZ", tc.size, sel.Actual)
			}
			if got := isMinLZSIMDStream(t, sel.Payload); got != tc.wantSIMD {
				t.Fatalf("admitCompressionInto(%d) SIMD=%v want %v", tc.size, got, tc.wantSIMD)
			}
			dec2, err := minlz.Decode(nil, sel.Payload)
			if err != nil {
				t.Fatalf("minlz.Decode(granule): %v", err)
			}
			if !bytes.Equal(dec2, raw) {
				t.Fatalf("admitCompressionInto round-trip mismatch")
			}
		})
	}
}

func BenchmarkTypedColumnMinLZSmallBlock(b *testing.B) {
	for _, sz := range []struct {
		name  string
		bytes int
	}{
		{name: "4KiB_Probe", bytes: 4 << 10},
		{name: "16KiB_Granule", bytes: 16 << 10},
		{name: "32KiB_Granule", bytes: 32 << 10},
	} {
		raw := makeTypedColumnSyntheticPayload(sz.bytes)
		need := minlz.MaxEncodedLen(len(raw))
		encScalar, err := minlz.Encode(make([]byte, need), raw, typedColumnMinLZEncodeLevel(len(raw)))
		if err != nil {
			b.Fatal(err)
		}
		encSIMD, err := minlz.Encode(make([]byte, need), raw, minlz.LevelFastestSIMD)
		if err != nil {
			b.Fatal(err)
		}

		b.Run(fmt.Sprintf("Encode/%s/CalibratedScalar", sz.name), func(b *testing.B) {
			dst := make([]byte, need)
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := minlz.Encode(dst, raw, typedColumnMinLZEncodeLevel(len(raw))); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(encScalar))/float64(len(raw)), "stored/raw")
		})
		b.Run(fmt.Sprintf("Encode/%s/UncalibratedSIMD", sz.name), func(b *testing.B) {
			dst := make([]byte, need)
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := minlz.Encode(dst, raw, minlz.LevelFastestSIMD); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(encSIMD))/float64(len(raw)), "stored/raw")
		})
		b.Run(fmt.Sprintf("Decode/%s/CalibratedScalar", sz.name), func(b *testing.B) {
			dst := make([]byte, len(raw))
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := minlz.Decode(dst, encScalar); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("Decode/%s/UncalibratedSIMD", sz.name), func(b *testing.B) {
			dst := make([]byte, len(raw))
			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := minlz.Decode(dst, encSIMD); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
