package typedcolumn

import (
	"math"
	"testing"
)

func TestWidenToInt64Parity(t *testing.T) {
	lengths := make([]int, 0, 259)
	for n := 0; n <= 257; n++ {
		lengths = append(lengths, n)
	}
	lengths = append(lengths, 8192)
	for _, n := range lengths {
		s8 := make([]int8, n+3)
		s16 := make([]int16, n+3)
		s32 := make([]int32, n+3)
		u32 := make([]uint32, n+3)
		for i := range s8 {
			switch i % 7 {
			case 0:
				s8[i] = math.MinInt8
				s16[i] = math.MinInt16
				s32[i] = math.MinInt32
				u32[i] = math.MaxUint32
			case 1:
				s8[i] = math.MaxInt8
				s16[i] = math.MaxInt16
				s32[i] = math.MaxInt32
				u32[i] = 0
			case 2:
				s8[i] = -1
				s16[i] = -1
				s32[i] = -1
				u32[i] = 1<<31 | uint32(i)
			default:
				s8[i] = int8(i*13 - 64)
				s16[i] = int16(i*257 - 16000)
				s32[i] = int32(i*100003 - 50000000)
				u32[i] = uint32(i)*2654435761 + 7
			}
		}

		// Test both aligned (off=0) and misaligned (off=1,3) sub-slices.
		for _, off := range []int{0, 1, 3} {
			got := make([]int64, n)
			want := make([]int64, n)

			WidenInt8ToInt64(got, s8[off:off+n])
			widenInt8ToInt64Generic(want, s8[off:off+n])
			for i := range got {
				if got[i] != want[i] {
					t.Fatalf("WidenInt8ToInt64 n=%d off=%d idx=%d: got=%d want=%d", n, off, i, got[i], want[i])
				}
			}

			WidenInt16ToInt64(got, s16[off:off+n])
			widenInt16ToInt64Generic(want, s16[off:off+n])
			for i := range got {
				if got[i] != want[i] {
					t.Fatalf("WidenInt16ToInt64 n=%d off=%d idx=%d: got=%d want=%d", n, off, i, got[i], want[i])
				}
			}

			WidenInt32ToInt64(got, s32[off:off+n])
			widenInt32ToInt64Generic(want, s32[off:off+n])
			for i := range got {
				if got[i] != want[i] {
					t.Fatalf("WidenInt32ToInt64 n=%d off=%d idx=%d: got=%d want=%d", n, off, i, got[i], want[i])
				}
			}

			WidenUint32ToInt64(got, u32[off:off+n])
			widenUint32ToInt64Generic(want, u32[off:off+n])
			for i := range got {
				if got[i] != want[i] {
					t.Fatalf("WidenUint32ToInt64 n=%d off=%d idx=%d: got=%d want=%d", n, off, i, got[i], want[i])
				}
			}
		}
	}
}

func BenchmarkWidenToInt64_8192(b *testing.B) {
	const n = 8192
	dst := make([]int64, n)
	s8 := make([]int8, n)
	s16 := make([]int16, n)
	s32 := make([]int32, n)
	u32 := make([]uint32, n)
	for i := 0; i < n; i++ {
		s8[i] = int8(i - 64)
		s16[i] = int16(i*3 - 1000)
		s32[i] = int32(i*17 - 50000)
		u32[i] = uint32(i*29 + 1)
	}

	b.Run("Int8_SIMD", func(b *testing.B) {
		b.SetBytes(n * 8)
		for i := 0; i < b.N; i++ {
			WidenInt8ToInt64(dst, s8)
		}
	})
	b.Run("Int8_Generic", func(b *testing.B) {
		b.SetBytes(n * 8)
		for i := 0; i < b.N; i++ {
			widenInt8ToInt64Generic(dst, s8)
		}
	})
	b.Run("Int16_SIMD", func(b *testing.B) {
		b.SetBytes(n * 8)
		for i := 0; i < b.N; i++ {
			WidenInt16ToInt64(dst, s16)
		}
	})
	b.Run("Int16_Generic", func(b *testing.B) {
		b.SetBytes(n * 8)
		for i := 0; i < b.N; i++ {
			widenInt16ToInt64Generic(dst, s16)
		}
	})
	b.Run("Int32_SIMD", func(b *testing.B) {
		b.SetBytes(n * 8)
		for i := 0; i < b.N; i++ {
			WidenInt32ToInt64(dst, s32)
		}
	})
	b.Run("Int32_Generic", func(b *testing.B) {
		b.SetBytes(n * 8)
		for i := 0; i < b.N; i++ {
			widenInt32ToInt64Generic(dst, s32)
		}
	})
	b.Run("Uint32_SIMD", func(b *testing.B) {
		b.SetBytes(n * 8)
		for i := 0; i < b.N; i++ {
			WidenUint32ToInt64(dst, u32)
		}
	})
	b.Run("Uint32_Generic", func(b *testing.B) {
		b.SetBytes(n * 8)
		for i := 0; i < b.N; i++ {
			widenUint32ToInt64Generic(dst, u32)
		}
	})
}
