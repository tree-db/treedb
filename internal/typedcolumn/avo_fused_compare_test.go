package typedcolumn

import (
	"encoding/binary"
	"math"
	"math/rand"
	"slices"
	"testing"
)

func scalarOracleUint8RangeMask(src []byte, low, high uint8, dst []uint64) int {
	n := len(src)
	if n == 0 {
		return 0
	}
	words := (n + 63) / 64
	clear(dst[:words])
	if low > high {
		return 0
	}
	count := 0
	for i, v := range src {
		if v >= low && v <= high {
			dst[i>>6] |= uint64(1) << uint(i&63)
			count++
		}
	}
	return count
}

func scalarOracleUint16RangeMask(src []byte, n int, low, high uint16, dst []uint64) int {
	if n <= 0 {
		return 0
	}
	words := (n + 63) / 64
	clear(dst[:words])
	if low > high {
		return 0
	}
	count := 0
	for i := 0; i < n; i++ {
		v := binary.LittleEndian.Uint16(src[i*2:])
		if v >= low && v <= high {
			dst[i>>6] |= uint64(1) << uint(i&63)
			count++
		}
	}
	return count
}

func scalarOracleOffsetRangeMask(offsets []uint64, base, low, high int64, dst []uint64) int {
	n := len(offsets)
	if n == 0 {
		return 0
	}
	words := (n + 63) / 64
	clear(dst[:words])
	if low > high || high < base {
		return 0
	}
	count := 0
	for i, off := range offsets {
		// Compare mathematically without signed int64 overflow:
		// base + off >= low  <=> (low <= base) || (off >= uint64(low)-uint64(base))
		// base + off <= high <=> off <= uint64(high)-uint64(base)
		loOK := low <= base || off >= uint64(low)-uint64(base)
		hiOK := off <= uint64(high)-uint64(base)
		if loOK && hiOK {
			dst[i>>6] |= uint64(1) << uint(i&63)
			count++
		}
	}
	return count
}

func assertTailBitsZero(t *testing.T, name string, n int, mask []uint64) {
	t.Helper()
	if rem := n % 64; rem != 0 && len(mask) > 0 {
		valid := (uint64(1) << uint(rem)) - 1
		if mask[len(mask)-1]&^valid != 0 {
			t.Fatalf("%s n=%d stray high tail bits: 0x%x (valid=0x%x)", name, n, mask[len(mask)-1], valid)
		}
	}
}

func TestFusedRangeMaskW8Differential(t *testing.T) {
	rng := rand.New(rand.NewSource(20261601))

	edgeBounds := [][2]uint8{
		{0, 0},
		{0, 1},
		{0, 254},
		{0, 255},
		{1, 1},
		{1, 254},
		{1, 255},
		{127, 128},
		{128, 128},
		{254, 254},
		{254, 255},
		{255, 255},
		{255, 0},   // empty
		{128, 127}, // empty
		{10, 200},
		{42, 42},
	}

	lengths := make([]int, 0, 202)
	for n := 0; n <= 200; n++ {
		lengths = append(lengths, n)
	}
	lengths = append(lengths, 8192)

	for _, n := range lengths {
		// Test misaligned slice offset (1..7 bytes) for non-empty and empty inputs.
		shift := n % 8
		buf := make([]byte, n+shift+4)
		src := buf[shift : shift+n]
		for i := range src {
			switch i % 11 {
			case 0:
				src[i] = 0
			case 1:
				src[i] = 1
			case 2:
				src[i] = 127
			case 3:
				src[i] = 128
			case 4:
				src[i] = 254
			case 5:
				src[i] = 255
			default:
				src[i] = byte(rng.Intn(256))
			}
		}

		words := (n + 63) / 64
		gotMask := make([]uint64, words+1)
		wantMask := make([]uint64, words)
		const sentinel = uint64(0xDEADBEEFCAFEBABE)

		for _, b := range edgeBounds {
			for i := 0; i < words; i++ {
				gotMask[i] = ^uint64(0)
			}
			gotMask[words] = sentinel

			gotCnt := FilterUint8RangeMask(src, b[0], b[1], gotMask[:words])
			wantCnt := scalarOracleUint8RangeMask(src, b[0], b[1], wantMask)
			if gotCnt != wantCnt || !slices.Equal(gotMask[:words], wantMask) {
				t.Fatalf("FilterUint8RangeMask n=%d shift=%d [%d,%d] gotCnt=%d wantCnt=%d",
					n, shift, b[0], b[1], gotCnt, wantCnt)
			}
			if gotMask[words] != sentinel {
				t.Fatalf("FilterUint8RangeMask n=%d overwrote sentinel", n)
			}
			assertTailBitsZero(t, "FilterUint8RangeMask", n, gotMask[:words])

			// Verify pure-Go generic helper matches as well.
			for i := 0; i < words; i++ {
				gotMask[i] = ^uint64(0)
			}
			genCnt := filterUint8RangeMaskGeneric(src, b[0], b[1], gotMask[:words])
			if genCnt != wantCnt || !slices.Equal(gotMask[:words], wantMask) {
				t.Fatalf("filterUint8RangeMaskGeneric n=%d [%d,%d] gotCnt=%d wantCnt=%d",
					n, b[0], b[1], genCnt, wantCnt)
			}
		}
	}

	// Verify zero heap allocations on steady-state W8 path.
	src := make([]byte, 8192)
	dst := make([]uint64, 8192/64)
	allocs := testing.AllocsPerRun(100, func() {
		_ = FilterUint8RangeMask(src, 10, 200, dst)
	})
	if allocs != 0 {
		t.Fatalf("FilterUint8RangeMask allocs=%.2f want 0", allocs)
	}
}

func TestFusedRangeMaskW16Differential(t *testing.T) {
	rng := rand.New(rand.NewSource(20261602))

	edgeBounds := [][2]uint16{
		{0, 0},
		{0, 1},
		{0, 65534},
		{0, 65535},
		{1, 1},
		{1, 65534},
		{1, 65535},
		{255, 256},
		{32767, 32768},
		{32768, 32768},
		{65534, 65534},
		{65534, 65535},
		{65535, 65535},
		{65535, 0},     // empty
		{32768, 32767}, // empty
		{1000, 50000},
		{12345, 12345},
	}

	lengths := make([]int, 0, 202)
	for n := 0; n <= 200; n++ {
		lengths = append(lengths, n)
	}
	lengths = append(lengths, 8192)

	for _, n := range lengths {
		shift := n % 7 // include odd-byte misalignment
		buf := make([]byte, n*2+shift+4)
		src := buf[shift : shift+n*2]
		for i := 0; i < n; i++ {
			var v uint16
			switch i % 13 {
			case 0:
				v = 0
			case 1:
				v = 1
			case 2:
				v = 255
			case 3:
				v = 256
			case 4:
				v = 32767
			case 5:
				v = 32768
			case 6:
				v = 65534
			case 7:
				v = 65535
			default:
				v = uint16(rng.Intn(65536))
			}
			binary.LittleEndian.PutUint16(src[i*2:], v)
		}

		words := (n + 63) / 64
		gotMask := make([]uint64, words+1)
		wantMask := make([]uint64, words)
		const sentinel = uint64(0xCAFEBABEDEADBEEF)

		for _, b := range edgeBounds {
			for i := 0; i < words; i++ {
				gotMask[i] = ^uint64(0)
			}
			gotMask[words] = sentinel

			gotCnt := FilterUint16RangeMask(src, n, b[0], b[1], gotMask[:words])
			wantCnt := scalarOracleUint16RangeMask(src, n, b[0], b[1], wantMask)
			if gotCnt != wantCnt || !slices.Equal(gotMask[:words], wantMask) {
				t.Fatalf("FilterUint16RangeMask n=%d shift=%d [%d,%d] gotCnt=%d wantCnt=%d",
					n, shift, b[0], b[1], gotCnt, wantCnt)
			}
			if gotMask[words] != sentinel {
				t.Fatalf("FilterUint16RangeMask n=%d overwrote sentinel", n)
			}
			assertTailBitsZero(t, "FilterUint16RangeMask", n, gotMask[:words])

			// Verify pure-Go generic helper matches as well.
			for i := 0; i < words; i++ {
				gotMask[i] = ^uint64(0)
			}
			genCnt := filterUint16RangeMaskGeneric(src, n, b[0], b[1], gotMask[:words])
			if genCnt != wantCnt || !slices.Equal(gotMask[:words], wantMask) {
				t.Fatalf("filterUint16RangeMaskGeneric n=%d [%d,%d] gotCnt=%d wantCnt=%d",
					n, b[0], b[1], genCnt, wantCnt)
			}
		}
	}

	// Verify zero heap allocations on steady-state W16 path.
	src := make([]byte, 8192*2)
	dst := make([]uint64, 8192/64)
	allocs := testing.AllocsPerRun(100, func() {
		_ = FilterUint16RangeMask(src, 8192, 1000, 50000, dst)
	})
	if allocs != 0 {
		t.Fatalf("FilterUint16RangeMask allocs=%.2f want 0", allocs)
	}
}

func TestFusedRangeMaskOffsetsOverflowSafe(t *testing.T) {
	rng := rand.New(rand.NewSource(20261603))
	const n = 197 // non-multiple of 64 to exercise tail zeroing

	w8 := make([]byte, n)
	w8Off := make([]uint64, n)
	w16 := make([]byte, n*2)
	w16Off := make([]uint64, n)
	for i := 0; i < n; i++ {
		var u8 uint8
		var u16 uint16
		switch i % 6 {
		case 0:
			u8, u16 = 0, 0
		case 1:
			u8, u16 = 1, 1
		case 2:
			u8, u16 = 254, 65534
		case 3:
			u8, u16 = 255, 65535
		default:
			u8 = uint8(rng.Intn(256))
			u16 = uint16(rng.Intn(65536))
		}
		w8[i] = u8
		w8Off[i] = uint64(u8)
		binary.LittleEndian.PutUint16(w16[i*2:], u16)
		w16Off[i] = uint64(u16)
	}

	type tc struct {
		name           string
		base, lo, hi   int64
		expectEmptyW8  bool
		expectEmptyW16 bool
	}
	cases := []tc{
		{"zero_full", 0, 0, 65535, false, false},
		{"zero_empty_inv", 0, 100, 50, true, true},
		{"neg_straddle", -100, -100, 100, false, false},
		{"neg_below_base", -100, -500, 50, false, false},
		{"neg_above_max", -100, 200, 500, true, false},
		{"min_int64_full", math.MinInt64, math.MinInt64, math.MaxInt64, false, false},
		{"min_int64_exact_lo", math.MinInt64, math.MinInt64, math.MinInt64, false, false},
		{"min_int64_window", math.MinInt64, math.MinInt64 + 10, math.MinInt64 + 255, false, false},
		{"min_int64_above_w8", math.MinInt64, math.MinInt64 + 256, math.MinInt64 + 70000, true, false},
		{"min_int64_above_w16", math.MinInt64, math.MinInt64 + 65536, math.MaxInt64, true, true},
		{"min_int64_at_max_int64", math.MinInt64, math.MaxInt64, math.MaxInt64, true, true},
		{"max_int64_exact", math.MaxInt64, math.MaxInt64, math.MaxInt64, false, false},
		{"max_int64_below", math.MaxInt64, math.MinInt64, math.MaxInt64 - 1, true, true},
		{"max_int64_minus_5", math.MaxInt64 - 5, math.MaxInt64 - 3, math.MaxInt64, false, false},
		{"max_int64_minus_5_full_lo", math.MaxInt64 - 5, math.MinInt64, math.MaxInt64, false, false},
		{"max_int64_minus_255", math.MaxInt64 - 255, math.MaxInt64 - 200, math.MaxInt64, false, false},
		{"max_int64_minus_65535", math.MaxInt64 - 65535, math.MaxInt64 - 1000, math.MaxInt64, true, false},
		{"max_int64_minus_10_hi_lt_base", math.MaxInt64 - 10, math.MinInt64, math.MaxInt64 - 11, true, true},
	}

	words := (n + 63) / 64
	gotMask := make([]uint64, words)
	wantMask := make([]uint64, words)

	for _, c := range cases {
		// W8
		for i := range gotMask {
			gotMask[i] = ^uint64(0)
		}
		gotCnt := FilterOffsetRangeMaskW8(w8, n, c.base, c.lo, c.hi, gotMask)
		wantCnt := scalarOracleOffsetRangeMask(w8Off, c.base, c.lo, c.hi, wantMask)
		if gotCnt != wantCnt || !slices.Equal(gotMask, wantMask) {
			t.Fatalf("W8 %s: gotCnt=%d wantCnt=%d", c.name, gotCnt, wantCnt)
		}
		if c.expectEmptyW8 && gotCnt != 0 {
			t.Fatalf("W8 %s: expected empty, got %d", c.name, gotCnt)
		}
		assertTailBitsZero(t, "FilterOffsetRangeMaskW8/"+c.name, n, gotMask)

		// W16
		for i := range gotMask {
			gotMask[i] = ^uint64(0)
		}
		gotCnt = FilterOffsetRangeMaskW16(w16, n, c.base, c.lo, c.hi, gotMask)
		wantCnt = scalarOracleOffsetRangeMask(w16Off, c.base, c.lo, c.hi, wantMask)
		if gotCnt != wantCnt || !slices.Equal(gotMask, wantMask) {
			t.Fatalf("W16 %s: gotCnt=%d wantCnt=%d", c.name, gotCnt, wantCnt)
		}
		if c.expectEmptyW16 && gotCnt != 0 {
			t.Fatalf("W16 %s: expected empty, got %d", c.name, gotCnt)
		}
		assertTailBitsZero(t, "FilterOffsetRangeMaskW16/"+c.name, n, gotMask)
	}

	// Empty fast-exit must clear dst even when src is nil.
	for i := range gotMask {
		gotMask[i] = ^uint64(0)
	}
	if got := FilterOffsetRangeMaskW8(nil, n, 0, 256, 300, gotMask); got != 0 {
		t.Fatalf("W8 nil src empty fast-exit got %d", got)
	}
	for i, w := range gotMask {
		if w != 0 {
			t.Fatalf("W8 nil src empty fast-exit dst[%d]=0x%x want 0", i, w)
		}
	}
	for i := range gotMask {
		gotMask[i] = ^uint64(0)
	}
	if got := FilterOffsetRangeMaskW16(nil, n, 100, 50, 99, gotMask); got != 0 {
		t.Fatalf("W16 nil src empty fast-exit got %d", got)
	}
	for i, w := range gotMask {
		if w != 0 {
			t.Fatalf("W16 nil src empty fast-exit dst[%d]=0x%x want 0", i, w)
		}
	}

	// n == 0 must return 0 safely with nil slices.
	if got := FilterOffsetRangeMaskW8(nil, 0, 0, 0, 255, nil); got != 0 {
		t.Fatalf("W8 n=0 got %d", got)
	}
	if got := FilterOffsetRangeMaskW16(nil, 0, 0, 0, 65535, nil); got != 0 {
		t.Fatalf("W16 n=0 got %d", got)
	}
}

func TestFusedRangeMaskMatchesUnpackPlusFilter(t *testing.T) {
	rng := rand.New(rand.NewSource(20261604))
	const n = 8192
	const base = int64(1_000_000)

	w8 := make([]byte, n)
	w16 := make([]byte, n*2)
	for i := 0; i < n; i++ {
		w8[i] = byte(rng.Intn(256))
		binary.LittleEndian.PutUint16(w16[i*2:], uint16(rng.Intn(65536)))
	}

	unpacked := make([]int64, n)
	words := (n + 63) / 64
	gotMask := make([]uint64, words)
	wantMask := make([]uint64, words)

	// W8
	if err := UnpackBitPackedInt64(unpacked, w8, 8, base); err != nil {
		t.Fatalf("UnpackBitPackedInt64 W8: %v", err)
	}
	wantCnt := FilterInt64RangeMask(unpacked, base+40, base+180, wantMask)
	gotCnt := FilterOffsetRangeMaskW8(w8, n, base, base+40, base+180, gotMask)
	if gotCnt != wantCnt || !slices.Equal(gotMask, wantMask) {
		t.Fatalf("W8 fused vs unpack+filter mismatch: got=%d want=%d", gotCnt, wantCnt)
	}

	// W16
	if err := UnpackBitPackedInt64(unpacked, w16, 16, base); err != nil {
		t.Fatalf("UnpackBitPackedInt64 W16: %v", err)
	}
	wantCnt = FilterInt64RangeMask(unpacked, base+10000, base+45000, wantMask)
	gotCnt = FilterOffsetRangeMaskW16(w16, n, base, base+10000, base+45000, gotMask)
	if gotCnt != wantCnt || !slices.Equal(gotMask, wantMask) {
		t.Fatalf("W16 fused vs unpack+filter mismatch: got=%d want=%d", gotCnt, wantCnt)
	}
}

func BenchmarkFusedRangeMaskW8(b *testing.B) {
	const n = 8192
	const base = int64(1_000_000)
	rng := rand.New(rand.NewSource(20261610))
	src := make([]byte, n)
	for i := range src {
		src[i] = byte(rng.Intn(256))
	}
	dst := make([]uint64, (n+63)/64)
	unpacked := make([]int64, n)

	b.Run("FusedSIMD", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(src)))
		b.ResetTimer()
		var sink int
		for i := 0; i < b.N; i++ {
			sink += FilterOffsetRangeMaskW8(src, n, base, base+40, base+180, dst)
		}
		typedColumnCodecBenchmarkSink += uint64(sink)
	})
	b.Run("FusedScalar", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(src)))
		b.ResetTimer()
		var sink int
		for i := 0; i < b.N; i++ {
			sink += filterUint8RangeMaskGeneric(src, 40, 180, dst)
		}
		typedColumnCodecBenchmarkSink += uint64(sink)
	})
	b.Run("UnpackPlusFilter", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(src)))
		b.ResetTimer()
		var sink int
		for i := 0; i < b.N; i++ {
			if err := UnpackBitPackedInt64(unpacked, src, 8, base); err != nil {
				b.Fatal(err)
			}
			sink += FilterInt64RangeMask(unpacked, base+40, base+180, dst)
		}
		typedColumnCodecBenchmarkSink += uint64(sink)
	})
}

func BenchmarkFusedRangeMaskW16(b *testing.B) {
	const n = 8192
	const base = int64(1_000_000)
	rng := rand.New(rand.NewSource(20261611))
	src := make([]byte, n*2)
	for i := 0; i < n; i++ {
		binary.LittleEndian.PutUint16(src[i*2:], uint16(rng.Intn(65536)))
	}
	dst := make([]uint64, (n+63)/64)
	unpacked := make([]int64, n)

	b.Run("FusedSIMD", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(src)))
		b.ResetTimer()
		var sink int
		for i := 0; i < b.N; i++ {
			sink += FilterOffsetRangeMaskW16(src, n, base, base+10000, base+45000, dst)
		}
		typedColumnCodecBenchmarkSink += uint64(sink)
	})
	b.Run("FusedScalar", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(src)))
		b.ResetTimer()
		var sink int
		for i := 0; i < b.N; i++ {
			sink += filterUint16RangeMaskGeneric(src, n, 10000, 45000, dst)
		}
		typedColumnCodecBenchmarkSink += uint64(sink)
	})
	b.Run("UnpackPlusFilter", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(src)))
		b.ResetTimer()
		var sink int
		for i := 0; i < b.N; i++ {
			if err := UnpackBitPackedInt64(unpacked, src, 16, base); err != nil {
				b.Fatal(err)
			}
			sink += FilterInt64RangeMask(unpacked, base+10000, base+45000, dst)
		}
		typedColumnCodecBenchmarkSink += uint64(sink)
	})
}
