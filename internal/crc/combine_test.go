package crc

import (
	stdcrc32 "hash/crc32"
	"math"
	"math/rand"
	"testing"
)

func TestCRCAppendZerosAndCombineBitExact(t *testing.T) {
	t.Parallel()

	ieeeTable := stdcrc32.MakeTable(stdcrc32.IEEE)

	t.Run("non_positive_lengths", func(t *testing.T) {
		for _, seed := range []uint32{0, 1, 0xffffffff, 0xdeadbeef, 0x12345678} {
			for _, n := range []int{0, -1, -7, -4096, math.MinInt} {
				if got := AppendZeros(seed, n); got != seed {
					t.Fatalf("AppendZeros(0x%08x, %d) = 0x%08x, want 0x%08x", seed, n, got, seed)
				}
				if got := Combine(seed, 0x89abcdef, n); got != seed {
					t.Fatalf("Combine(0x%08x, 0x89abcdef, %d) = 0x%08x, want 0x%08x", seed, n, got, seed)
				}
			}
		}
	})

	t.Run("append_zeros_exact_lengths", func(t *testing.T) {
		lengths := []int{
			0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 12, 15, 16, 17, 31, 32, 33,
			63, 64, 65, 127, 128, 129, 255, 256, 257, 511, 512, 513,
			1023, 1024, 1025, 2047, 2048, 2049, 3072, 3583, 3584, 3585,
			4095, 4096, 4097, 8191, 8192, 8193, 65535, 65536, 65537,
			1 << 20,
		}
		maxLen := lengths[len(lengths)-1]
		zeros := make([]byte, maxLen)
		seeds := []uint32{
			0,
			1,
			0xffffffff,
			0xdeadbeef,
			Checksum([]byte("123456789")),
			Checksum([]byte("hello world")),
		}

		for _, seed := range seeds {
			for _, n := range lengths {
				want := stdcrc32.Update(seed, ieeeTable, zeros[:n])
				got := AppendZeros(seed, n)
				if got != want {
					t.Fatalf("AppendZeros(0x%08x, %d) = 0x%08x, want 0x%08x", seed, n, got, want)
				}
				// Verify IEEE pre/post-XOR invariant: AppendZeros(sum, n) == Combine(sum, CRC(0^n), n).
				crcZeros := stdcrc32.ChecksumIEEE(zeros[:n])
				if comb := Combine(seed, crcZeros, n); comb != want {
					t.Fatalf("Combine(0x%08x, CRC(0^%d)=0x%08x, %d) = 0x%08x, want 0x%08x", seed, n, crcZeros, n, comb, want)
				}
				// Guard against the common bug Combine(sum, 0, n) when n > 0 and CRC(0^n) != 0.
				if n > 0 && crcZeros != 0 && got == Combine(seed, 0, n) {
					t.Fatalf("AppendZeros(0x%08x, %d) unexpectedly matched Combine(sum, 0, n)", seed, n)
				}
			}
		}
	})

	t.Run("combine_exact_lengths", func(t *testing.T) {
		rng := rand.New(rand.NewSource(0xc1c0bb1e))
		lens := []int{0, 1, 2, 3, 4, 7, 8, 13, 15, 16, 31, 32, 63, 64, 127, 255, 512, 1021, 4096, 65537}
		for _, lenA := range lens {
			a := make([]byte, lenA)
			_, _ = rng.Read(a)
			crcA := stdcrc32.ChecksumIEEE(a)
			for _, lenB := range lens {
				b := make([]byte, lenB)
				_, _ = rng.Read(b)
				crcB := stdcrc32.ChecksumIEEE(b)

				want := stdcrc32.Update(crcA, ieeeTable, b)
				got := Combine(crcA, crcB, lenB)
				if got != want {
					t.Fatalf("Combine(lenA=%d, lenB=%d) = 0x%08x, want 0x%08x", lenA, lenB, got, want)
				}
			}
		}
	})

	t.Run("randomized_prefix_zero_suffix_parity", func(t *testing.T) {
		rng := rand.New(rand.NewSource(0x20260c1))
		maxGap := 8192
		zeros := make([]byte, maxGap)
		for iter := 0; iter < 500; iter++ {
			preLen := rng.Intn(4096)
			gapLen := rng.Intn(maxGap + 1)
			sufLen := rng.Intn(4096)

			pre := make([]byte, preLen)
			suf := make([]byte, sufLen)
			_, _ = rng.Read(pre)
			_, _ = rng.Read(suf)

			want := stdcrc32.ChecksumIEEE(pre)
			want = stdcrc32.Update(want, ieeeTable, zeros[:gapLen])
			want = stdcrc32.Update(want, ieeeTable, suf)

			got := Checksum(pre)
			got = AppendZeros(got, gapLen)
			got = Update(got, suf)
			if got != want {
				t.Fatalf("iter=%d pre=%d gap=%d suf=%d: AppendZeros+Update=0x%08x want=0x%08x",
					iter, preLen, gapLen, sufLen, got, want)
			}

			gotComb := Combine(AppendZeros(Checksum(pre), gapLen), Checksum(suf), sufLen)
			if gotComb != want {
				t.Fatalf("iter=%d pre=%d gap=%d suf=%d: Combine=0x%08x want=0x%08x",
					iter, preLen, gapLen, sufLen, gotComb, want)
			}
		}
	})

	t.Run("64bit_lengths_algebraic_invariants", func(t *testing.T) {
		if math.MaxInt <= math.MaxUint32 {
			t.Skip("64-bit int required")
		}
		// Because the CRC-32/IEEE generator polynomial is primitive of degree 32
		// over GF(2), the linear shift operator Z has multiplicative order
		// 2^32 - 1 (odd, so coprime to 8). Thus shifting by (2^32 - 1) zero bytes
		// is the identity operator on every CRC state!
		period := int64(1)<<32 - 1
		shift32 := int64(1) << 32
		seeds := []uint32{0, 1, 0xffffffff, 0xdeadbeef, Checksum([]byte("treedb-crc-64bit"))}

		for _, seed := range seeds {
			// Identity at 2^32 - 1 bytes.
			if got := AppendZeros(seed, int(period)); got != seed {
				t.Fatalf("AppendZeros(0x%08x, 2^32-1) = 0x%08x, want identity 0x%08x", seed, got, seed)
			}
			// Shifting by 2^32 bytes must equal shifting by 1 byte (and NOT 0 bytes,
			// which would happen if bit 32 were silently truncated!).
			wantOne := AppendZeros(seed, 1)
			if got := AppendZeros(seed, int(shift32)); got != wantOne {
				t.Fatalf("AppendZeros(0x%08x, 1<<32) = 0x%08x, want AppendZeros(seed, 1)=0x%08x", seed, got, wantOne)
			}
			// Combine with len2 == 2^32 - 1 must equal crc1 ^ crc2.
			crc2 := uint32(0x5a5aa5a5)
			if got := Combine(seed, crc2, int(period)); got != seed^crc2 {
				t.Fatalf("Combine(0x%08x, 0x%08x, 2^32-1) = 0x%08x, want 0x%08x", seed, crc2, got, seed^crc2)
			}
			// Combine with len2 == 1<<32 must match Combine(..., 1).
			if got, want := Combine(seed, crc2, int(shift32)), Combine(seed, crc2, 1); got != want {
				t.Fatalf("Combine(0x%08x, 0x%08x, 1<<32) = 0x%08x, want Combine(..., 1)=0x%08x", seed, crc2, got, want)
			}

			// Additivity across large 64-bit lengths (> 2^32 up to near MaxInt64).
			pairs := [][2]int64{
				{int64(1) << 31, int64(1) << 31},
				{int64(1)<<32 + 12345, int64(1)<<35 + 67890},
				{int64(1)<<40 + 999999, int64(1)<<50 + 777777},
				{int64(1)<<61 + 17, int64(1)<<61 + 31},
			}
			for _, p := range pairs {
				a, b := int(p[0]), int(p[1])
				seq := AppendZeros(AppendZeros(seed, a), b)
				combined := AppendZeros(seed, a+b)
				if seq != combined {
					t.Fatalf("AppendZeros additivity failed for seed=0x%08x a=%d b=%d: seq=0x%08x combined=0x%08x",
						seed, a, b, seq, combined)
				}
				// Also cross-check against modular reduction mod (2^32 - 1).
				reduced := int((p[0] + p[1]) % period)
				if wantMod := AppendZeros(seed, reduced); combined != wantMod {
					t.Fatalf("AppendZeros mod-period mismatch for seed=0x%08x n=%d: got=0x%08x want=0x%08x",
						seed, a+b, combined, wantMod)
				}
			}

			// Boundary test at math.MaxInt (bit 62 set, all 63 low bits set).
			maxReduced := int(int64(math.MaxInt) % period)
			if got, want := AppendZeros(seed, math.MaxInt), AppendZeros(seed, maxReduced); got != want {
				t.Fatalf("AppendZeros(0x%08x, math.MaxInt) = 0x%08x, want 0x%08x", seed, got, want)
			}
		}
	})
}

func FuzzCRCAppendZerosAndCombine(f *testing.F) {
	f.Add(uint32(0), []byte("hello"), uint16(0), []byte("world"))
	f.Add(uint32(0xdeadbeef), []byte{1, 2, 3}, uint16(2048), []byte{4, 5, 6, 7})
	f.Add(uint32(0xffffffff), []byte(nil), uint16(3584), []byte(nil))

	ieeeTable := stdcrc32.MakeTable(stdcrc32.IEEE)
	zeros := make([]byte, 1<<16)

	f.Fuzz(func(t *testing.T, seed uint32, pre []byte, gap16 uint16, suf []byte) {
		gap := int(gap16)
		wantAppend := stdcrc32.Update(seed, ieeeTable, zeros[:gap])
		if got := AppendZeros(seed, gap); got != wantAppend {
			t.Fatalf("AppendZeros(0x%08x, %d) = 0x%08x, want 0x%08x", seed, gap, got, wantAppend)
		}

		crcPre := stdcrc32.ChecksumIEEE(pre)
		crcSuf := stdcrc32.ChecksumIEEE(suf)
		wantFull := stdcrc32.Update(stdcrc32.Update(crcPre, ieeeTable, zeros[:gap]), ieeeTable, suf)
		gotFull := Combine(AppendZeros(crcPre, gap), crcSuf, len(suf))
		if gotFull != wantFull {
			t.Fatalf("Combine(AppendZeros(pre=%d, gap=%d), suf=%d) = 0x%08x, want 0x%08x",
				len(pre), gap, len(suf), gotFull, wantFull)
		}
	})
}

var benchmarkCombineSink uint32

func BenchmarkCRCCombine(b *testing.B) {
	cases := []struct {
		name string
		len2 int
	}{
		{name: "64B", len2: 64},
		{name: "4KiB", len2: 4 << 10},
		{name: "4095B_multi_bit", len2: 4095},
		{name: "64KiB", len2: 64 << 10},
		{name: "16MiB", len2: 16 << 20},
		{name: "16MiB_plus_12345", len2: (16 << 20) + 12345},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var sum uint32 = 0x12345678
			const crc2 uint32 = 0x9abcdef0
			for i := 0; i < b.N; i++ {
				sum = Combine(sum, crc2, tc.len2)
			}
			benchmarkCombineSink = sum
		})
	}
}

func BenchmarkCRCAppendZeros(b *testing.B) {
	cases := []struct {
		name string
		n    int
	}{
		{name: "64B", n: 64},
		{name: "512B", n: 512},
		{name: "2KiB", n: 2 << 10},
		{name: "3.5KiB", n: 3584},
		{name: "2047B_multi_bit", n: 2047},
		{name: "64KiB", n: 64 << 10},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var sum uint32 = 0x12345678
			for i := 0; i < b.N; i++ {
				sum = AppendZeros(sum, tc.n)
			}
			benchmarkCombineSink = sum
		})
	}
}
