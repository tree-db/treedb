package typedcolumn

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"
)

var avoTestEdgeLengths = []int{0, 1, 2, 3, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129, 255, 256, 1023, 8192}

func packUint32BitPackedTest(values []uint32, bitWidth uint8) []byte {
	n := len(values)
	if n == 0 || bitWidth == 0 {
		return nil
	}
	out := make([]byte, (n*int(bitWidth)+7)/8)
	w := uint(bitWidth)
	var acc uint64
	var bitsInAcc uint
	pos := 0
	for _, v := range values {
		u := uint64(v)
		acc |= u << bitsInAcc
		bitsInAcc += w
		for bitsInAcc >= 8 {
			out[pos] = byte(acc)
			pos++
			acc >>= 8
			bitsInAcc -= 8
		}
	}
	if bitsInAcc > 0 {
		out[pos] = byte(acc)
	}
	return out
}

func TestAvoUnpackDeltaVarintsDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(17001))

	for _, rows := range avoTestEdgeLengths {
		// 1. All-1-byte exact stream (nraw == rows).
		deltas1 := make([]int64, rows)
		for i := range deltas1 {
			deltas1[i] = int64(rng.Intn(128) - 64)
		}
		raw1 := encodeTestDeltaVarints(deltas1)
		if len(raw1) != rows {
			t.Fatalf("all1b rows=%d len(raw)=%d", rows, len(raw1))
		}
		got := make([]int64, rows)
		want := make([]int64, rows)
		if err := unpackDeltaVarints(got, raw1, rows, false); err != nil {
			t.Fatalf("all1b rows=%d simd err: %v", rows, err)
		}
		if err := unpackDeltaVarintsGeneric(want, raw1, rows, false); err != nil {
			t.Fatalf("all1b rows=%d generic err: %v", rows, err)
		}
		if !slices.Equal(got, want) || !slices.Equal(got, deltas1) {
			t.Fatalf("all1b rows=%d mismatch", rows)
		}

		// Corrupt 1-byte stream at start, middle, and end.
		if rows > 0 {
			for _, badIdx := range []int{0, rows / 2, rows - 1} {
				corrupt := append([]byte(nil), raw1...)
				corrupt[badIdx] |= 0x80
				if err := unpackDeltaVarints(got, corrupt, rows, false); err == nil {
					t.Fatalf("all1b corrupt rows=%d badIdx=%d: want error", rows, badIdx)
				}
			}
		}

		// 2. All-2-byte stream (hits 0x5555 fast path).
		deltas2 := make([]int64, rows)
		for i := range deltas2 {
			if i%2 == 0 {
				deltas2[i] = int64(64 + rng.Intn(8128))
			} else {
				deltas2[i] = -int64(65 + rng.Intn(8128))
			}
		}
		raw2 := encodeTestDeltaVarints(deltas2)
		if err := unpackDeltaVarints(got, raw2, rows, false); err != nil {
			t.Fatalf("all2b rows=%d simd err: %v", rows, err)
		}
		if err := unpackDeltaVarintsGeneric(want, raw2, rows, false); err != nil {
			t.Fatalf("all2b rows=%d generic err: %v", rows, err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("all2b rows=%d mismatch", rows)
		}

		// 3. Mixed 1..10 byte stream including extremes & unaligned slice offsets.
		deltasMix := make([]int64, rows)
		for i := range deltasMix {
			switch rng.Intn(12) {
			case 0, 1, 2:
				deltasMix[i] = int64(rng.Intn(128) - 64) // 1B
			case 3, 4:
				deltasMix[i] = int64(rng.Intn(16384) - 8192) // 1-2B
			case 5:
				deltasMix[i] = int64(rng.Intn(1<<21) - (1 << 20)) // 3B
			case 6:
				deltasMix[i] = int64(rng.Intn(1<<28) - (1 << 27)) // 4B
			case 7:
				deltasMix[i] = (int64(rng.Uint64()) >> 29) - (1 << 34) // 5B
			case 8:
				deltasMix[i] = (int64(rng.Uint64()) >> 22) - (1 << 41) // 6B
			case 9:
				deltasMix[i] = (int64(rng.Uint64()) >> 15) - (1 << 48) // 7B
			case 10:
				deltasMix[i] = (int64(rng.Uint64()) >> 8) - (1 << 55) // 8B
			default:
				if i%3 == 0 {
					deltasMix[i] = math.MinInt64
				} else if i%3 == 1 {
					deltasMix[i] = math.MaxInt64
				} else {
					deltasMix[i] = int64(rng.Uint64()) // 9-10B
				}
			}
		}
		rawMix := encodeTestDeltaVarints(deltasMix)
		// Test with unaligned raw slice (leading sentinel byte) and unaligned dst slice.
		rawPadded := append([]byte{0xFF}, rawMix...)
		outPadded := make([]int64, rows+2)
		outPadded[0] = 0x123456789ABCDEF
		outPadded[rows+1] = 0x76543210FEDCBA9
		if err := unpackDeltaVarints(outPadded[1:1+rows], rawPadded[1:], rows, true); err != nil {
			t.Fatalf("mix rows=%d simd err: %v", rows, err)
		}
		if err := unpackDeltaVarintsGeneric(want, rawMix, rows, true); err != nil {
			t.Fatalf("mix rows=%d generic err: %v", rows, err)
		}
		if !slices.Equal(outPadded[1:1+rows], want) {
			t.Fatalf("mix rows=%d mismatch", rows)
		}
		if outPadded[0] != 0x123456789ABCDEF || outPadded[rows+1] != 0x76543210FEDCBA9 {
			t.Fatalf("mix rows=%d sentinel overwritten!", rows)
		}
	}

	// Exhaustive 256-mask coverage: construct a stream hitting every possible 8-bit continuation mask.
	t.Run("exhaustive_256_masks", func(t *testing.T) {
		var deltas []int64
		for m := 0; m < 256; m++ {
			// Emit varints whose lengths follow the 0-bit pattern of m.
			run := 0
			for bit := 0; bit < 8; bit++ {
				if (m & (1 << uint(bit))) != 0 {
					run++
				} else {
					// Emit a (run+1)-byte varint.
					var u uint64
					if run == 0 {
						u = uint64((m + bit) & 0x7f)
					} else {
						u = (uint64(1) << uint(7*run)) | uint64(m^bit)
					}
					deltas = append(deltas, unzigzag(u))
					run = 0
				}
			}
			if run > 0 {
				u := (uint64(1) << uint(7*run)) | uint64(m)
				deltas = append(deltas, unzigzag(u))
			}
		}
		raw := encodeTestDeltaVarints(deltas)
		got := make([]int64, len(deltas))
		want := make([]int64, len(deltas))
		if err := unpackDeltaVarints(got, raw, len(deltas), false); err != nil {
			t.Fatalf("simd err: %v", err)
		}
		if err := unpackDeltaVarintsGeneric(want, raw, len(deltas), false); err != nil {
			t.Fatalf("generic err: %v", err)
		}
		if !slices.Equal(got, want) || !slices.Equal(got, deltas) {
			t.Fatalf("256-mask mismatch")
		}
	})
}

func TestAvoUnpackUint32CodesAndSelectionDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(17002))

	for _, width := range []byte{1, 2, 4} {
		for _, n := range avoTestEdgeLengths {
			data := make([]byte, n*int(width)+3) // +3 for unaligned offset testing
			raw := data[1 : 1+n*int(width)]
			var maxVal uint32
			switch width {
			case 1:
				for i := 0; i < n; i++ {
					v := uint8(rng.Intn(200))
					if i == n-1 && n > 0 {
						v = 255
					}
					raw[i] = v
					if uint32(v) > maxVal {
						maxVal = uint32(v)
					}
				}
			case 2:
				for i := 0; i < n; i++ {
					v := uint16(rng.Intn(50000))
					if i == n-1 && n > 0 {
						v = 65535
					}
					binary.LittleEndian.PutUint16(raw[i*2:], v)
					if uint32(v) > maxVal {
						maxVal = uint32(v)
					}
				}
			case 4:
				for i := 0; i < n; i++ {
					v := rng.Uint32() & 0x0FFFFFFF
					if i == n-1 && n > 0 {
						v = 0xFFFFFFFF
					}
					binary.LittleEndian.PutUint32(raw[i*4:], v)
					if v > maxVal {
						maxVal = v
					}
				}
			}

			gotDst := make([]uint32, n)
			wantDst := make([]uint32, n)
			gotMax := unpackUint32Codes(gotDst, raw, width)
			wantMax := unpackUint32CodesGeneric(wantDst, raw, width)
			if gotMax != wantMax || gotMax != maxVal || !slices.Equal(gotDst, wantDst) {
				t.Fatalf("unpackUint32Codes width=%d n=%d gotMax=%d wantMax=%d", width, n, gotMax, wantMax)
			}

			target := uint32(0)
			if n > 0 {
				target = wantDst[n/2]
			}
			gotCnt, gotCntMax := countEqUintValidated(raw, width, n, target)
			wantCnt, wantCntMax := countEqUintValidatedGeneric(raw, width, n, target)
			if gotCnt != wantCnt || gotCntMax != wantCntMax {
				t.Fatalf("countEqUintValidated width=%d n=%d got=(%d,%d) want=(%d,%d)",
					width, n, gotCnt, gotCntMax, wantCnt, wantCntMax)
			}

			words := (n + 63) / 64
			gotMask := make([]uint64, words)
			wantMask := make([]uint64, words)
			for i := range gotMask {
				gotMask[i] = ^uint64(0)
			}
			gotFCnt, gotFMax := filterEqUintMaskValidated(raw, width, n, target, gotMask)
			wantFCnt, wantFMax := filterEqUintMaskValidatedGeneric(raw, width, n, target, wantMask)
			if gotFCnt != wantFCnt || gotFMax != wantFMax || !slices.Equal(gotMask, wantMask) {
				t.Fatalf("filterEqUintMaskValidated width=%d n=%d got=(%d,%d) want=(%d,%d)",
					width, n, gotFCnt, gotFMax, wantFCnt, wantFMax)
			}
		}
	}

	// End-to-end GranuleBuilder -> DecodeUint32CodesInto / CountUint32Code / SelectUint32Code
	// including out-of-cardinality corruption fail-closed checks across widths 1, 2, 4.
	for _, tc := range []struct {
		name        string
		cardinality uint32
		maxCode     uint32
	}{
		{"width1_low_card", 120, 119},
		{"width1_full_card", 256, 255},
		{"width2_low_card", 4096, 4095},
		{"width2_full_card", 65536, 65535},
		{"width4_high_card", 200000, 199999},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const rows = 513
			codes := make([]uint32, rows)
			for i := range codes {
				codes[i] = uint32(rng.Intn(int(tc.maxCode + 1)))
			}
			codes[rows-1] = tc.maxCode
			b := NewGranuleBuilder(Config{Encoding: EncodingLowCardinalityUint32, Compression: CompressionNone})
			g, err := b.BuildUint32Codes(codes, tc.cardinality)
			if err != nil {
				t.Fatalf("BuildUint32Codes: %v", err)
			}
			var r GranuleReader
			got, err := r.DecodeUint32CodesInto(nil, g)
			if err != nil {
				t.Fatalf("DecodeUint32CodesInto: %v", err)
			}
			if !slices.Equal(got, codes) {
				t.Fatalf("DecodeUint32CodesInto mismatch")
			}

			selAll, err := NewAllRowSelection(rows)
			if err != nil {
				t.Fatalf("NewAllRowSelection: %v", err)
			}
			target := codes[17]
			wantCount := 0
			for _, c := range codes {
				if c == target {
					wantCount++
				}
			}
			gotCount, err := r.CountUint32Code(g, selAll, target)
			if err != nil || gotCount != wantCount {
				t.Fatalf("CountUint32Code=(%d,%v) want (%d,nil)", gotCount, err, wantCount)
			}
			var scratch Uint32CodeSelectionScratch
			sel, err := r.SelectUint32Code(g, selAll, target, &scratch)
			if err != nil || sel.Count() != wantCount {
				t.Fatalf("SelectUint32Code=(%d,%v) want (%d,nil)", sel.Count(), err, wantCount)
			}

			// Corrupt last element to cardinality (out of range) for sub-max cardinalities.
			if tc.cardinality < 256 || (tc.cardinality > 256 && tc.cardinality < 65536) || tc.cardinality > 65536 {
				bad := cloneTypedColumnGranule(g)
				hdr, err := parseUint32CodesHeader(bad.Payload, rows)
				if err != nil {
					t.Fatalf("parseUint32CodesHeader: %v", err)
				}
				switch hdr.width {
				case 1:
					hdr.data[rows-1] = byte(tc.cardinality)
				case 2:
					binary.LittleEndian.PutUint16(hdr.data[(rows-1)*2:], uint16(tc.cardinality))
				case 4:
					binary.LittleEndian.PutUint32(hdr.data[(rows-1)*4:], tc.cardinality)
				}
				if _, err := r.DecodeUint32CodesInto(nil, bad); err == nil {
					t.Fatalf("DecodeUint32CodesInto corrupt: want error")
				}
				if _, err := r.CountUint32Code(bad, selAll, target); err == nil {
					t.Fatalf("CountUint32Code corrupt: want error")
				}
				if _, err := r.SelectUint32Code(bad, selAll, target, &scratch); err == nil {
					t.Fatalf("SelectUint32Code corrupt: want error")
				}
			}
		})
	}
}

func TestAvoBitPackedByteLen(t *testing.T) {
	// Verify exact match against big-enough uint64 formula for small sizes and all bit widths 0..64.
	for bw := uint8(0); bw <= 64; bw++ {
		for _, n := range []int{-1, 0, 1, 2, 3, 7, 8, 9, 15, 16, 17, 127, 128, 129, 8192} {
			got := bitPackedByteLen(n, bw)
			var want uint64
			if n > 0 && bw > 0 {
				want = (uint64(n)*uint64(bw) + 7) / 8
			}
			if got != want {
				t.Fatalf("bitPackedByteLen(%d, %d) = %d, want %d", n, bw, got, want)
			}
		}
	}
	// Verify 32-bit int-overflowing inputs (where n*int(bitWidth) would overflow signed int32).
	largeCases := []struct {
		n    int
		bw   uint8
		want uint64
	}{
		{1 << 28, 32, 1 << 30},
		{(1 << 28) + 1, 32, (1 << 30) + 4},
		{(1 << 28) + 3, 21, (uint64((1<<28)+3)*21 + 7) / 8},
		{1 << 29, 64, 1 << 32},
		{(1 << 30) + 7, 13, (uint64((1<<30)+7)*13 + 7) / 8},
	}
	for _, tc := range largeCases {
		if got := bitPackedByteLen(tc.n, tc.bw); got != tc.want {
			t.Fatalf("bitPackedByteLen(%d, %d) = %d, want %d", tc.n, tc.bw, got, tc.want)
		}
	}
}

func TestAvoBitPackUnpackDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(17003))

	// 1. UnpackBitPackedUint32 across ALL bitWidths 0..32 and edge lengths.
	for bw := uint8(0); bw <= 32; bw++ {
		var mask uint32
		switch bw {
		case 0:
			mask = 0
		case 32:
			mask = math.MaxUint32
		default:
			mask = (uint32(1) << bw) - 1
		}
		for _, n := range []int{0, 1, 2, 3, 7, 8, 9, 15, 16, 17, 31, 32, 33, 64, 128, 257} {
			vals := make([]uint32, n)
			for i := range vals {
				switch i % 5 {
				case 0:
					vals[i] = 0
				case 1:
					vals[i] = mask
				default:
					vals[i] = rng.Uint32() & mask
				}
			}
			packed := packUint32BitPackedTest(vals, bw)
			// Test unaligned source slice.
			padded := append([]byte{0xAA}, packed...)
			got := make([]uint32, n)
			want := make([]uint32, n)
			if err := UnpackBitPackedUint32(got, padded[1:], bw); err != nil {
				t.Fatalf("UnpackBitPackedUint32 bw=%d n=%d err: %v", bw, n, err)
			}
			if bw > 0 && n > 0 {
				unpackBitPackedUint32Generic(want, packed, bw)
			}
			if !slices.Equal(got, vals) || !slices.Equal(got, want) {
				t.Fatalf("UnpackBitPackedUint32 bw=%d n=%d mismatch", bw, n)
			}
		}
	}

	// Non-zero padding and length mismatch fail-closed for UnpackBitPackedUint32.
	p3 := packUint32BitPackedTest([]uint32{1, 2, 3}, 3) // 9 bits -> 2 bytes, 7 pad bits
	p3[len(p3)-1] |= 0x80
	if err := UnpackBitPackedUint32(make([]uint32, 3), p3, 3); err == nil {
		t.Fatalf("UnpackBitPackedUint32 non-zero padding: want error")
	}
	if err := UnpackBitPackedUint32(make([]uint32, 3), p3[:1], 3); err == nil {
		t.Fatalf("UnpackBitPackedUint32 truncated: want error")
	}
	if err := UnpackBitPackedUint32(make([]uint32, 3), nil, 33); err == nil {
		t.Fatalf("UnpackBitPackedUint32 bw=33: want error")
	}

	// 2. UnpackBitPackedInt64 / unpackDeltaBitpackValues across ALL bitWidths 0..64 and edge lengths.
	bases := []int64{0, -17, math.MinInt64, math.MaxInt64 - 5}
	for bw := uint8(0); bw <= 64; bw++ {
		var mask uint64
		switch bw {
		case 0:
			mask = 0
		case 64:
			mask = math.MaxUint64
		default:
			mask = (uint64(1) << bw) - 1
		}
		base := bases[int(bw)%len(bases)]
		for _, n := range []int{0, 1, 7, 8, 9, 15, 16, 17, 31, 32, 63, 64, 127, 128} {
			deltas := make([]int64, n)
			for i := range deltas {
				var off uint64
				switch i % 4 {
				case 0:
					off = 0
				case 1:
					off = mask
				default:
					off = rng.Uint64() & mask
				}
				deltas[i] = base + int64(off)
			}
			var payload []byte
			if bw > 0 && n > 0 {
				payload = make([]byte, (n*int(bw)+7)/8)
				packDeltaBitpackBlock(payload, deltas, base, bw)
			}
			padded := append([]byte{0x55}, payload...)
			got := make([]int64, n)
			want := make([]int64, n)
			if err := UnpackBitPackedInt64(got, padded[1:], bw, base); err != nil {
				t.Fatalf("UnpackBitPackedInt64 bw=%d n=%d err: %v", bw, n, err)
			}
			if bw > 0 && n > 0 {
				unpackDeltaBitpackValuesGeneric(want, payload, n, bw, base)
			} else {
				for i := range want {
					want[i] = base
				}
			}
			if !slices.Equal(got, deltas) || !slices.Equal(got, want) {
				t.Fatalf("UnpackBitPackedInt64 bw=%d n=%d mismatch", bw, n)
			}
		}
	}
}

func TestAvoFilterInt64RangeMaskDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(17004))

	bounds := [][2]int64{
		{0, 0},
		{-100, 100},
		{math.MinInt64, math.MaxInt64},
		{math.MinInt64, math.MinInt64 + 10},
		{math.MaxInt64 - 10, math.MaxInt64},
		{100, -100}, // empty range
		{-(1 << 40), 1 << 40},
	}

	for _, n := range avoTestEdgeLengths {
		srcPadded := make([]int64, n+2)
		src := srcPadded[1 : 1+n]
		for i := range src {
			switch i % 9 {
			case 0:
				src[i] = math.MinInt64
			case 1:
				src[i] = math.MaxInt64
			case 2:
				src[i] = 0
			case 3:
				src[i] = -100
			case 4:
				src[i] = 100
			default:
				src[i] = int64(rng.Intn(400) - 200)
			}
		}
		words := (n + 63) / 64
		for _, b := range bounds {
			gotMask := make([]uint64, words)
			wantMask := make([]uint64, words)
			for i := range gotMask {
				gotMask[i] = ^uint64(0)
			}
			gotCnt := FilterInt64RangeMask(src, b[0], b[1], gotMask)
			wantCnt := 0
			if b[0] <= b[1] {
				wantCnt = filterInt64RangeMaskGeneric(src, b[0], b[1], wantMask)
			}
			if gotCnt != wantCnt || !slices.Equal(gotMask, wantMask) {
				t.Fatalf("FilterInt64RangeMask n=%d [%d,%d] gotCnt=%d wantCnt=%d",
					n, b[0], b[1], gotCnt, wantCnt)
			}
			// Verify unused tail bits in final word are strictly 0.
			if rem := n % 64; rem != 0 && words > 0 {
				validMask := (uint64(1) << uint(rem)) - 1
				if gotMask[words-1]&^validMask != 0 {
					t.Fatalf("FilterInt64RangeMask n=%d stray high bits: 0x%x", n, gotMask[words-1])
				}
			}
		}
	}
}

// ============================================================================
// Paired A/B Microbenchmarks (AVX2 SIMD vs Pure-Go Scalar)
// ============================================================================

func BenchmarkAvoUnpackDeltaVarints(b *testing.B) {
	const rows = 8192
	makeStream := func(kind string) []byte {
		rng := rand.New(rand.NewSource(17101))
		deltas := make([]int64, rows)
		switch kind {
		case "All1Byte":
			for i := range deltas {
				deltas[i] = int64(rng.Intn(10))
			}
		case "Runs2Byte":
			for i := range deltas {
				deltas[i] = int64(200 + rng.Intn(4000))
			}
		case "Mixed1And2Byte":
			for i := range deltas {
				if rng.Intn(10) < 7 {
					deltas[i] = int64(rng.Intn(60) - 30)
				} else {
					deltas[i] = int64(rng.Intn(8000) - 4000)
				}
			}
		case "Mixed1To5Byte":
			for i := range deltas {
				switch rng.Intn(5) {
				case 0, 1:
					deltas[i] = int64(rng.Intn(100) - 50)
				case 2:
					deltas[i] = int64(rng.Intn(12000) - 6000)
				case 3:
					deltas[i] = int64(rng.Intn(1_000_000) - 500_000)
				default:
					deltas[i] = int64(rng.Intn(1<<30) - (1 << 29))
				}
			}
		}
		return encodeTestDeltaVarints(deltas)
	}

	for _, kind := range []string{"All1Byte", "Runs2Byte", "Mixed1And2Byte", "Mixed1To5Byte"} {
		raw := makeStream(kind)
		out := make([]int64, rows)
		b.Run(kind+"/SIMD", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(rows * 8))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := unpackDeltaVarints(out, raw, rows, false); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(kind+"/Scalar", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(rows * 8))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := unpackDeltaVarintsGeneric(out, raw, rows, false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkAvoDecodeUint32Codes(b *testing.B) {
	const rows = 8192
	rng := rand.New(rand.NewSource(17102))
	for _, width := range []byte{1, 2, 4} {
		raw := make([]byte, rows*int(width))
		for i := range raw {
			raw[i] = byte(rng.Intn(200))
		}
		dst := make([]uint32, rows)
		name := fmt.Sprintf("Width%d", width)
		b.Run(name+"/SIMD", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(rows * 4))
			b.ResetTimer()
			var sink uint32
			for i := 0; i < b.N; i++ {
				sink += unpackUint32Codes(dst, raw, width)
			}
			typedColumnCodecBenchmarkSink += uint64(sink)
		})
		b.Run(name+"/Scalar", func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(rows * 4))
			b.ResetTimer()
			var sink uint32
			for i := 0; i < b.N; i++ {
				sink += unpackUint32CodesGeneric(dst, raw, width)
			}
			typedColumnCodecBenchmarkSink += uint64(sink)
		})
	}
}

func BenchmarkAvoCodeSelectionFilter(b *testing.B) {
	const rows = 8192
	rng := rand.New(rand.NewSource(17103))
	mask := make([]uint64, (rows+63)/64)
	for _, width := range []byte{1, 2, 4} {
		raw := make([]byte, rows*int(width))
		for i := range raw {
			raw[i] = byte(rng.Intn(120))
		}
		target := uint32(42)
		b.Run(fmt.Sprintf("CountEqW%d/SIMD", width), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			b.ResetTimer()
			var sink int
			for i := 0; i < b.N; i++ {
				c, m := countEqUintValidated(raw, width, rows, target)
				sink += c + int(m)
			}
			typedColumnCodecBenchmarkSink += uint64(sink)
		})
		b.Run(fmt.Sprintf("CountEqW%d/Scalar", width), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			b.ResetTimer()
			var sink int
			for i := 0; i < b.N; i++ {
				c, m := countEqUintValidatedGeneric(raw, width, rows, target)
				sink += c + int(m)
			}
			typedColumnCodecBenchmarkSink += uint64(sink)
		})
		b.Run(fmt.Sprintf("FilterMaskW%d/SIMD", width), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			b.ResetTimer()
			var sink int
			for i := 0; i < b.N; i++ {
				c, m := filterEqUintMaskValidated(raw, width, rows, target, mask)
				sink += c + int(m)
			}
			typedColumnCodecBenchmarkSink += uint64(sink)
		})
		b.Run(fmt.Sprintf("FilterMaskW%d/Scalar", width), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			b.ResetTimer()
			var sink int
			for i := 0; i < b.N; i++ {
				c, m := filterEqUintMaskValidatedGeneric(raw, width, rows, target, mask)
				sink += c + int(m)
			}
			typedColumnCodecBenchmarkSink += uint64(sink)
		})
	}
}

func BenchmarkAvoUnpackDeltaBitpack(b *testing.B) {
	const n = 128 // standard delta_bitpack block size
	rng := rand.New(rand.NewSource(17104))
	dst := make([]int64, n)
	for _, bw := range []uint8{5, 8, 12, 16, 20, 24, 32, 64} {
		var mask uint64
		if bw == 64 {
			mask = math.MaxUint64
		} else {
			mask = (uint64(1) << bw) - 1
		}
		deltas := make([]int64, n)
		for i := range deltas {
			deltas[i] = 1000 + int64(rng.Uint64()&mask)
		}
		payload := make([]byte, (n*int(bw)+7)/8)
		packDeltaBitpackBlock(payload, deltas, 1000, bw)
		b.Run(fmt.Sprintf("W%d/SIMD", bw), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(n * 8))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				unpackDeltaBitpackValues(dst, payload, n, bw, 1000)
			}
		})
		b.Run(fmt.Sprintf("W%d/Scalar", bw), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(n * 8))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				unpackDeltaBitpackValuesGeneric(dst, payload, n, bw, 1000)
			}
		})
	}
}

func BenchmarkAvoUnpackBitPackedUint32(b *testing.B) {
	const n = 8192
	rng := rand.New(rand.NewSource(17105))
	dst := make([]uint32, n)
	for _, bw := range []uint8{10, 12, 16, 20, 21} {
		mask := (uint32(1) << bw) - 1
		vals := make([]uint32, n)
		for i := range vals {
			vals[i] = rng.Uint32() & mask
		}
		payload := packUint32BitPackedTest(vals, bw)
		b.Run(fmt.Sprintf("W%d/SIMD", bw), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(n * 4))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				unpackBitPackedUint32(dst, payload, bw)
			}
		})
		b.Run(fmt.Sprintf("W%d/Scalar", bw), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(n * 4))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				unpackBitPackedUint32Generic(dst, payload, bw)
			}
		})
	}
}

func BenchmarkAvoFilterInt64RangeMask(b *testing.B) {
	const n = 8192
	rng := rand.New(rand.NewSource(17106))
	src := make([]int64, n)
	for i := range src {
		src[i] = int64(rng.Intn(10000))
	}
	dst := make([]uint64, (n+63)/64)
	b.Run("SIMD", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(n * 8))
		b.ResetTimer()
		var sink int
		for i := 0; i < b.N; i++ {
			sink += filterInt64RangeMask(src, 2000, 5000, dst)
		}
		typedColumnCodecBenchmarkSink += uint64(sink)
	})
	b.Run("Scalar", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(n * 8))
		b.ResetTimer()
		var sink int
		for i := 0; i < b.N; i++ {
			sink += filterInt64RangeMaskGeneric(src, 2000, 5000, dst)
		}
		typedColumnCodecBenchmarkSink += uint64(sink)
	})
}
