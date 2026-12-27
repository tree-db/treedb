package pco

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand"
	"testing"
)

func decodeHeaderMode(t *testing.T, src []byte) Mode {
	t.Helper()
	if len(src) < 2 {
		t.Fatalf("encoded payload too short: %d", len(src))
	}
	return Mode((src[1] >> 3) & 0x07)
}

func makeManualALPPayload(dtype DType, rows int, e, f, bw uint8, minVal int64, packed []byte, packedLenOverride *uint64, patchCount uint64, patches []byte) []byte {
	dst := appendHeader(nil, dtype, ModeALP, rows)
	dst = append(dst, e, f, bw)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(minVal))
	plen := uint64(len(packed))
	if packedLenOverride != nil {
		plen = *packedLenOverride
	}
	dst = binary.AppendUvarint(dst, plen)
	dst = append(dst, packed...)
	dst = binary.AppendUvarint(dst, patchCount)
	dst = append(dst, patches...)
	return dst
}

func TestALP_EmptyRowsUsesClassic(t *testing.T) {
	var sc Scratch
	if _, ok := tryCompressALP64(nil, nil, &sc); ok {
		t.Fatal("tryCompressALP64 must return ok=false for empty slice")
	}
	if _, ok := tryCompressALP32(nil, nil, &sc); ok {
		t.Fatal("tryCompressALP32 must return ok=false for empty slice")
	}

	enc64, err := CompressFloat64(nil, nil, &sc)
	if err != nil {
		t.Fatalf("CompressFloat64(nil): %v", err)
	}
	if got := decodeHeaderMode(t, enc64); got != ModeClassic {
		t.Fatalf("empty f64 mode=%d want=%d", got, ModeClassic)
	}
	out64, err := DecompressFloat64(nil, enc64, 0, &sc)
	if err != nil || len(out64) != 0 {
		t.Fatalf("DecompressFloat64(empty): len=%d err=%v", len(out64), err)
	}

	enc32, err := CompressFloat32(nil, nil, &sc)
	if err != nil {
		t.Fatalf("CompressFloat32(nil): %v", err)
	}
	if got := decodeHeaderMode(t, enc32); got != ModeClassic {
		t.Fatalf("empty f32 mode=%d want=%d", got, ModeClassic)
	}
	out32, err := DecompressFloat32(nil, enc32, 0, &sc)
	if err != nil || len(out32) != 0 {
		t.Fatalf("DecompressFloat32(empty): len=%d err=%v", len(out32), err)
	}
}

func TestALP_ExactIEEE754SpecialsAndSubnormals(t *testing.T) {
	const n = 256
	rng := rand.New(rand.NewSource(1604))
	vals64 := make([]float64, n)
	for i := range vals64 {
		vals64[i] = float64(rng.Intn(50000)) / 100.0
	}
	// Inject <= 10% special values covering -0.0, +0.0, NaN payloads, +-Inf, subnormals.
	specials64 := []float64{
		math.Copysign(0, -1),
		0.0,
		math.Inf(-1),
		math.Inf(1),
		math.Float64frombits(0x7FF8000000000001),
		math.Float64frombits(0x7FF0000000000001),
		math.Float64frombits(0xFFF80000CAFEBABE),
		math.Float64frombits(0xFFFFFFFFFFFFFFFF),
		-math.SmallestNonzeroFloat64,
		math.SmallestNonzeroFloat64,
	}
	for i, sp := range specials64 {
		vals64[i] = sp
	}
	// Also test patch at very last row.
	vals64[n-1] = math.Copysign(0, -1)

	var sc Scratch
	enc64, err := CompressFloat64(nil, vals64, &sc)
	if err != nil {
		t.Fatalf("CompressFloat64: %v", err)
	}
	if got := decodeHeaderMode(t, enc64); got != ModeALP {
		t.Fatalf("f64 mode=%d want=%d (ModeALP)", got, ModeALP)
	}
	got64, err := DecompressFloat64(nil, enc64, n, &sc)
	if err != nil {
		t.Fatalf("DecompressFloat64: %v", err)
	}
	for i := range vals64 {
		if math.Float64bits(got64[i]) != math.Float64bits(vals64[i]) {
			t.Fatalf("f64[%d] bits=%016x want=%016x", i, math.Float64bits(got64[i]), math.Float64bits(vals64[i]))
		}
	}

	// Float32 equivalent.
	vals32 := make([]float32, n)
	for i := range vals32 {
		vals32[i] = float32(rng.Intn(50000)) / 100.0
	}
	specials32 := []float32{
		float32(math.Copysign(0, -1)),
		0.0,
		float32(math.Inf(-1)),
		float32(math.Inf(1)),
		math.Float32frombits(0x7FC00001),
		math.Float32frombits(0x7F800001),
		math.Float32frombits(0xFFC01234),
		math.Float32frombits(0xFFFFFFFF),
		-math.SmallestNonzeroFloat32,
		math.SmallestNonzeroFloat32,
	}
	for i, sp := range specials32 {
		vals32[i] = sp
	}
	vals32[n-1] = float32(math.Copysign(0, -1))

	enc32, err := CompressFloat32(nil, vals32, &sc)
	if err != nil {
		t.Fatalf("CompressFloat32: %v", err)
	}
	if got := decodeHeaderMode(t, enc32); got != ModeALP {
		t.Fatalf("f32 mode=%d want=%d (ModeALP)", got, ModeALP)
	}
	got32, err := DecompressFloat32(nil, enc32, n, &sc)
	if err != nil {
		t.Fatalf("DecompressFloat32: %v", err)
	}
	for i := range vals32 {
		if math.Float32bits(got32[i]) != math.Float32bits(vals32[i]) {
			t.Fatalf("f32[%d] bits=%08x want=%08x", i, math.Float32bits(got32[i]), math.Float32bits(vals32[i]))
		}
	}
}

func TestALP_BailoutCasesAndModeSelection(t *testing.T) {
	const n = 4096
	rng := rand.New(rand.NewSource(42))
	var sc Scratch

	// 1. 100% exceptions (all NaN/Inf).
	allNaN64 := make([]float64, n)
	for i := range allNaN64 {
		allNaN64[i] = math.Float64frombits(0x7FF8000000000000 | uint64(i))
	}
	if _, ok := tryCompressALP64(nil, allNaN64, &sc); ok {
		t.Fatal("expected ok=false for all-NaN f64")
	}

	allNaN32 := make([]float32, n)
	for i := range allNaN32 {
		allNaN32[i] = math.Float32frombits(0x7FC00000 | uint32(i))
	}
	if _, ok := tryCompressALP32(nil, allNaN32, &sc); ok {
		t.Fatal("expected ok=false for all-NaN f32")
	}

	// 2. All -0.0 (100% exceptions because alpDecode(0) == +0.0).
	allNegZero64 := make([]float64, n)
	for i := range allNegZero64 {
		allNegZero64[i] = math.Copysign(0, -1)
	}
	if _, ok := tryCompressALP64(nil, allNegZero64, &sc); ok {
		t.Fatal("expected ok=false for all -0.0 f64")
	}

	// 3. Real doubles (100% exceptions) bail out to ModeClassic.
	realDoubles := make([]float64, n)
	for i := range realDoubles {
		realDoubles[i] = math.Sin(float64(i)*0.123456789) * math.Exp(float64(i%10)*0.1)
	}
	if _, ok := tryCompressALP64(nil, realDoubles, &sc); ok {
		t.Fatal("expected ok=false for real doubles")
	}
	encReal, err := CompressFloat64(nil, realDoubles, &sc)
	if err != nil {
		t.Fatalf("CompressFloat64(realDoubles): %v", err)
	}
	if got := decodeHeaderMode(t, encReal); got != ModeClassic {
		t.Fatalf("real doubles mode=%d want=%d (ModeClassic)", got, ModeClassic)
	}

	// 4. Widened float32 keeps ModeFloatQuant.
	widened := make([]float64, n)
	for i := range widened {
		widened[i] = float64(float32(rng.NormFloat64() * 100.0))
	}
	encWidened, err := CompressFloat64(nil, widened, &sc)
	if err != nil {
		t.Fatalf("CompressFloat64(widened): %v", err)
	}
	if got := decodeHeaderMode(t, encWidened); got != ModeFloatQuant {
		t.Fatalf("widened f32 mode=%d want=%d (ModeFloatQuant)", got, ModeFloatQuant)
	}

	// 5. >10% exceptions (15% random doubles) bails out.
	tooManyExc := make([]float64, n)
	for i := range tooManyExc {
		if i%20 < 3 {
			tooManyExc[i] = math.Pi * float64(i+1)
		} else {
			tooManyExc[i] = 42.5
		}
	}
	if _, ok := tryCompressALP64(nil, tooManyExc, &sc); ok {
		t.Fatal("expected ok=false when exception rate is 15% (>10%)")
	}

	// 5b. >10% finite unencodable exceptions (1e30 > alpMaxInt64) bails out regardless of (e, f).
	tooManyHuge := make([]float64, n)
	for i := range tooManyHuge {
		if i%7 == 0 {
			tooManyHuge[i] = 1e30 + float64(i)
		} else {
			tooManyHuge[i] = 42.5
		}
	}
	if _, ok := tryCompressALP64(nil, tooManyHuge, &sc); ok {
		t.Fatal("expected ok=false when finite unencodable exception rate is ~14% (>10%)")
	}

	// 5b2. NaNs are excluded from sampling, so 85% constant + 15% NaN still compresses cleanly and round-trips bit-exact.
	mixedNaN := make([]float64, n)
	for i := range mixedNaN {
		if i%7 == 0 {
			mixedNaN[i] = math.Float64frombits(0x7FF8000000000000 | uint64(i+1))
		} else {
			mixedNaN[i] = 42.5
		}
	}
	encMixedNaN, err := CompressFloat64(nil, mixedNaN, &sc)
	if err != nil {
		t.Fatalf("CompressFloat64(mixedNaN): %v", err)
	}
	gotMixedNaN, err := DecompressFloat64(nil, encMixedNaN, n, &sc)
	if err != nil {
		t.Fatalf("DecompressFloat64(mixedNaN): %v", err)
	}
	for i := range mixedNaN {
		if math.Float64bits(gotMixedNaN[i]) != math.Float64bits(mixedNaN[i]) {
			t.Fatalf("mixedNaN[%d] bits=%016x want=%016x", i, math.Float64bits(gotMixedNaN[i]), math.Float64bits(mixedNaN[i]))
		}
	}

	// 5c. cents*0.01 (14.5% 1-ULP mismatch vs cents/100.0) must NOT hijack ModeFloatMult with bloated bw=61.
	mul001 := make([]float64, n)
	for i := range mul001 {
		mul001[i] = float64(rng.Intn(50000)) * 0.01
	}
	encMul001, err := CompressFloat64(nil, mul001, &sc)
	if err != nil {
		t.Fatalf("CompressFloat64(mul001): %v", err)
	}
	if got := decodeHeaderMode(t, encMul001); got != ModeFloatMult {
		t.Fatalf("mul001 mode=%d want=%d (ModeFloatMult)", got, ModeFloatMult)
	}

	// 6. Decimal prices select ModeALP and beat legacy FloatMult/Classic by >= 2x.
	prices := make([]float64, n)
	for i := range prices {
		prices[i] = float64(rng.Intn(50000)) / 100.0
	}
	encALP, err := CompressFloat64(nil, prices, &sc)
	if err != nil {
		t.Fatalf("CompressFloat64(prices): %v", err)
	}
	if got := decodeHeaderMode(t, encALP); got != ModeALP {
		t.Fatalf("prices mode=%d want=%d (ModeALP)", got, ModeALP)
	}
	gotPrices, err := DecompressFloat64(nil, encALP, n, &sc)
	if err != nil {
		t.Fatalf("DecompressFloat64(prices): %v", err)
	}
	for i := range prices {
		if math.Float64bits(gotPrices[i]) != math.Float64bits(prices[i]) {
			t.Fatalf("prices[%d] mismatch", i)
		}
	}
	rawBytes := n * 8
	if len(encALP)*2 >= rawBytes {
		t.Fatalf("expected ALP prices (%d B) to be >2x smaller than raw (%d B)", len(encALP), rawBytes)
	}

	// 7. Skewed heavy hitters (95% constant, 5% random doubles) select ModeALP.
	// Use RNG (not periodic i%20==0 which aliases power-of-2 stride 4096/256=16 to 20%).
	skewed := make([]float64, n)
	for i := range skewed {
		if rng.Intn(100) < 5 {
			skewed[i] = math.Sqrt(float64(i) + 1.23456789)
		} else {
			skewed[i] = 19.99
		}
	}
	encSkew, err := CompressFloat64(nil, skewed, &sc)
	if err != nil {
		t.Fatalf("CompressFloat64(skewed): %v", err)
	}
	if got := decodeHeaderMode(t, encSkew); got != ModeALP {
		t.Fatalf("skewed mode=%d want=%d (ModeALP)", got, ModeALP)
	}
	gotSkew, err := DecompressFloat64(nil, encSkew, n, &sc)
	if err != nil {
		t.Fatalf("DecompressFloat64(skewed): %v", err)
	}
	for i := range skewed {
		if math.Float64bits(gotSkew[i]) != math.Float64bits(skewed[i]) {
			t.Fatalf("skewed[%d] mismatch", i)
		}
	}
	if float64(len(encSkew))/float64(n) > 1.5 {
		t.Fatalf("expected skewed ALP <= 1.5 B/row, got %.2f B/row", float64(len(encSkew))/float64(n))
	}
}

func TestALP_NonEmptyCallerDstAndSizeGuard(t *testing.T) {
	prefix := []byte("PREFIX_SENTINEL_1234567890")
	var sc Scratch

	// Winning case preserves prefix and appends valid payload.
	prices := make([]float64, 512)
	for i := range prices {
		prices[i] = float64(i) / 100.0
	}
	dst := append([]byte(nil), prefix...)
	out, ok := tryCompressALP64(dst, prices, &sc)
	if !ok {
		t.Fatal("expected ALP to succeed on decimal prices with non-empty dst")
	}
	if !bytes.HasPrefix(out, prefix) {
		t.Fatal("caller dst prefix corrupted on success")
	}
	delta := len(out) - len(prefix)
	if delta >= len(prices)*8 {
		t.Fatalf("ALP delta %d did not beat rawLimit %d", delta, len(prices)*8)
	}
	got, err := DecompressFloat64(nil, out[len(prefix):], len(prices), &sc)
	if err != nil {
		t.Fatalf("DecompressFloat64: %v", err)
	}
	for i := range prices {
		if math.Float64bits(got[i]) != math.Float64bits(prices[i]) {
			t.Fatalf("row %d mismatch", i)
		}
	}

	// Losing case (tiny slice where metadata >= rawLimit) restores exact prefix.
	tiny := []float64{1.25}
	dst = append([]byte(nil), prefix...)
	out, ok = tryCompressALP64(dst, tiny, &sc)
	if ok {
		t.Fatal("expected ALP to reject 1-element slice (metadata > 8B rawLimit)")
	}
	if !bytes.Equal(out, prefix) {
		t.Fatalf("caller dst mutated on bailout: got=%q want=%q", out, prefix)
	}

	// Float32 losing case with non-empty dst.
	tiny32 := []float32{1.25, 2.5, 3.75}
	dst = append([]byte(nil), prefix...)
	out, ok = tryCompressALP32(dst, tiny32, &sc)
	if ok {
		t.Fatal("expected ALP32 to reject 3-element slice (metadata > 12B rawLimit)")
	}
	if !bytes.Equal(out, prefix) {
		t.Fatalf("caller dst mutated on f32 bailout: got=%q want=%q", out, prefix)
	}
}

func TestALP_AllBitWidthsRoundTrip(t *testing.T) {
	const rows = 131 // odd length to exercise partial trailing byte padding at every bw
	patchIdxs := []uint64{0, 17, 65, rows - 1}
	encoded := make([]uint64, rows)
	want64 := make([]float64, rows)
	want32 := make([]float32, rows)

	for bw := uint8(0); bw <= 64; bw++ {
		var maxOff uint64
		if bw == 64 {
			maxOff = math.MaxUint64
		} else {
			maxOff = (uint64(1) << bw) - 1
		}
		var minVal int64
		if bw == 64 {
			minVal = math.MinInt64
		} else if bw > 0 {
			minVal = -100
		}

		for i := 0; i < rows; i++ {
			var off uint64
			if bw > 0 {
				off = (uint64(i)*0x9e3779b97f4a7c15 + uint64(bw)*131) & maxOff
				if i == 1 {
					off = maxOff
				}
				if i == 2 {
					off = 0
				}
			}
			k := int64(uint64(minVal) + off)
			encoded[i] = uint64(k)
			want64[i] = alpDecodeFloat64(k, 2, 1)
			want32[i] = alpDecodeFloat32(k, 2, 1)
		}

		var patches64, patches32 []byte
		var prev uint64
		for p, idx := range patchIdxs {
			want64[idx] = math.Float64frombits(0x7FF8000000000100 | uint64(bw)<<4 | uint64(p))
			want32[idx] = math.Float32frombits(0x7FC00100 | uint32(bw)<<2 | uint32(p))
			delta := idx
			if p > 0 {
				delta = idx - prev
			}
			prev = idx
			patches64 = binary.AppendUvarint(patches64, delta)
			patches64 = binary.LittleEndian.AppendUint64(patches64, math.Float64bits(want64[idx]))
			patches32 = binary.AppendUvarint(patches32, delta)
			patches32 = binary.LittleEndian.AppendUint32(patches32, math.Float32bits(want32[idx]))
		}

		packed := packALPBits(nil, encoded, patchIdxs, uint64(minVal), bw)

		payload64 := makeManualALPPayload(DTypeFloat64, rows, 2, 1, bw, minVal, packed, nil, uint64(len(patchIdxs)), patches64)
		got64, err := DecompressFloat64(nil, payload64, rows, nil)
		if err != nil {
			t.Fatalf("bw=%d DecompressFloat64: %v", bw, err)
		}
		for i := 0; i < rows; i++ {
			if math.Float64bits(got64[i]) != math.Float64bits(want64[i]) {
				t.Fatalf("bw=%d f64[%d] bits=%016x want=%016x", bw, i, math.Float64bits(got64[i]), math.Float64bits(want64[i]))
			}
		}

		payload32 := makeManualALPPayload(DTypeFloat32, rows, 2, 1, bw, minVal, packed, nil, uint64(len(patchIdxs)), patches32)
		got32, err := DecompressFloat32(nil, payload32, rows, nil)
		if err != nil {
			t.Fatalf("bw=%d DecompressFloat32: %v", bw, err)
		}
		for i := 0; i < rows; i++ {
			if math.Float32bits(got32[i]) != math.Float32bits(want32[i]) {
				t.Fatalf("bw=%d f32[%d] bits=%08x want=%08x", bw, i, math.Float32bits(got32[i]), math.Float32bits(want32[i]))
			}
		}
	}
}

func TestALP_FailClosedValidation(t *testing.T) {
	u64 := func(v uint64) *uint64 { return &v }
	patchF64 := func(idxDelta uint64, val uint64) []byte {
		b := binary.AppendUvarint(nil, idxDelta)
		return binary.LittleEndian.AppendUint64(b, val)
	}
	patchF32 := func(idxDelta uint64, val uint32) []byte {
		b := binary.AppendUvarint(nil, idxDelta)
		return binary.LittleEndian.AppendUint32(b, val)
	}

	// Valid baseline: rows=3, bw=3 -> totalBits=9, packedLen=2 bytes (7 unused high bits in byte 1).
	validPacked := []byte{0x00, 0x00}

	cases64 := []struct {
		name string
		rows int
		buf  []byte
	}{
		{"rows_zero", 0, makeManualALPPayload(DTypeFloat64, 0, 0, 0, 0, 0, nil, nil, 0, nil)},
		{"e_gt_maxE", 3, makeManualALPPayload(DTypeFloat64, 3, alpMaxE64+1, 0, 0, 0, nil, nil, 0, nil)},
		{"f_gt_e", 3, makeManualALPPayload(DTypeFloat64, 3, 2, 3, 0, 0, nil, nil, 0, nil)},
		{"bw_gt_64", 3, makeManualALPPayload(DTypeFloat64, 3, 0, 0, 65, 0, nil, nil, 0, nil)},
		{"packedLen_too_small", 3, makeManualALPPayload(DTypeFloat64, 3, 0, 0, 3, 0, []byte{0}, nil, 0, nil)},
		{"packedLen_too_large", 3, makeManualALPPayload(DTypeFloat64, 3, 0, 0, 3, 0, []byte{0, 0, 0}, nil, 0, nil)},
		{"packedLen_override_mismatch", 3, makeManualALPPayload(DTypeFloat64, 3, 0, 0, 3, 0, validPacked, u64(1), 0, nil)},
		{"nonzero_pad_bit_1", 3, makeManualALPPayload(DTypeFloat64, 3, 0, 0, 3, 0, []byte{0, 0x02}, nil, 0, nil)},
		{"nonzero_pad_bit_7", 3, makeManualALPPayload(DTypeFloat64, 3, 0, 0, 3, 0, []byte{0, 0x80}, nil, 0, nil)},
		{"patchCount_gt_rows", 3, makeManualALPPayload(DTypeFloat64, 3, 0, 0, 3, 0, validPacked, nil, 4, nil)},
		{"patchCount_truncated", 3, makeManualALPPayload(DTypeFloat64, 3, 0, 0, 3, 0, validPacked, nil, 2, patchF64(0, 0))},
		{"patch_first_oob", 3, makeManualALPPayload(DTypeFloat64, 3, 0, 0, 3, 0, validPacked, nil, 1, patchF64(3, 0))},
		{"patch_dup_idx", 3, makeManualALPPayload(DTypeFloat64, 3, 0, 0, 3, 0, validPacked, nil, 2, append(patchF64(1, 0), patchF64(0, 0)...))},
		{"patch_next_oob", 3, makeManualALPPayload(DTypeFloat64, 3, 0, 0, 3, 0, validPacked, nil, 2, append(patchF64(1, 0), patchF64(2, 0)...))},
		{"patch_delta_overflow", 3, makeManualALPPayload(DTypeFloat64, 3, 0, 0, 3, 0, validPacked, nil, 2, append(patchF64(1, 0), patchF64(math.MaxUint64, 0)...))},
		{"minVal_plus_off_overflow_bw8", 1, makeManualALPPayload(DTypeFloat64, 1, 0, 0, 8, math.MaxInt64, []byte{1}, nil, 0, nil)},
		{"minVal_plus_off_overflow_bw64", 1, makeManualALPPayload(DTypeFloat64, 1, 0, 0, 64, math.MinInt64+1, binary.LittleEndian.AppendUint64(nil, math.MaxUint64), nil, 0, nil)},
		{"trailing_byte", 3, append(makeManualALPPayload(DTypeFloat64, 3, 0, 0, 3, 0, validPacked, nil, 0, nil), 0x00)},
	}

	for _, tc := range cases64 {
		t.Run("f64/"+tc.name, func(t *testing.T) {
			if _, err := DecompressFloat64(nil, tc.buf, tc.rows, nil); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}

	// Check every unused high padding bit for totalBits=9 (bits 1..7 of byte 1).
	for bit := uint(1); bit < 8; bit++ {
		buf := makeManualALPPayload(DTypeFloat64, 3, 0, 0, 3, 0, []byte{0, 1 << bit}, nil, 0, nil)
		if _, err := DecompressFloat64(nil, buf, 3, nil); err == nil {
			t.Fatalf("expected error for f64 nonzero pad bit %d", bit)
		}
		buf32 := makeManualALPPayload(DTypeFloat32, 3, 0, 0, 3, 0, []byte{0, 1 << bit}, nil, 0, nil)
		if _, err := DecompressFloat32(nil, buf32, 3, nil); err == nil {
			t.Fatalf("expected error for f32 nonzero pad bit %d", bit)
		}
	}

	cases32 := []struct {
		name string
		rows int
		buf  []byte
	}{
		{"rows_zero", 0, makeManualALPPayload(DTypeFloat32, 0, 0, 0, 0, 0, nil, nil, 0, nil)},
		{"e_gt_maxE", 3, makeManualALPPayload(DTypeFloat32, 3, alpMaxE32+1, 0, 0, 0, nil, nil, 0, nil)},
		{"f_gt_e", 3, makeManualALPPayload(DTypeFloat32, 3, 2, 3, 0, 0, nil, nil, 0, nil)},
		{"bw_gt_64", 3, makeManualALPPayload(DTypeFloat32, 3, 0, 0, 65, 0, nil, nil, 0, nil)},
		{"packedLen_mismatch", 3, makeManualALPPayload(DTypeFloat32, 3, 0, 0, 3, 0, validPacked, u64(3), 0, nil)},
		{"patchCount_gt_rows", 3, makeManualALPPayload(DTypeFloat32, 3, 0, 0, 3, 0, validPacked, nil, 4, nil)},
		{"patch_first_oob", 3, makeManualALPPayload(DTypeFloat32, 3, 0, 0, 3, 0, validPacked, nil, 1, patchF32(3, 0))},
		{"patch_dup_idx", 3, makeManualALPPayload(DTypeFloat32, 3, 0, 0, 3, 0, validPacked, nil, 2, append(patchF32(1, 0), patchF32(0, 0)...))},
		{"patch_delta_overflow", 3, makeManualALPPayload(DTypeFloat32, 3, 0, 0, 3, 0, validPacked, nil, 2, append(patchF32(1, 0), patchF32(math.MaxUint64, 0)...))},
		{"minVal_plus_off_overflow_bw8", 1, makeManualALPPayload(DTypeFloat32, 1, 0, 0, 8, math.MaxInt64, []byte{1}, nil, 0, nil)},
		{"trailing_byte", 3, append(makeManualALPPayload(DTypeFloat32, 3, 0, 0, 3, 0, validPacked, nil, 0, nil), 0x00)},
	}
	for _, tc := range cases32 {
		t.Run("f32/"+tc.name, func(t *testing.T) {
			if _, err := DecompressFloat32(nil, tc.buf, tc.rows, nil); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}

	// Truncation at every byte prefix of a valid payload with patches.
	validFull64 := makeManualALPPayload(DTypeFloat64, 3, 0, 0, 3, 0, validPacked, nil, 1, patchF64(2, 0x7FF8000000000001))
	for cut := 0; cut < len(validFull64); cut++ {
		if _, err := DecompressFloat64(nil, validFull64[:cut], 3, nil); err == nil {
			t.Fatalf("f64 expected error on truncation len=%d/%d", cut, len(validFull64))
		}
	}
	validFull32 := makeManualALPPayload(DTypeFloat32, 3, 0, 0, 3, 0, validPacked, nil, 1, patchF32(2, 0x7FC00001))
	for cut := 0; cut < len(validFull32); cut++ {
		if _, err := DecompressFloat32(nil, validFull32[:cut], 3, nil); err == nil {
			t.Fatalf("f32 expected error on truncation len=%d/%d", cut, len(validFull32))
		}
	}

	// Integer codecs MUST reject ModeALP via errUnsupportedMode().
	wantIntErr := errUnsupportedMode().Error()
	intPayloads := []struct {
		name string
		fn   func() error
	}{
		{"int64", func() error {
			buf := makeManualALPPayload(DTypeInt64, 3, 0, 0, 0, 0, nil, nil, 0, nil)
			_, err := DecompressInt64(nil, buf, 3, nil)
			return err
		}},
		{"uint64", func() error {
			buf := makeManualALPPayload(DTypeUint64, 3, 0, 0, 0, 0, nil, nil, 0, nil)
			_, err := DecompressUint64(nil, buf, 3, nil)
			return err
		}},
		{"int32", func() error {
			buf := makeManualALPPayload(DTypeInt32, 3, 0, 0, 0, 0, nil, nil, 0, nil)
			_, err := DecompressInt32(nil, buf, 3, nil)
			return err
		}},
		{"uint32", func() error {
			buf := makeManualALPPayload(DTypeUint32, 3, 0, 0, 0, 0, nil, nil, 0, nil)
			_, err := DecompressUint32(nil, buf, 3, nil)
			return err
		}},
	}
	for _, tc := range intPayloads {
		t.Run("reject_int/"+tc.name, func(t *testing.T) {
			err := tc.fn()
			if err == nil || err.Error() != wantIntErr {
				t.Fatalf("got err=%v want %q", err, wantIntErr)
			}
		})
	}
}

func TestALP_NeverWorseThanLegacy(t *testing.T) {
	const n = 8192
	var sc Scratch

	// 1. Alternating low-cardinality decimals (19.99 / 100000.99).
	alt64 := make([]float64, n)
	alt32 := make([]float32, n)
	for i := 0; i < n; i++ {
		if i&1 == 0 {
			alt64[i] = 19.99
			alt32[i] = 19.99
		} else {
			alt64[i] = 100000.99
			alt32[i] = 100000.99
		}
	}

	// 2. Sequential decimals (i+1)/100.
	seq64 := make([]float64, n)
	seq32 := make([]float32, n)
	for i := 0; i < n; i++ {
		seq64[i] = float64(i+1) / 100.0
		seq32[i] = float32(i+1) / 100.0
	}

	// Check float64 cases against legacy fallback.
	f64Cases := []struct {
		name string
		vals []float64
	}{
		{"alternating_low_card", alt64},
		{"sequential_2dp", seq64},
	}
	for _, tc := range f64Cases {
		t.Run("f64/"+tc.name, func(t *testing.T) {
			legacy := compressFloat64Legacy(nil, tc.vals, &sc)
			gotEnc, err := CompressFloat64(nil, tc.vals, &sc)
			if err != nil {
				t.Fatalf("CompressFloat64: %v", err)
			}
			if len(gotEnc) > len(legacy) {
				t.Fatalf("compressed len %d > legacy len %d (mode=%d)", len(gotEnc), len(legacy), decodeHeaderMode(t, gotEnc))
			}
			gotVals, err := DecompressFloat64(nil, gotEnc, len(tc.vals), &sc)
			if err != nil {
				t.Fatalf("DecompressFloat64: %v", err)
			}
			for i := range tc.vals {
				if math.Float64bits(gotVals[i]) != math.Float64bits(tc.vals[i]) {
					t.Fatalf("row %d bits=%016x want=%016x", i, math.Float64bits(gotVals[i]), math.Float64bits(tc.vals[i]))
				}
			}
		})
	}

	// Also verify non-empty caller dst keeps prefix cleanly when fallback beats ALP.
	prefix := []byte("CALLER_PREFIX_XYZ")
	dst := append([]byte(nil), prefix...)
	gotPrefixed, err := CompressFloat64(dst, seq64, &sc)
	if err != nil {
		t.Fatalf("CompressFloat64(prefixed): %v", err)
	}
	if !bytes.HasPrefix(gotPrefixed, prefix) {
		t.Fatal("caller dst prefix corrupted when fallback beat ALP")
	}
	legacySeq := compressFloat64Legacy(nil, seq64, &sc)
	if len(gotPrefixed)-len(prefix) > len(legacySeq) {
		t.Fatalf("prefixed delta %d > legacy %d", len(gotPrefixed)-len(prefix), len(legacySeq))
	}

	// Check float32 cases against legacy fallback.
	f32Cases := []struct {
		name string
		vals []float32
	}{
		{"alternating_low_card", alt32},
		{"sequential_2dp", seq32},
	}
	for _, tc := range f32Cases {
		t.Run("f32/"+tc.name, func(t *testing.T) {
			legacy := compressFloat32Fallback(nil, tc.vals, &sc)
			gotEnc, err := CompressFloat32(nil, tc.vals, &sc)
			if err != nil {
				t.Fatalf("CompressFloat32: %v", err)
			}
			if len(gotEnc) > len(legacy) {
				t.Fatalf("compressed len %d > legacy len %d (mode=%d)", len(gotEnc), len(legacy), decodeHeaderMode(t, gotEnc))
			}
			gotVals, err := DecompressFloat32(nil, gotEnc, len(tc.vals), &sc)
			if err != nil {
				t.Fatalf("DecompressFloat32: %v", err)
			}
			for i := range tc.vals {
				if math.Float32bits(gotVals[i]) != math.Float32bits(tc.vals[i]) {
					t.Fatalf("row %d bits=%08x want=%08x", i, math.Float32bits(gotVals[i]), math.Float32bits(tc.vals[i]))
				}
			}
		})
	}

	// Confirm alternating 19.99 with one repeated NaN payload never beats fallback.
	altNaN := make([]float64, 256)
	nanPayload := math.Float64frombits(0x7FF8000012345678)
	for i := range altNaN {
		if i&1 == 0 {
			altNaN[i] = 19.99
		} else {
			altNaN[i] = nanPayload
		}
	}
	legacyAltNaN := compressFloat64Legacy(nil, altNaN, &sc)
	encAltNaN, err := CompressFloat64(nil, altNaN, &sc)
	if err != nil {
		t.Fatalf("CompressFloat64(altNaN): %v", err)
	}
	if len(encAltNaN) > len(legacyAltNaN) {
		t.Fatalf("altNaN compressed len %d > legacy len %d (mode=%d)", len(encAltNaN), len(legacyAltNaN), decodeHeaderMode(t, encAltNaN))
	}
	gotAltNaN, err := DecompressFloat64(nil, encAltNaN, len(altNaN), &sc)
	if err != nil {
		t.Fatalf("DecompressFloat64(altNaN): %v", err)
	}
	for i := range altNaN {
		if math.Float64bits(gotAltNaN[i]) != math.Float64bits(altNaN[i]) {
			t.Fatalf("altNaN[%d] bits=%016x want=%016x", i, math.Float64bits(gotAltNaN[i]), math.Float64bits(altNaN[i]))
		}
	}

	// Confirm random decimal_2dp_div100 and skewed_hh still select ModeALP when strictly smaller.
	rng := rand.New(rand.NewSource(1604))
	prices := make([]float64, n)
	for i := range prices {
		prices[i] = float64(rng.Intn(50000)) / 100.0
	}
	encPrices, err := CompressFloat64(nil, prices, &sc)
	if err != nil {
		t.Fatalf("CompressFloat64(prices): %v", err)
	}
	legacyPrices := compressFloat64Legacy(nil, prices, &sc)
	if len(encPrices) >= len(legacyPrices) {
		t.Fatalf("expected prices ALP (%d) < legacy (%d)", len(encPrices), len(legacyPrices))
	}
	if mode := decodeHeaderMode(t, encPrices); mode != ModeALP {
		t.Fatalf("prices mode=%d want=%d (ModeALP)", mode, ModeALP)
	}

	skewed := make([]float64, n)
	for i := range skewed {
		if rng.Intn(100) < 5 {
			skewed[i] = math.Sqrt(float64(i) + 0.1234567)
		} else {
			skewed[i] = 19.99
		}
	}
	encSkew, err := CompressFloat64(nil, skewed, &sc)
	if err != nil {
		t.Fatalf("CompressFloat64(skewed): %v", err)
	}
	legacySkew := compressFloat64Legacy(nil, skewed, &sc)
	if len(encSkew) >= len(legacySkew) {
		t.Fatalf("expected skewed ALP (%d) < legacy (%d)", len(encSkew), len(legacySkew))
	}
	if mode := decodeHeaderMode(t, encSkew); mode != ModeALP {
		t.Fatalf("skewed mode=%d want=%d (ModeALP)", mode, ModeALP)
	}
}

func TestALP_PeriodicExceptionsNotAliased(t *testing.T) {
	const n = 4096
	vals := make([]float64, n)
	for i := range vals {
		if i%20 == 0 {
			vals[i] = 1e30
		} else {
			vals[i] = 19.99
		}
	}
	var sc Scratch
	enc, err := CompressFloat64(nil, vals, &sc)
	if err != nil {
		t.Fatalf("CompressFloat64: %v", err)
	}
	if mode := decodeHeaderMode(t, enc); mode != ModeALP {
		t.Fatalf("periodic 5%% exception mode=%d want=%d (ModeALP)", mode, ModeALP)
	}
	got, err := DecompressFloat64(nil, enc, n, &sc)
	if err != nil {
		t.Fatalf("DecompressFloat64: %v", err)
	}
	for i := range vals {
		if math.Float64bits(got[i]) != math.Float64bits(vals[i]) {
			t.Fatalf("row %d bits=%016x want=%016x", i, math.Float64bits(got[i]), math.Float64bits(vals[i]))
		}
	}
}

func TestALP_PatchScratchLazyAllocation(t *testing.T) {
	const n = 4096
	rng := rand.New(rand.NewSource(42))

	f64 := make([]float64, n)
	for i := range f64 {
		f64[i] = float64(rng.Intn(50000)) / 100.0
	}
	var sc64 Scratch
	enc64, err := CompressFloat64(nil, f64, &sc64)
	if err != nil {
		t.Fatalf("CompressFloat64: %v", err)
	}
	if mode := decodeHeaderMode(t, enc64); mode != ModeALP {
		t.Fatalf("f64 mode=%d want=%d (ModeALP)", mode, ModeALP)
	}
	if cap(sc64.alpPatches) != 0 {
		t.Fatalf("patch-free f64 grew alpPatches cap to %d, want 0", cap(sc64.alpPatches))
	}

	f32 := make([]float32, n)
	for i := range f32 {
		f32[i] = float32(rng.Intn(50000)) / 100.0
	}
	var sc32 Scratch
	enc32, err := CompressFloat32(nil, f32, &sc32)
	if err != nil {
		t.Fatalf("CompressFloat32: %v", err)
	}
	if mode := decodeHeaderMode(t, enc32); mode != ModeALP {
		t.Fatalf("f32 mode=%d want=%d (ModeALP)", mode, ModeALP)
	}
	if cap(sc32.alpPatches) != 0 {
		t.Fatalf("patch-free f32 grew alpPatches cap to %d, want 0", cap(sc32.alpPatches))
	}

	// Zero-cost fast return sanity (constant block -> e=0,f=0,bw=0,exc=0).
	constVals := make([]float64, n)
	for i := range constVals {
		constVals[i] = 42.0
	}
	if e, f, ok := alpSelectParams64(constVals); !ok || e != 0 || f != 0 {
		t.Fatalf("constant f64 params=(%d,%d,%v) want (0,0,true)", e, f, ok)
	}
	constVals32 := make([]float32, n)
	for i := range constVals32 {
		constVals32[i] = 42.0
	}
	if e, f, ok := alpSelectParams32(constVals32); !ok || e != 0 || f != 0 {
		t.Fatalf("constant f32 params=(%d,%d,%v) want (0,0,true)", e, f, ok)
	}
}

func compressFloat64Legacy(dst []byte, values []float64, sc *Scratch) []byte {
	n := len(values)
	if k := detectFloatQuant64(values); k > 0 {
		pri := sc.ensurePrimary64(n)
		sec := sc.ensureSecondary64(n)
		splitFloatQuant64(pri, sec, values, k)
		dst = appendHeader(dst, DTypeFloat64, ModeFloatQuant, n)
		dst = append(dst, k)
		dst = encodeLatentStream64(dst, &sc.ans, pri, 64)
		return encodeLatentStream64(dst, &sc.ans, sec, 64)
	}
	if base := detectFloatMult64(values); base > 0 {
		pri := sc.ensurePrimary64(n)
		sec := sc.ensureSecondary64(n)
		splitFloatMult64(pri, sec, values, base)
		dst = appendHeader(dst, DTypeFloat64, ModeFloatMult, n)
		dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(base))
		dst = encodeLatentStream64(dst, &sc.ans, pri, 64)
		return encodeLatentStream64(dst, &sc.ans, sec, 64)
	}
	pri := sc.ensurePrimary64(n)
	float64sToLatents(pri, values)
	dst = appendHeader(dst, DTypeFloat64, ModeClassic, n)
	return encodeLatentStream64(dst, &sc.ans, pri, 64)
}

func BenchmarkPCOALP(b *testing.B) {
	const n = 8192
	rng := rand.New(rand.NewSource(1604))

	decimal2dp := make([]float64, n)
	for i := range decimal2dp {
		decimal2dp[i] = float64(rng.Intn(50000)) / 100.0
	}
	decimal2dpMul := make([]float64, n)
	for i := range decimal2dpMul {
		decimal2dpMul[i] = float64(rng.Intn(50000)) * 0.01
	}
	skewedHH := make([]float64, n)
	for i := range skewedHH {
		if rng.Intn(100) < 5 {
			skewedHH[i] = math.Sqrt(float64(i) + 0.1234567)
		} else {
			skewedHH[i] = 19.99
		}
	}
	widenedF32 := make([]float64, n)
	for i := range widenedF32 {
		widenedF32[i] = float64(float32(math.Sin(float64(i)*0.01)*100.0 + rng.NormFloat64()*0.5))
	}
	realDouble := make([]float64, n)
	for i := range realDouble {
		realDouble[i] = math.Sin(float64(i)*0.123456789) * math.Exp(float64(i%10)*0.1)
	}

	cases := []struct {
		name string
		vals []float64
	}{
		{"decimal_2dp_div100", decimal2dp},
		{"decimal_2dp_mul001", decimal2dpMul},
		{"skewed_hh", skewedHH},
		{"widened_f32", widenedF32},
		{"real_double", realDouble},
	}

	for _, tc := range cases {
		rawBytes := int64(len(tc.vals) * 8)
		var sc Scratch
		newEnc, err := CompressFloat64(nil, tc.vals, &sc)
		if err != nil {
			b.Fatal(err)
		}
		oldEnc := compressFloat64Legacy(nil, tc.vals, &sc)
		newMode := float64(Mode((newEnc[1] >> 3) & 0x07))

		b.Run(tc.name+"/New_Encode", func(b *testing.B) {
			b.SetBytes(rawBytes)
			var dst []byte
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dst, err = CompressFloat64(dst[:0], tc.vals, &sc)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(newEnc))/float64(len(tc.vals)), "B/row")
			b.ReportMetric(newMode, "mode")
		})
		b.Run(tc.name+"/New_Decode", func(b *testing.B) {
			b.SetBytes(rawBytes)
			out := make([]float64, len(tc.vals))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, err = DecompressFloat64(out[:0], newEnc, len(tc.vals), &sc)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(newEnc))/float64(len(tc.vals)), "B/row")
			b.ReportMetric(newMode, "mode")
		})
		b.Run(tc.name+"/Legacy_Encode", func(b *testing.B) {
			b.SetBytes(rawBytes)
			var dst []byte
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				dst = compressFloat64Legacy(dst[:0], tc.vals, &sc)
			}
			b.ReportMetric(float64(len(oldEnc))/float64(len(tc.vals)), "B/row")
		})
		b.Run(tc.name+"/Legacy_Decode", func(b *testing.B) {
			b.SetBytes(rawBytes)
			out := make([]float64, len(tc.vals))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, err = DecompressFloat64(out[:0], oldEnc, len(tc.vals), &sc)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(oldEnc))/float64(len(tc.vals)), "B/row")
		})
	}
}
