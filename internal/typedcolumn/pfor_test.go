package typedcolumn

import (
	"encoding/binary"
	"math"
	"math/rand"
	"slices"
	"testing"
)

func TestUint32PFOREnumAndBounds(t *testing.T) {
	if EncodingUint32PFOR <= EncodingInt64RLE {
		t.Fatalf("EncodingUint32PFOR=%d must be appended after EncodingInt64RLE=%d", EncodingUint32PFOR, EncodingInt64RLE)
	}
	if got := EncodingUint32PFOR.String(); got != "uint32_pfor" {
		t.Fatalf("EncodingUint32PFOR.String()=%q want %q", got, "uint32_pfor")
	}

	for _, rows := range []int{0, 1, 1023, 1024, 1025, 8192, maxGranuleDecodeRows} {
		chunks := 0
		if rows > 0 {
			chunks = (rows + pforChunkSize - 1) / pforChunkSize
		}
		want := uint32PFORHeaderBytes + chunks*(uint32PFORChunkBaseHeaderBytes+uint32PFORPatchHeaderBytes) + rows*uint32PFORMaxBytesPerElem
		got, err := maxUint32PFORRawBytesChecked(rows)
		if err != nil {
			t.Fatalf("maxUint32PFORRawBytesChecked(%d): %v", rows, err)
		}
		if got != want {
			t.Fatalf("maxUint32PFORRawBytesChecked(%d)=%d want %d", rows, got, want)
		}
		if g := maxGranuleRawPayloadBytes(EncodingUint32PFOR, rows); g != want {
			t.Fatalf("maxGranuleRawPayloadBytes(%d)=%d want %d", rows, g, want)
		}
		blk, err := maxDecodedBlockRawBytes(ColumnTypeLowCardinalityCode, 16, 0, 0, EncodingUint32PFOR, rows)
		if err != nil || blk != want {
			t.Fatalf("maxDecodedBlockRawBytes(%d)=(%d,%v) want (%d,nil)", rows, blk, err, want)
		}
	}

	if _, err := maxUint32PFORRawBytesChecked(-1); err == nil {
		t.Fatal("expected error for negative rows")
	}
	if _, err := maxUint32PFORRawBytesChecked(maxGranuleDecodeRows + 1); err == nil {
		t.Fatal("expected error for rows > maxGranuleDecodeRows")
	}
	if g := maxGranuleRawPayloadBytes(EncodingUint32PFOR, maxGranuleDecodeRows+1); g != -1 {
		t.Fatalf("maxGranuleRawPayloadBytes over cap=%d want -1", g)
	}
	if g := maxGranuleRawPayloadBytes(EncodingUint32PFOR, -5); g != -1 {
		t.Fatalf("maxGranuleRawPayloadBytes negative=%d want -1", g)
	}
	if _, err := maxDecodedBlockRawBytes(ColumnTypeLowCardinalityCode, 0, 0, 0, EncodingUint32PFOR, 16); err == nil {
		t.Fatal("expected error for cardinality=0")
	}
	if _, err := maxDecodedBlockRawBytes(ColumnTypeLowCardinalityCode, maxCodeCardinality+1, 0, 0, EncodingUint32PFOR, 16); err == nil {
		t.Fatal("expected error for cardinality > maxCodeCardinality")
	}
	if _, err := maxDecodedBlockRawBytes(ColumnTypeLowCardinalityCode, 16, 0, 0, EncodingUint32PFOR, maxGranuleDecodeRows+1); err == nil {
		t.Fatal("expected error for rows > maxGranuleDecodeRows")
	}
	if _, err := maxDecodedBlockRawBytes(ColumnTypeLowCardinalityCode, 16, 0, 0, EncodingUint32PFOR, math.MaxInt); err == nil {
		t.Fatal("expected error for Math.MaxInt rows")
	}

	enc, err := decodeStatsEncoding(uint16(EncodingUint32PFOR))
	if err != nil || enc != EncodingUint32PFOR {
		t.Fatalf("decodeStatsEncoding(EncodingUint32PFOR)=(%v,%v)", enc, err)
	}

	layout := physicalColumnLayoutForContract("string", ColumnDefinition{
		Name:        "tag",
		Type:        ColumnTypeLowCardinalityCode,
		Encoding:    EncodingUint32PFOR,
		Compression: CompressionNone,
		Cardinality: 16,
	})
	if layout.direct {
		t.Fatal("DirectViewCertified must be false for EncodingUint32PFOR")
	}
	if layout.streaming || layout.stats || layout.pruning {
		t.Fatalf("expected streaming/stats/pruning=false for EncodingUint32PFOR, got %+v", layout)
	}
}

func TestUint32PFORPackUnpackAllBitWidths(t *testing.T) {
	lengths := []int{0, 1, 2, 3, 7, 8, 9, 13, 17, 1023, 1024}
	for b := 0; b <= 32; b++ {
		var maxVal uint32
		if b == 32 {
			maxVal = math.MaxUint32
		} else {
			maxVal = (uint32(1) << b) - 1
		}
		for _, n := range lengths {
			values := make([]uint32, n)
			for i := range values {
				switch i % 4 {
				case 0:
					values[i] = 0
				case 1:
					values[i] = maxVal
				case 2:
					values[i] = maxVal & 0xAAAAAAAA
				case 3:
					values[i] = uint32(i) & maxVal
				}
			}
			packed := packUint32Bits(nil, values, b)
			wantLen := (n*b + 7) >> 3
			if len(packed) != wantLen {
				t.Fatalf("b=%d n=%d packedLen=%d want %d", b, n, len(packed), wantLen)
			}
			got := make([]uint32, n)
			if err := unpackUint32Bits(got, packed, b); err != nil {
				t.Fatalf("b=%d n=%d unpack: %v", b, n, err)
			}
			if !slices.Equal(got, values) {
				t.Fatalf("b=%d n=%d round-trip mismatch", b, n)
			}
			if rem := (n * b) & 7; rem != 0 {
				corrupt := slices.Clone(packed)
				corrupt[len(corrupt)-1] |= 1 << rem
				if err := unpackUint32Bits(got, corrupt, b); err == nil {
					t.Fatalf("b=%d n=%d expected error on non-zero padding bit", b, n)
				}
			}
		}
	}
}

func makeSkewedDictCodes(n int, cardinality uint32, seed int64) []uint32 {
	rng := rand.New(rand.NewSource(seed))
	out := make([]uint32, n)
	for i := range out {
		u := rng.Float64()
		switch {
		case u < 0.85:
			out[i] = uint32(rng.Intn(min(4, int(cardinality))))
		case u < 0.96:
			out[i] = uint32(rng.Intn(min(16, int(cardinality))))
		case u < 0.99:
			out[i] = uint32(rng.Intn(min(256, int(cardinality))))
		default:
			out[i] = uint32(rng.Intn(int(cardinality)))
		}
	}
	return out
}

func TestUint32PFORRoundTrip(t *testing.T) {
	cases := []struct {
		name        string
		codes       []uint32
		cardinality uint32
	}{
		{name: "empty", codes: nil, cardinality: 1},
		{name: "single_zero", codes: []uint32{0}, cardinality: 1},
		{name: "single_nonzero", codes: []uint32{42}, cardinality: 100},
		{name: "single_max_card", codes: []uint32{maxCodeCardinality - 1}, cardinality: maxCodeCardinality},
		{name: "all_zero_one_chunk", codes: make([]uint32, 1024), cardinality: 1},
		{name: "all_zero_multi_chunk", codes: make([]uint32, 2500), cardinality: 16},
		{name: "constant", codes: func() []uint32 {
			v := make([]uint32, 1024)
			for i := range v {
				v[i] = 42
			}
			return v
		}(), cardinality: 100},
		{name: "zero_exceptions_uniform_bw", codes: func() []uint32 {
			v := make([]uint32, 1024)
			for i := range v {
				v[i] = uint32(i % 256)
			}
			return v
		}(), cardinality: 256},
		{name: "all_high_exceptions", codes: func() []uint32 {
			v := make([]uint32, 1024)
			for i := range v {
				v[i] = 0xFFFFF
			}
			return v
		}(), cardinality: maxCodeCardinality},
		{name: "tail_7", codes: []uint32{0, 1, 2, 3, 4, 5, 1023}, cardinality: 1024},
		{name: "tail_1023", codes: makeSkewedDictCodes(1023, 4096, 1), cardinality: 4096},
		{name: "tail_1025", codes: makeSkewedDictCodes(1025, 4096, 2), cardinality: 4096},
		{name: "tail_2047", codes: makeSkewedDictCodes(2047, 16384, 3), cardinality: 16384},
		{name: "tail_2049", codes: makeSkewedDictCodes(2049, 16384, 4), cardinality: 16384},
		{name: "skewed_16k", codes: makeSkewedDictCodes(16384, 16384, 42), cardinality: 16384},
		{name: "sparse_max_card_exceptions", codes: func() []uint32 {
			v := make([]uint32, 2048)
			v[0] = maxCodeCardinality - 1
			v[511] = maxCodeCardinality - 1
			v[1024] = 1
			v[2047] = maxCodeCardinality - 1
			return v
		}(), cardinality: maxCodeCardinality},
	}

	var encBuf []byte
	var decBuf []uint32
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := EncodeUint32PFOR(tc.codes, tc.cardinality)
			if err != nil {
				t.Fatalf("EncodeUint32PFOR: %v", err)
			}
			maxBytes, err := maxUint32PFORRawBytesChecked(len(tc.codes))
			if err != nil {
				t.Fatalf("maxUint32PFORRawBytesChecked: %v", err)
			}
			if len(raw) > maxBytes {
				t.Fatalf("encoded len=%d exceeds max=%d", len(raw), maxBytes)
			}
			got, card, err := DecodeUint32PFOR(raw, len(tc.codes))
			if err != nil {
				t.Fatalf("DecodeUint32PFOR: %v", err)
			}
			if card != tc.cardinality {
				t.Fatalf("cardinality=%d want %d", card, tc.cardinality)
			}
			if !slices.Equal(got, tc.codes) {
				t.Fatalf("round-trip mismatch (len=%d)", len(tc.codes))
			}

			// Verify Into reuse path produces identical output.
			encBuf, err = EncodeUint32PFORInto(encBuf[:0], tc.codes, tc.cardinality)
			if err != nil {
				t.Fatalf("EncodeUint32PFORInto: %v", err)
			}
			if !slices.Equal(encBuf, raw) {
				t.Fatalf("EncodeUint32PFORInto output diverged")
			}
			decBuf, card, err = DecodeUint32PFORInto(decBuf[:0], encBuf, len(tc.codes))
			if err != nil || card != tc.cardinality || !slices.Equal(decBuf, tc.codes) {
				t.Fatalf("DecodeUint32PFORInto mismatch card=%d err=%v", card, err)
			}
		})
	}

	// Verify hand-crafted valid wire streams for extreme chunk shapes.
	t.Run("wire_all_exceptions_b0_maxBW10", func(t *testing.T) {
		const n = 5
		raw := make([]byte, 0, 5+4+n*4)
		raw = append(raw, uint32PFORVersion)
		raw = binary.LittleEndian.AppendUint32(raw, 2048)
		raw = append(raw, 0, 10) // b=0, maxBW=10
		raw = binary.LittleEndian.AppendUint16(raw, n)
		want := []uint32{512, 513, 600, 1000, 1023}
		for i, v := range want {
			raw = binary.LittleEndian.AppendUint16(raw, uint16(i))
			raw = binary.LittleEndian.AppendUint16(raw, uint16(v))
		}
		got, card, err := DecodeUint32PFOR(raw, n)
		if err != nil || card != 2048 || !slices.Equal(got, want) {
			t.Fatalf("got=(%v,%d,%v) want=(%v,2048,nil)", got, card, err, want)
		}
	})

	t.Run("wire_b32_maxBW32_valid", func(t *testing.T) {
		want := []uint32{0, 1, 7, maxCodeCardinality - 1}
		raw := make([]byte, 0, 5+2+len(want)*4)
		raw = append(raw, uint32PFORVersion)
		raw = binary.LittleEndian.AppendUint32(raw, maxCodeCardinality)
		raw = append(raw, 32, 32)
		for _, v := range want {
			raw = binary.LittleEndian.AppendUint32(raw, v)
		}
		got, card, err := DecodeUint32PFOR(raw, len(want))
		if err != nil || card != maxCodeCardinality || !slices.Equal(got, want) {
			t.Fatalf("got=(%v,%d,%v) want=(%v,%d,nil)", got, card, err, want, maxCodeCardinality)
		}
	})

	t.Run("wire_b0_maxBW32_valid", func(t *testing.T) {
		const n = 4
		want := []uint32{0, maxCodeCardinality - 1, 0, 1}
		raw := make([]byte, 0, 5+4+2*6)
		raw = append(raw, uint32PFORVersion)
		raw = binary.LittleEndian.AppendUint32(raw, maxCodeCardinality)
		raw = append(raw, 0, 32)
		raw = binary.LittleEndian.AppendUint16(raw, 2)
		raw = binary.LittleEndian.AppendUint16(raw, 1)
		raw = binary.LittleEndian.AppendUint32(raw, maxCodeCardinality-1)
		raw = binary.LittleEndian.AppendUint16(raw, 3)
		raw = binary.LittleEndian.AppendUint32(raw, 1)
		got, card, err := DecodeUint32PFOR(raw, n)
		if err != nil || card != maxCodeCardinality || !slices.Equal(got, want) {
			t.Fatalf("got=(%v,%d,%v) want=(%v,%d,nil)", got, card, err, want, maxCodeCardinality)
		}
	})

	t.Run("wire_worst_case_b31_maxBW32_bound", func(t *testing.T) {
		const n = 1024
		raw := make([]byte, 0, 5+4+((n*31+7)>>3)+n*3)
		raw = append(raw, uint32PFORVersion)
		raw = binary.LittleEndian.AppendUint32(raw, maxCodeCardinality)
		raw = append(raw, 31, 32)
		raw = binary.LittleEndian.AppendUint16(raw, n)
		packed := make([]byte, (n*31+7)>>3)
		raw = append(raw, packed...)
		for i := 0; i < n; i++ {
			raw = binary.LittleEndian.AppendUint16(raw, uint16(i))
			raw = append(raw, 1)
		}
		maxBytes, err := maxUint32PFORRawBytesChecked(n)
		if err != nil {
			t.Fatalf("maxUint32PFORRawBytesChecked: %v", err)
		}
		if len(raw) > maxBytes {
			t.Fatalf("worst-case raw len=%d exceeds bound=%d", len(raw), maxBytes)
		}
		// Every decoded code is 1<<31 >= maxCodeCardinality, so decode must reject fail-closed.
		if _, _, err := DecodeUint32PFOR(raw, n); err == nil {
			t.Fatal("expected code-out-of-range error")
		}
	})

	// Encode fail-closed validation.
	if _, err := EncodeUint32PFOR([]uint32{0}, 0); err == nil {
		t.Fatal("expected error for cardinality=0")
	}
	if _, err := EncodeUint32PFOR([]uint32{0}, maxCodeCardinality+1); err == nil {
		t.Fatal("expected error for cardinality > maxCodeCardinality")
	}
	if _, err := EncodeUint32PFOR([]uint32{5}, 5); err == nil {
		t.Fatal("expected error for code >= cardinality")
	}
	if _, err := EncodeUint32PFOR(make([]uint32, maxGranuleDecodeRows+1), 1); err == nil {
		t.Fatal("expected error for rows > maxGranuleDecodeRows")
	}
}

func TestUint32PFORFailClosedCorruptInputs(t *testing.T) {
	makeHeader := func(ver byte, card uint32) []byte {
		b := make([]byte, 5)
		b[0] = ver
		binary.LittleEndian.PutUint32(b[1:5], card)
		return b
	}

	// Build a known-good patched payload with b=3, maxBW=6, n=3 (9 packed bits => 7 pad bits).
	buildValidPatched := func() []byte {
		raw := makeHeader(uint32PFORVersion, 64)
		raw = append(raw, 3, 6)                        // b=3, maxBW=6 (resBits=3, resBytes=1)
		raw = binary.LittleEndian.AppendUint16(raw, 2) // 2 patches
		// Low 3 bits: [1, 2, 3] => 001 | 010<<3 | 011<<6 = 0b0000_0000_1101_0001 (2 bytes)
		raw = append(raw, 0xD1, 0x00)
		// Patch 0: idx=0, res=2 => 1 | (2<<3) = 17
		raw = binary.LittleEndian.AppendUint16(raw, 0)
		raw = append(raw, 2)
		// Patch 1: idx=2, res=5 => 3 | (5<<3) = 43
		raw = binary.LittleEndian.AppendUint16(raw, 2)
		raw = append(raw, 5)
		return raw
	}
	// Sanity-check the fixture itself.
	if got, card, err := DecodeUint32PFOR(buildValidPatched(), 3); err != nil || card != 64 || !slices.Equal(got, []uint32{17, 2, 43}) {
		t.Fatalf("sanity check failed: got=(%v,%d,%v)", got, card, err)
	}

	tests := []struct {
		name string
		raw  []byte
		rows int
	}{
		{name: "empty_header", raw: nil, rows: 0},
		{name: "short_header_4", raw: []byte{1, 1, 0, 0}, rows: 0},
		{name: "invalid_version_0", raw: makeHeader(0, 1), rows: 0},
		{name: "invalid_version_3", raw: makeHeader(3, 1), rows: 0},
		{name: "cardinality_zero", raw: makeHeader(1, 0), rows: 0},
		{name: "cardinality_over_cap", raw: makeHeader(1, maxCodeCardinality+1), rows: 0},
		{name: "cardinality_max_uint32", raw: makeHeader(1, math.MaxUint32), rows: 0},
		{name: "rows_negative", raw: makeHeader(1, 1), rows: -1},
		{name: "rows_over_cap", raw: makeHeader(1, 1), rows: maxGranuleDecodeRows + 1},
		{name: "trailing_bytes_zero_rows", raw: append(makeHeader(1, 1), 0x00), rows: 0},
		{name: "trailing_bytes_nonzero_rows", raw: append(buildValidPatched(), 0x00), rows: 3},
		{name: "truncated_chunk_header", raw: append(makeHeader(1, 16), 3), rows: 3},
		{name: "b_gt_32", raw: append(makeHeader(1, 16), 33, 33), rows: 3},
		{name: "maxBW_gt_32", raw: append(makeHeader(1, 16), 32, 33), rows: 3},
		{name: "maxBW_lt_b", raw: append(makeHeader(1, 16), 8, 7), rows: 3},
		{name: "truncated_patch_count", raw: append(makeHeader(1, 16), 3, 6, 1), rows: 3},
		{name: "patch_count_zero_when_b_lt_maxBW", raw: func() []byte {
			r := makeHeader(1, 64)
			r = append(r, 3, 6, 0, 0, 0, 0)
			return r
		}(), rows: 3},
		{name: "patch_count_gt_chunk_len", raw: func() []byte {
			r := makeHeader(1, 64)
			r = append(r, 3, 6, 4, 0, 0, 0)
			return r
		}(), rows: 3},
		{name: "truncated_packed_payload", raw: buildValidPatched()[:len(buildValidPatched())-7], rows: 3},
		{name: "truncated_patch_array", raw: buildValidPatched()[:len(buildValidPatched())-1], rows: 3},
		{name: "nonzero_packed_pad_bit", raw: func() []byte {
			r := buildValidPatched()
			r[5+4+1] |= 0x02 // bit 9 is padding (3*3=9 bits)
			return r
		}(), rows: 3},
		{name: "patch_idx_oob", raw: func() []byte {
			r := buildValidPatched()
			binary.LittleEndian.PutUint16(r[5+4+2+3:5+4+2+5], 3) // idx == chunkLen
			return r
		}(), rows: 3},
		{name: "patch_idx_duplicate", raw: func() []byte {
			r := buildValidPatched()
			binary.LittleEndian.PutUint16(r[5+4+2+3:5+4+2+5], 0) // duplicate idx 0
			return r
		}(), rows: 3},
		{name: "patch_idx_out_of_order", raw: func() []byte {
			r := buildValidPatched()
			binary.LittleEndian.PutUint16(r[5+4+2:5+4+2+2], 2)
			binary.LittleEndian.PutUint16(r[5+4+2+3:5+4+2+5], 1)
			return r
		}(), rows: 3},
		{name: "patch_residual_zero", raw: func() []byte {
			r := buildValidPatched()
			r[5+4+2+2] = 0
			return r
		}(), rows: 3},
		{name: "patch_residual_nonzero_pad_bit", raw: func() []byte {
			r := buildValidPatched()
			r[5+4+2+2] = 0x08 // resBits=3 => valid residuals are 1..7
			return r
		}(), rows: 3},
		{name: "decoded_base_code_ge_cardinality", raw: func() []byte {
			r := makeHeader(1, 2)
			r = append(r, 2, 2, 0x02) // single row value=2 >= card=2
			return r
		}(), rows: 1},
		{name: "decoded_patched_code_ge_cardinality", raw: func() []byte {
			r := buildValidPatched()
			binary.LittleEndian.PutUint32(r[1:5], 43) // patch 1 decodes to 43 >= card=43
			return r
		}(), rows: 3},
		{name: "decoded_b32_max_uint32_ge_cardinality", raw: func() []byte {
			r := makeHeader(1, maxCodeCardinality)
			r = append(r, 32, 32)
			r = binary.LittleEndian.AppendUint32(r, math.MaxUint32)
			return r
		}(), rows: 1},
		{name: "decoded_b0_maxBW32_max_uint32_ge_cardinality", raw: func() []byte {
			r := makeHeader(1, maxCodeCardinality)
			r = append(r, 0, 32, 1, 0, 0, 0)
			r = binary.LittleEndian.AppendUint32(r, math.MaxUint32)
			return r
		}(), rows: 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := DecodeUint32PFOR(tc.raw, tc.rows); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestAssignFrequencyOrderedCodes(t *testing.T) {
	dict, codes, err := AssignFrequencyOrderedCodes(nil)
	if err != nil || dict != nil || codes != nil {
		t.Fatalf("empty input got (%v,%v,%v)", dict, codes, err)
	}

	// "z" appears 3x, "b" and "a" tie at 2x ("a" < "b" deterministically), "m" and "c" tie at 1x ("c" < "m").
	values := []string{"z", "b", "m", "a", "z", "b", "c", "a", "z"}
	dict, codes, err = AssignFrequencyOrderedCodes(values)
	if err != nil {
		t.Fatalf("AssignFrequencyOrderedCodes: %v", err)
	}
	wantDict := []string{"z", "a", "b", "c", "m"}
	if !slices.Equal(dict, wantDict) {
		t.Fatalf("dict=%v want %v", dict, wantDict)
	}
	for i, v := range values {
		if got := dict[codes[i]]; got != v {
			t.Fatalf("row %d decoded=%q want %q", i, got, v)
		}
	}

	// Permutation must produce identical frequency-ordered dictionary.
	rev := slices.Clone(values)
	slices.Reverse(rev)
	dict2, codes2, err := AssignFrequencyOrderedCodes(rev)
	if err != nil {
		t.Fatalf("AssignFrequencyOrderedCodes(rev): %v", err)
	}
	if !slices.Equal(dict2, wantDict) {
		t.Fatalf("permuted dict=%v want %v", dict2, wantDict)
	}
	for i, v := range rev {
		if dict2[codes2[i]] != v {
			t.Fatalf("rev row %d mismatch", i)
		}
	}

	// Round-trip frequency-ordered codes through Uint32PFOR.
	raw, err := EncodeUint32PFOR(codes, uint32(len(dict)))
	if err != nil {
		t.Fatalf("EncodeUint32PFOR: %v", err)
	}
	gotCodes, card, err := DecodeUint32PFOR(raw, len(codes))
	if err != nil || card != uint32(len(dict)) || !slices.Equal(gotCodes, codes) {
		t.Fatalf("round-trip mismatch card=%d err=%v", card, err)
	}
}

func TestUint32PFORSkewedDensityWin(t *testing.T) {
	const rows = 65536
	const card = 16384
	codes := makeSkewedDictCodes(rows, card, 1337)
	raw, err := EncodeUint32PFOR(codes, card)
	if err != nil {
		t.Fatalf("EncodeUint32PFOR: %v", err)
	}
	u32Bytes := rows * 4
	u16Bytes := rows * 2
	u8Bytes := rows
	ratioU32 := float64(u32Bytes) / float64(len(raw))
	ratioU16 := float64(u16Bytes) / float64(len(raw))
	ratioU8 := float64(u8Bytes) / float64(len(raw))
	t.Logf("rows=%d card=%d pfor=%d B (%.3f B/row) vs u32=%.2fx u16=%.2fx u8=%.2fx",
		rows, card, len(raw), float64(len(raw))/rows, ratioU32, ratioU16, ratioU8)
	if ratioU16 < 3.0 {
		t.Fatalf("Uint32PFOR ratio vs uint16 = %.2fx (raw=%d u16=%d), want >= 3.0x", ratioU16, len(raw), u16Bytes)
	}
}

func TestUint32PFORColumnPartRoundTrip(t *testing.T) {
	const (
		rows        = 2500 // 2 full granules (1024 each) + tail granule (452)
		cardinality = 4096
	)
	codes := makeSkewedDictCodes(rows, cardinality, 777)
	// Ensure a code near the upper bound is present in the tail granule.
	codes[rows-1] = cardinality - 1

	ids := make([]int64, rows)
	codeVals := make([]int64, rows)
	for i := range ids {
		ids[i] = int64(i + 1)
		codeVals[i] = int64(codes[i])
	}

	for _, comp := range []Compression{CompressionNone, CompressionZSTD} {
		t.Run(comp.String(), func(t *testing.T) {
			partBuilder, err := NewColumnPartBuilder(Options{
				SchemaVersion: 1,
				SchemaMode:    ColumnSchemaFixed,
				Columns: []ColumnDefinition{
					{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, StatsDisabled: true},
					{
						Name:        "url_code",
						Type:        ColumnTypeLowCardinalityCode,
						Encoding:    EncodingUint32PFOR,
						Compression: comp,
						Cardinality: cardinality,
					},
				},
				LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
				SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
				PartPolicy:        ColumnPartPolicy{RowsPerGranule: 1024},
			})
			if err != nil {
				t.Fatalf("NewColumnPartBuilder: %v", err)
			}
			part, err := partBuilder.Build(1, Batch{
				Rows: rows,
				Columns: map[string][]int64{
					"id":       ids,
					"url_code": codeVals,
				},
			})
			if err != nil {
				t.Fatalf("partBuilder.Build: %v", err)
			}
			col, ok := part.Columns["url_code"]
			if !ok {
				t.Fatal("missing url_code column")
			}
			if col.Definition.Encoding != EncodingUint32PFOR {
				t.Fatalf("column encoding=%s want %s", col.Definition.Encoding, EncodingUint32PFOR)
			}
			if len(col.Blocks) != 3 {
				t.Fatalf("blocks=%d want 3 (1024, 1024, 452)", len(col.Blocks))
			}

			// Verify full TCS1 image round-trip and layout contract certification.
			image, err := BuildColumnPartImage(part, ColumnPartImageOptions{
				LayoutLogicalTypes: map[string]string{
					"id":       "int64",
					"url_code": "string",
				},
			})
			if err != nil {
				t.Fatalf("BuildColumnPartImage: %v", err)
			}
			encoded, _, err := EncodeTCS1ColumnPartImage(image)
			if err != nil {
				t.Fatalf("EncodeTCS1ColumnPartImage: %v", err)
			}
			reopenedImage, _, err := DecodeTCS1ColumnPartImage(encoded)
			if err != nil {
				t.Fatalf("DecodeTCS1ColumnPartImage: %v", err)
			}
			decoded, err := ColumnPartFromImage(reopenedImage)
			if err != nil {
				t.Fatalf("ColumnPartFromImage: %v", err)
			}
			decodedCol := decoded.Columns["url_code"]
			if decodedCol.Definition.Encoding != EncodingUint32PFOR {
				t.Fatalf("decoded encoding=%s want %s", decodedCol.Definition.Encoding, EncodingUint32PFOR)
			}

			// Verify DecodeUint32CodesInto decodes every granule including the tail.
			var reader GranuleReader
			var dst []uint32
			var gotCodes []uint32
			for _, blk := range decodedCol.Blocks {
				if blk.Granule.Encoding != EncodingUint32PFOR {
					t.Fatalf("block encoding=%s want %s", blk.Granule.Encoding, EncodingUint32PFOR)
				}
				var err error
				dst, err = reader.DecodeUint32CodesInto(dst[:0], blk.Granule)
				if err != nil {
					t.Fatalf("DecodeUint32CodesInto: %v", err)
				}
				gotCodes = append(gotCodes, dst...)
			}
			if !slices.Equal(gotCodes, codes) {
				t.Fatal("ColumnPart round-tripped codes mismatch")
			}

			// Verify fail-closed rejection on out-of-range cardinality when building.
			badBuilder, err := NewColumnPartBuilder(Options{
				SchemaVersion: 1,
				SchemaMode:    ColumnSchemaFixed,
				Columns: []ColumnDefinition{
					{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64, StatsDisabled: true},
					{
						Name:        "url_code",
						Type:        ColumnTypeLowCardinalityCode,
						Encoding:    EncodingUint32PFOR,
						Compression: comp,
						Cardinality: cardinality - 1, // codes[rows-1] == cardinality-1 is OOB
					},
				},
				LogicalPrimaryKey: LogicalPrimaryKey{Columns: []string{"id"}},
				SortKey:           SortKey{Columns: []SortKeyColumn{{Column: "id"}}},
				PartPolicy:        ColumnPartPolicy{RowsPerGranule: 1024},
			})
			if err != nil {
				t.Fatalf("NewColumnPartBuilder(bad): %v", err)
			}
			if _, err := badBuilder.Build(2, Batch{
				Rows: rows,
				Columns: map[string][]int64{
					"id":       ids,
					"url_code": codeVals,
				},
			}); err == nil {
				t.Fatal("expected error when code >= cardinality in ColumnPartBuilder")
			}
		})
	}

	// Verify GranuleBuilder + GranuleReader fail closed on corrupt payload & bad cardinality.
	gb := NewGranuleBuilder(Config{Encoding: EncodingUint32PFOR, Compression: CompressionNone})
	if _, err := gb.BuildUint32Codes([]uint32{0}, maxCodeCardinality+1); err == nil {
		t.Fatal("expected error for cardinality > maxCodeCardinality")
	}
	if _, err := gb.BuildUint32Codes([]uint32{5}, 5); err == nil {
		t.Fatal("expected error for code >= cardinality")
	}
	g, err := gb.BuildUint32Codes([]uint32{1, 2, 3}, 4)
	if err != nil {
		t.Fatalf("BuildUint32Codes: %v", err)
	}
	if g.Encoding != EncodingUint32PFOR {
		t.Fatalf("granule encoding=%s want %s", g.Encoding, EncodingUint32PFOR)
	}
	corrupt := g
	corrupt.Payload = slices.Clone(g.Payload)
	binary.LittleEndian.PutUint32(corrupt.Payload[1:5], 2) // header cardinality=2 < code 3
	var gr GranuleReader
	if _, err := gr.DecodeUint32CodesInto(nil, corrupt); err == nil {
		t.Fatal("expected DecodeUint32CodesInto error on code >= header cardinality")
	}

	// Verify DecodeInt64At parity for EncodingUint32PFOR and fail-closed on corrupt payload.
	for row, want := range []int64{1, 2, 3} {
		got, err := gr.DecodeInt64At(g, row)
		if err != nil {
			t.Fatalf("DecodeInt64At(row=%d): %v", row, err)
		}
		if got != want {
			t.Fatalf("DecodeInt64At(row=%d)=%d want %d", row, got, want)
		}
	}
	if _, err := gr.DecodeInt64At(corrupt, 0); err == nil {
		t.Fatal("expected DecodeInt64At error on corrupt PFOR payload")
	}
}

func TestUint32PFORAggregateRejectsMisinterpretation(t *testing.T) {
	// Six copies of code 1 with cardinality 64: if misparsed as legacy
	// EncodingLowCardinalityUint32, the 5-byte PFOR header + 1-byte packed body
	// silently decodes as [0, 0, 0, 1, 1, 63] (distinct=3, wrong counts).
	codes := []uint32{1, 1, 1, 1, 1, 1}
	gb := NewGranuleBuilder(Config{Encoding: EncodingUint32PFOR, Compression: CompressionNone})
	g, err := gb.BuildUint32Codes(codes, 64)
	if err != nil {
		t.Fatalf("BuildUint32Codes: %v", err)
	}
	var arena AggregateArena
	for _, card := range []uint32{64, 0} {
		counts, err := arena.GroupedCountCodes([]EncodedGranule{g}, card)
		if err != nil {
			t.Fatalf("GroupedCountCodes(card=%d): %v", card, err)
		}
		if len(counts) != 64 {
			t.Fatalf("GroupedCountCodes(card=%d) len=%d want 64", card, len(counts))
		}
		for code, got := range counts {
			want := uint64(0)
			if code == 1 {
				want = 6
			}
			if got != want {
				t.Fatalf("GroupedCountCodes(card=%d) counts[%d]=%d want %d", card, code, got, want)
			}
		}
		distinct, err := arena.ExactDistinctCodes([]EncodedGranule{g}, card)
		if err != nil {
			t.Fatalf("ExactDistinctCodes(card=%d): %v", card, err)
		}
		if distinct != 1 {
			t.Fatalf("ExactDistinctCodes(card=%d)=%d want 1", card, distinct)
		}
	}
}

func BenchmarkUint32PFOR(b *testing.B) {
	const rows = 524288
	const card = 16384
	codes := makeSkewedDictCodes(rows, card, 2026)

	pforRaw, err := EncodeUint32PFOR(codes, card)
	if err != nil {
		b.Fatalf("EncodeUint32PFOR: %v", err)
	}
	b.Logf("rows=%d card=%d pfor=%dB (%.3f B/row) vs u32=%dB (%.2fx) vs u16=%dB (%.2fx) vs u8=%dB (%.2fx)",
		rows, card, len(pforRaw), float64(len(pforRaw))/rows,
		rows*4, float64(rows*4)/float64(len(pforRaw)),
		rows*2, float64(rows*2)/float64(len(pforRaw)),
		rows, float64(rows)/float64(len(pforRaw)))

	b.Run("Encode", func(b *testing.B) {
		dst := make([]byte, 0, len(pforRaw)+1024)
		b.SetBytes(int64(rows * 4))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var err error
			dst, err = EncodeUint32PFORInto(dst[:0], codes, card)
			if err != nil {
				b.Fatal(err)
			}
		}
		b.ReportMetric(float64(len(dst))/float64(rows), "B/row")
		b.ReportMetric(float64(rows*4)/float64(len(dst)), "ratio_vs_u32")
		b.ReportMetric(float64(rows*2)/float64(len(dst)), "ratio_vs_u16")
		b.ReportMetric(float64(rows)/float64(len(dst)), "ratio_vs_u8")
	})

	b.Run("Decode", func(b *testing.B) {
		out := make([]uint32, rows)
		b.SetBytes(int64(rows * 4))
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var err error
			out, _, err = DecodeUint32PFORInto(out[:0], pforRaw, rows)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
