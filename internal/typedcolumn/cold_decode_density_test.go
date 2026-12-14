package typedcolumn

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"sync"
	"testing"

	"github.com/tree-db/compress/zstd"
)

func referenceUnpackDeltaVarints(out []int64, raw []byte, rows int) error {
	if rows == 0 {
		if len(raw) != 0 {
			return errTrailingDeltaBytes()
		}
		return nil
	}
	pos := 0
	for i := 0; i < rows; i++ {
		if pos >= len(raw) {
			return errMalformedDeltaVarint()
		}
		u, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return errMalformedDeltaVarint()
		}
		out[i] = unzigzag(u)
		pos += n
	}
	if pos != len(raw) {
		return errTrailingDeltaBytes()
	}
	return nil
}

func encodeTestDeltaVarints(deltas []int64) []byte {
	buf := make([]byte, 0, len(deltas)*2)
	for _, d := range deltas {
		buf = appendZigzagVarint(buf, d)
	}
	return buf
}

func TestUnpackDeltaVarintsEdgeCasesAndParity(t *testing.T) {
	rng := rand.New(rand.NewSource(8201))

	// 1. All-1-byte exact streams across lengths 0..64 and 8192 (covering SWAR 8x + scalar tail).
	for _, rows := range []int{0, 1, 2, 3, 7, 8, 9, 15, 16, 17, 31, 32, 33, 64, 8192} {
		deltas := make([]int64, rows)
		for i := range deltas {
			deltas[i] = int64(rng.Intn(128) - 64) // [-64, 63] => exact 1-byte zigzag
		}
		raw := encodeTestDeltaVarints(deltas)
		if len(raw) != rows {
			t.Fatalf("rows=%d expected len(raw)=%d got %d", rows, rows, len(raw))
		}
		for _, dd := range []bool{false, true} {
			got := make([]int64, rows)
			if err := unpackDeltaVarints(got, raw, rows, dd); err != nil {
				t.Fatalf("rows=%d dd=%v err=%v", rows, dd, err)
			}
			for i := range deltas {
				if got[i] != deltas[i] {
					t.Fatalf("rows=%d dd=%v idx=%d got=%d want=%d", rows, dd, i, got[i], deltas[i])
				}
			}
		}
	}

	// 2. Mixed widths: runs of 8x1B, 4x1B, 4x2B, single 1/2/3/4/5/6/7/8/9/10B, extreme int64s.
	patterns := []struct {
		name   string
		deltas []int64
	}{
		{
			name: "all_widths_and_extremes",
			deltas: []int64{
				0, -1, 1, -64, 63, // 1-byte
				64, -65, 8191, -8192, // 2-byte
				8192, -8193, (1 << 20) - 1, -(1 << 20), // 3-byte
				1 << 20, -(1 << 20) - 1, (1 << 27) - 1, -(1 << 27), // 4-byte
				1 << 27, -(1 << 27) - 1, (1 << 34) - 1, -(1 << 34), // 5-byte
				1 << 34, -(1 << 34) - 1, // 6-byte
				1 << 41, -(1 << 41) - 1, // 7-byte
				1 << 48, -(1 << 48) - 1, // 8-byte
				1 << 55, -(1 << 55) - 1, // 9-byte
				math.MaxInt64, math.MinInt64, // 10-byte
				// Tail with 1B + 2B + 1B
				5, -5, 1000, -1000, 0,
			},
		},
		{
			name: "runs_2byte_and_1byte",
			deltas: func() []int64 {
				out := make([]int64, 0, 512)
				for i := 0; i < 16; i++ {
					out = append(out, int64(i-8)) // 16x 1B
				}
				for i := 0; i < 20; i++ {
					out = append(out, int64(100+i*17)) // 20x 2B (hits 4x2B SWAR)
				}
				for i := 0; i < 5; i++ {
					out = append(out, int64(i)) // 4x1B + 1x1B
				}
				out = append(out, 50000, -70000, 1<<24, -(1 << 30), math.MinInt64, math.MaxInt64)
				for i := 0; i < 9; i++ {
					out = append(out, int64(-i))
				}
				return out
			}(),
		},
		{
			name: "random_mixed_8192",
			deltas: func() []int64 {
				out := make([]int64, 8192)
				for i := range out {
					switch rng.Intn(10) {
					case 0, 1, 2, 3, 4:
						out[i] = int64(rng.Intn(127) - 63)
					case 5, 6, 7:
						out[i] = int64(rng.Intn(16000) - 8000)
					case 8:
						out[i] = int64(rng.Intn(2_000_000) - 1_000_000)
					default:
						out[i] = rng.Int63() - (1 << 62)
					}
				}
				return out
			}(),
		},
	}

	for _, tc := range patterns {
		t.Run(tc.name, func(t *testing.T) {
			raw := encodeTestDeltaVarints(tc.deltas)
			want := make([]int64, len(tc.deltas))
			if err := referenceUnpackDeltaVarints(want, raw, len(tc.deltas)); err != nil {
				t.Fatalf("reference failed: %v", err)
			}
			for _, dd := range []bool{false, true} {
				got := make([]int64, len(tc.deltas))
				if err := unpackDeltaVarints(got, raw, len(tc.deltas), dd); err != nil {
					t.Fatalf("dd=%v err=%v", dd, err)
				}
				for i := range want {
					if got[i] != want[i] {
						t.Fatalf("dd=%v idx=%d got=%d want=%d", dd, i, got[i], want[i])
					}
				}
			}
		})
	}

	// 3. Error cases: malformed, truncated, overflow, trailing bytes.
	errCases := []struct {
		name string
		raw  []byte
		rows int
	}{
		{name: "zero_rows_trailing", raw: []byte{0x00}, rows: 0},
		{name: "fewer_bytes_than_rows", raw: []byte{0x00, 0x02}, rows: 3},
		{name: "all1byte_high_bit_set_in_word", raw: []byte{0, 1, 2, 3, 4, 5, 6, 0x80}, rows: 8},
		{name: "all1byte_high_bit_set_in_tail", raw: []byte{0, 1, 2, 0x80}, rows: 4},
		{name: "truncated_multibyte_in_bulk", raw: []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80}, rows: 1},
		{name: "overflow_10byte_varint", raw: []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02}, rows: 1},
		{name: "trailing_bytes_after_rows", raw: []byte{0x02, 0x04, 0x06}, rows: 2},
		{name: "truncated_tail", raw: []byte{0x02, 0x80, 0x80}, rows: 2},
	}
	for _, tc := range errCases {
		t.Run("err_"+tc.name, func(t *testing.T) {
			out := make([]int64, tc.rows)
			for _, dd := range []bool{false, true} {
				if err := unpackDeltaVarints(out, tc.raw, tc.rows, dd); err == nil {
					t.Fatalf("dd=%v expected error for %s", dd, tc.name)
				}
			}
		})
	}
}

func TestDecodeIndexedDenseColumnBlockOwnedParity(t *testing.T) {
	// Cover every length bucket in copyDenseDictEntry (0, 1..3, 4..7, 8..16, 17..32, >32)
	// plus UTF-8 non-ASCII strings.
	lengths := []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 12, 15, 16, 17, 20, 24, 31, 32, 33, 48, 64, 128, 300}
	entries := make([]string, 0, len(lengths)*2+2)
	for i, n := range lengths {
		var b strings.Builder
		b.Grow(n)
		for k := 0; k < n; k++ {
			b.WriteByte(byte('a' + (i+k)%26))
		}
		entries = append(entries, fmt.Sprintf("v%02d_%s", i, b.String())[:n])
	}
	// Ensure exact length-0..3 entries and unique strings.
	unique := make([]string, 0, len(lengths)+2)
	seen := make(map[string]struct{})
	for i, n := range lengths {
		var s string
		if n == 0 {
			s = ""
		} else {
			buf := make([]byte, n)
			for k := 0; k < n; k++ {
				buf[k] = byte('a' + (i*7+k)%26)
			}
			buf[0] = byte('A' + i%26)
			s = string(buf)
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		unique = append(unique, s)
	}
	unique = append(unique, "https://example.com/path/héllo-world?q=1&b=2")

	var enc columnPartImageEncoder
	for _, s := range unique {
		enc.str(s)
	}
	rawBlock := enc.bytes()

	modes := []struct {
		name string
		mode DictionaryDecodeMode
	}{
		{name: "flat_only", mode: DictionaryDecodeMode{FlatValuesByCode: true}},
		{name: "flat_skip_utf8", mode: DictionaryDecodeMode{FlatValuesByCode: true, SkipUTF8Validation: true}},
		{name: "forward_only", mode: DictionaryDecodeMode{Forward: true}},
		{name: "values_by_code", mode: DictionaryDecodeMode{ValuesByCode: true}},
		{name: "all_modes", mode: DictionaryDecodeMode{Forward: true, Reverse: true, ValuesByCode: true, FlatValuesByCode: true}},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			for _, owned := range []bool{false, true} {
				blockCopy := make([]byte, len(rawBlock), len(rawBlock)+32)
				copy(blockCopy, rawBlock)
				out := DecodedDictionaries{
					Forward:          make(map[string]map[string]int64),
					Reverse:          make(map[string]map[int64]string),
					ValuesByCode:     make(map[string][]string),
					FlatValuesByCode: make(map[string]FlatDictionary),
				}
				consumed, err := decodeIndexedDenseColumnBlockForModeOwned("url", blockCopy, len(unique), tc.mode, owned, &out)
				if err != nil {
					t.Fatalf("owned=%v err=%v", owned, err)
				}
				if owned && !consumed {
					t.Fatalf("expected owned dense block with bounded slack to be consumed in-place")
				}
				if !owned && consumed {
					t.Fatalf("non-owned block must never be consumed in-place")
				}
				if !owned && !bytes.Equal(blockCopy, rawBlock) {
					t.Fatalf("non-owned block was mutated")
				}
				if tc.mode.FlatValuesByCode {
					flat := out.FlatValuesByCode["url"]
					if flat.Len() != len(unique) {
						t.Fatalf("owned=%v flat len=%d want %d", owned, flat.Len(), len(unique))
					}
					for code, want := range unique {
						got := string(flat.Arena[flat.Offsets[code]:flat.Offsets[code+1]])
						if got != want {
							t.Fatalf("owned=%v code=%d got=%q want=%q", owned, code, got, want)
						}
					}
				}
				if tc.mode.Forward {
					fwd := out.Forward["url"]
					for code, want := range unique {
						if gotCode, ok := fwd[want]; !ok || gotCode != int64(code) {
							t.Fatalf("owned=%v forward[%q]=(%d,%v) want (%d,true)", owned, want, gotCode, ok, code)
						}
					}
				}
				if tc.mode.ValuesByCode {
					vals := out.ValuesByCode["url"]
					for code, want := range unique {
						if vals[code] != want {
							t.Fatalf("owned=%v valuesByCode[%d]=%q want %q", owned, code, vals[code], want)
						}
					}
				}
			}
		})
	}

	// Excess-slack owned block must NOT pin huge backing array.
	t.Run("owned_high_slack_allocates_exact", func(t *testing.T) {
		huge := make([]byte, len(rawBlock), len(rawBlock)+256<<10)
		copy(huge, rawBlock)
		out := DecodedDictionaries{
			FlatValuesByCode: make(map[string]FlatDictionary),
		}
		consumed, err := decodeIndexedDenseColumnBlockForModeOwned("url", huge, len(unique), DictionaryDecodeMode{FlatValuesByCode: true}, true, &out)
		if err != nil {
			t.Fatalf("err=%v", err)
		}
		if consumed {
			t.Fatalf("expected high-slack owned block to allocate exact arena instead of pinning excess capacity")
		}
	})
}

func TestDecodeZstdPayloadLargePooledParallel(t *testing.T) {
	// > zstdDecoderRingMaxMemory (8 MiB) exercises zstdLargeDecoderPool across 16 workers.
	const rawSize = (9 << 20) + 123
	raw := bytes.Repeat([]byte("https://analytics.example.org/events/v1/click?site=42&ref=search&session=abcdef0123456789\n"), rawSize/88+1)[:rawSize]

	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1), zstd.WithEncoderCRC(false))
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	payload := enc.EncodeAll(raw, nil)
	_ = enc.Close()

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iter := 0; iter < 2; iter++ {
				out, derr := decodeZstdPayload("large-dict", payload, rawSize, nil)
				if derr != nil {
					errCh <- derr
					return
				}
				if len(out) != rawSize || out[0] != raw[0] || out[rawSize-1] != raw[rawSize-1] {
					errCh <- fmt.Errorf("decoded mismatch len=%d", len(out))
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for derr := range errCh {
		t.Fatalf("parallel large zstd decode: %v", derr)
	}
}

func buildRealisticMixedAnalyticsPart(tb testing.TB, rows int, profile AutoCodecProfile) (ColumnPartImage, map[string]map[string]int64, int) {
	tb.Helper()
	rng := rand.New(rand.NewSource(8202))

	pk := make([]int64, rows)
	eventTime := make([]int64, rows)
	counterID := make([]int64, rows)
	regionID := make([]int64, rows)
	clientIP := make([]int64, rows)
	urlCodes := make([]int64, rows)
	refCodes := make([]int64, rows)
	titleCodes := make([]int64, rows)

	const numDomains = 120
	domains := make([]string, numDomains)
	for i := range domains {
		domains[i] = fmt.Sprintf("shop-%03d.analytics-demo.example.com", i)
	}
	categories := []string{"electronics", "books", "home-garden", "sports", "automotive", "music", "fashion", "travel"}
	words := []string{"review", "compare", "best", "guide", "discount", "wireless", "portable", "premium", "edition", "2026"}

	urlDict := make(map[string]int64, rows/3)
	refDict := make(map[string]int64, rows/5)
	titleDict := make(map[string]int64, rows/4)
	intern := func(m map[string]int64, s string) int64 {
		if code, ok := m[s]; ok {
			return code
		}
		code := int64(len(m))
		m[s] = code
		return code
	}

	curCounter := int64(1000)
	curTime := int64(1735689600)
	for i := 0; i < rows; i++ {
		pk[i] = int64(i + 1)
		if i%512 == 0 {
			curCounter += int64(1 + rng.Intn(7))
		}
		counterID[i] = curCounter
		curTime += int64(rng.Intn(5))
		eventTime[i] = curTime
		regionID[i] = int64(1 + rng.Intn(250))
		// Semi-structured IPs with /16 locality + jitter (compresses well with ZSTD Better vs MinLZ).
		clientIP[i] = int64((192 << 24) | (168 << 16) | (rng.Intn(64) << 8) | rng.Intn(256))

		dom := domains[int(curCounter)%numDomains]
		cat := categories[rng.Intn(len(categories))]
		itemID := rng.Intn(rows / 3)
		url := fmt.Sprintf("https://%s/%s/item/%06d?utm_source=search&utm_medium=cpc&ref=%03d", dom, cat, itemID, rng.Intn(40))
		ref := fmt.Sprintf("https://search.example.net/results?q=%s+%s&page=%d&site=%s", words[rng.Intn(len(words))], cat, 1+rng.Intn(5), dom)
		title := fmt.Sprintf("%s %s %s — %s #%05d", words[rng.Intn(len(words))], words[rng.Intn(len(words))], cat, dom, itemID%8000)

		urlCodes[i] = intern(urlDict, url)
		refCodes[i] = intern(refDict, ref)
		titleCodes[i] = intern(titleDict, title)
	}

	dicts := map[string]map[string]int64{
		"url":     urlDict,
		"referer": refDict,
		"title":   titleDict,
	}

	opts := Options{
		SchemaVersion: 1,
		LogicalPrimaryKey: LogicalPrimaryKey{
			Columns: []string{"id"},
		},
		SortKey: SortKey{
			Columns: []SortKeyColumn{{Column: "counter_id"}, {Column: "event_time"}},
		},
		PartPolicy: ColumnPartPolicy{
			RowsPerGranule:           4096,
			DefaultCodecBlockRows:    4096,
			OmitContiguousLocatorMap: true,
		},
		Compression: ColumnCompressionPolicy{
			AutoCodec:        true,
			AutoCodecOptions: AutoCodecOptions{Profile: profile},
		},
		Columns: []ColumnDefinition{
			{Name: "id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "counter_id", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "event_time", Type: ColumnTypeInt64, Encoding: EncodingDeltaVarint},
			{Name: "region_id", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
			{Name: "client_ip", Type: ColumnTypeInt64, Encoding: EncodingRawInt64},
			{Name: "url", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Cardinality: uint32(len(urlDict))},
			{Name: "referer", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Cardinality: uint32(len(refDict))},
			{Name: "title", Type: ColumnTypeLowCardinalityCode, Encoding: EncodingLowCardinalityUint32, Cardinality: uint32(len(titleDict))},
		},
	}

	builder, err := NewColumnPartBuilder(opts)
	if err != nil {
		tb.Fatalf("NewColumnPartBuilder: %v", err)
	}
	part, err := builder.Build(1, Batch{
		Rows: rows,
		Columns: map[string][]int64{
			"id":         pk,
			"counter_id": counterID,
			"event_time": eventTime,
			"region_id":  regionID,
			"client_ip":  clientIP,
			"url":        urlCodes,
			"referer":    refCodes,
			"title":      titleCodes,
		},
	})
	if err != nil {
		tb.Fatalf("Build: %v", err)
	}

	img, err := BuildColumnPartImage(part, ColumnPartImageOptions{
		Dictionaries:              dicts,
		SectionAutoCodec:          true,
		SectionAutoCodecOptions:   AutoCodecOptions{Profile: profile},
		PerColumnDictionaryBlocks: true,
	})
	if err != nil {
		tb.Fatalf("BuildColumnPartImage: %v", err)
	}
	dictBytes := 0
	for _, sec := range img.Sections {
		if sec.Kind == ColumnPartImageSectionDictionaries {
			dictBytes += sec.Length
		}
	}
	return img, dicts, dictBytes
}

func TestAutoCodecDensityMultiBlockPartSmallerThanBalanced(t *testing.T) {
	const rows = 65536
	balancedImg, dicts, balancedDictBytes := buildRealisticMixedAnalyticsPart(t, rows, AutoCodecBalanced)
	densityImg, _, densityDictBytes := buildRealisticMixedAnalyticsPart(t, rows, AutoCodecDensity)

	if balancedImg.AutoCodecProfile != AutoCodecBalanced.String() {
		t.Fatalf("balanced AutoCodecProfile=%q want %q", balancedImg.AutoCodecProfile, AutoCodecBalanced.String())
	}
	if densityImg.AutoCodecProfile != AutoCodecDensity.String() {
		t.Fatalf("density AutoCodecProfile=%q want %q", densityImg.AutoCodecProfile, AutoCodecDensity.String())
	}

	// Verify round-trip decoding of density image (both columns and per-column dictionaries).
	parsed, err := ParseColumnPartImage(densityImg.Bytes)
	if err != nil {
		t.Fatalf("ParseColumnPartImage(density): %v", err)
	}
	decodedDicts, err := parsed.DictionariesForModes(map[string]DictionaryDecodeMode{
		"url":     {FlatValuesByCode: true},
		"referer": {FlatValuesByCode: true},
		"title":   {FlatValuesByCode: true},
	})
	if err != nil {
		t.Fatalf("DictionariesForModes(density): %v", err)
	}
	for name, orig := range dicts {
		flat := decodedDicts.FlatValuesByCode[name]
		if flat.Len() != len(orig) {
			t.Fatalf("dict %s len=%d want %d", name, flat.Len(), len(orig))
		}
	}

	savedTotal := float64(len(balancedImg.Bytes)-len(densityImg.Bytes)) * 100.0 / float64(len(balancedImg.Bytes))
	savedDict := float64(balancedDictBytes-densityDictBytes) * 100.0 / float64(balancedDictBytes)
	t.Logf("65536-row realistic mixed part: balanced=%dB (dict=%dB) vs density=%dB (dict=%dB) => total -%.2f%%, dict -%.2f%%",
		len(balancedImg.Bytes), balancedDictBytes, len(densityImg.Bytes), densityDictBytes, savedTotal, savedDict)

	if len(densityImg.Bytes) >= len(balancedImg.Bytes) {
		t.Fatalf("expected AutoCodecDensity image (%dB) < AutoCodecBalanced image (%dB)", len(densityImg.Bytes), len(balancedImg.Bytes))
	}
	if densityDictBytes >= balancedDictBytes {
		t.Fatalf("expected AutoCodecDensity dict bytes (%dB) < AutoCodecBalanced dict bytes (%dB)", densityDictBytes, balancedDictBytes)
	}
}

func BenchmarkUnpackDeltaVarints(b *testing.B) {
	const rows = 8192
	makeCase := func(kind string) []byte {
		rng := rand.New(rand.NewSource(8203))
		deltas := make([]int64, rows)
		switch kind {
		case "All1Byte":
			for i := range deltas {
				deltas[i] = int64(rng.Intn(10)) // sorted timestamps/counters
			}
		case "Mixed1And2Byte":
			for i := range deltas {
				if rng.Intn(10) < 8 {
					deltas[i] = int64(rng.Intn(60) - 30)
				} else {
					deltas[i] = int64(rng.Intn(8000) - 4000)
				}
			}
		case "Runs2Byte":
			for i := range deltas {
				deltas[i] = int64(200 + rng.Intn(4000))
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

	for _, kind := range []string{"All1Byte", "Mixed1And2Byte", "Runs2Byte", "Mixed1To5Byte"} {
		raw := makeCase(kind)
		out := make([]int64, rows)
		b.Run(kind, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := unpackDeltaVarints(out, raw, rows, false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkColdDecodeIndexedDenseDict(b *testing.B) {
	img, dicts, _ := buildRealisticMixedAnalyticsPart(b, 65536, AutoCodecDensity)
	parsed, err := ParseColumnPartImage(img.Bytes)
	if err != nil {
		b.Fatalf("ParseColumnPartImage: %v", err)
	}

	// Build raw dense URL block for isolated microbenchmark of decodeIndexedDenseColumnBlockForMode.
	urlVals := make([]string, len(dicts["url"]))
	for s, code := range dicts["url"] {
		urlVals[code] = s
	}
	var enc columnPartImageEncoder
	for _, s := range urlVals {
		enc.str(s)
	}
	rawURLBlock := enc.bytes()

	// Short strings (<= 32B) dictionary block.
	const shortEntries = 16384
	var shortEnc columnPartImageEncoder
	for i := 0; i < shortEntries; i++ {
		shortEnc.str(fmt.Sprintf("search-term-%06d", i))
	}
	rawShortBlock := shortEnc.bytes()

	b.Run("FlatOnly_URLs_NonOwned", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(rawURLBlock)))
		mode := DictionaryDecodeMode{FlatValuesByCode: true, SkipUTF8Validation: true}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := DecodedDictionaries{FlatValuesByCode: make(map[string]FlatDictionary, 1)}
			if err := decodeIndexedDenseColumnBlockForMode("url", rawURLBlock, len(urlVals), mode, &out); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("FlatOnly_ShortStrings_NonOwned", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(rawShortBlock)))
		mode := DictionaryDecodeMode{FlatValuesByCode: true, SkipUTF8Validation: true}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out := DecodedDictionaries{FlatValuesByCode: make(map[string]FlatDictionary, 1)}
			if err := decodeIndexedDenseColumnBlockForMode("term", rawShortBlock, shortEntries, mode, &out); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("FullZSTDDictDecode_URL_FlatOnly", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(rawURLBlock)))
		modes := map[string]DictionaryDecodeMode{
			"url": {FlatValuesByCode: true, SkipUTF8Validation: true},
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := parsed.DictionariesForModes(modes); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("FullZSTDDictDecode_URL_Parallel16", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(rawURLBlock)))
		modes := map[string]DictionaryDecodeMode{
			"url": {FlatValuesByCode: true, SkipUTF8Validation: true},
		}
		b.SetParallelism(16)
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := parsed.DictionariesForModes(modes); err != nil {
					b.Fatal(err)
				}
			}
		})
	})
}

func BenchmarkAutoCodecPartImageDensityVsBalanced(b *testing.B) {
	for _, tc := range []struct {
		name    string
		profile AutoCodecProfile
	}{
		{name: "Balanced", profile: AutoCodecBalanced},
		{name: "Density", profile: AutoCodecDensity},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var lastBytes, lastDictBytes int
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				img, _, dictBytes := buildRealisticMixedAnalyticsPart(b, 32768, tc.profile)
				lastBytes = len(img.Bytes)
				lastDictBytes = dictBytes
			}
			b.ReportMetric(float64(lastBytes), "image_bytes")
			b.ReportMetric(float64(lastDictBytes), "dict_bytes")
		})
	}
}
