package query

import (
	"fmt"
	"testing"

	"treedb.dev/collections"
)

func TestRadixA9_DateTruncAndExtractParity(t *testing.T) {
	samples := []string{
		"",
		"2013-07-15 00:00:00",
		"2013-07-15 00:00:01",
		"2013-07-15 12:34:56",
		"2013-07-15 23:59:59",
		"2013-07-15 23:59:59.123456",
		"2013-07-15 23:59:59Z",
		"2013-07-15 23:59:59+02:00",
		"2013-07-15 23:59:59-0530",
		"2013-07-16 01:02:03",
		"2013-07-16",
		"2013-07-16 04:05:06",
		"2013-08-01 00:00:00",
		"2013-08-01 00:00:01",
		"2024-02-28 23:59:59",
		"2024-02-29 00:00:00",
		"2024-02-29 12:00:00",
		"2024-03-01 00:00:00",
		"2000-02-29 06:07:08",
		"1900-02-29 06:07:08", // invalid leap day
		"2013-07-15 24:00:00", // invalid hour
		"2013-07-15 12:60:00", // invalid minute
		"2013-07-15 12:34:60", // invalid second
		"2013-07-15 12:34:56.",
		"2013-07-15 12:34:56X",
		"not-a-date",
		"2013-07-15 12:34:56", // repeat hit
	}

	buildDictBytes := func(entries []string) *collections.ProjectedColumnSlice {
		bs := make([][]byte, len(entries))
		for i, s := range entries {
			bs[i] = []byte(s)
		}
		return &collections.ProjectedColumnSlice{
			Kind:      collections.ProjectedColumnString,
			DictBytes: bs,
		}
	}
	buildFlatDict := func(entries []string) *collections.ProjectedColumnSlice {
		var arena []byte
		offs := make([]uint32, len(entries)+1)
		for i, s := range entries {
			arena = append(arena, s...)
			offs[i+1] = uint32(len(arena))
		}
		return &collections.ProjectedColumnSlice{
			Kind:        collections.ProjectedColumnString,
			DictArena:   arena,
			DictOffsets: offs,
		}
	}
	buildStringDict := func(entries []string) *collections.ProjectedColumnSlice {
		return &collections.ProjectedColumnSlice{
			Kind: collections.ProjectedColumnString,
			Dict: append([]string(nil), entries...),
		}
	}

	tUnits := []dateTruncUnit{
		dateUnitYear,
		dateUnitMonth,
		dateUnitDay,
		dateUnitHour,
		dateUnitMinute,
		dateUnitSecond,
	}

	for _, unit := range tUnits {
		// Valid subset (no invalid / 'T' entries)
		validSamples := []string{
			"",
			"2013-07-15 00:00:00",
			"2013-07-15 00:00:01",
			"2013-07-15 12:34:56",
			"2013-07-15 23:59:59",
			"2013-07-15 23:59:59.123456",
			"2013-07-15 23:59:59Z",
			"2013-07-15 23:59:59+02:00",
			"2013-07-15 23:59:59-0530",
			"2013-07-16 01:02:03",
			"2013-07-16",
			"2013-07-16 04:05:06",
			"2013-08-01 00:00:00",
			"2013-08-01 00:00:01",
			"2024-02-28 23:59:59",
			"2024-02-29 00:00:00",
			"2024-02-29 12:00:00",
			"2024-03-01 00:00:00",
			"2000-02-29 06:07:08",
			"2000-02-29 07:08:09",
		}
		for _, mode := range []struct {
			name string
			col  *collections.ProjectedColumnSlice
		}{
			{"DictBytes", buildDictBytes(validSamples)},
			{"FlatDict", buildFlatDict(validSamples)},
			{"Dict", buildStringDict(validSamples)},
		} {
			var vals []int64
			var nulls []uint8
			hasLUT, ok := prepareDateTruncLUT(mode.col, unit, &vals, &nulls)
			if !hasLUT || !ok {
				t.Fatalf("unit=%d mode=%s: expected hasLUT=true ok=true, got %v %v", unit, mode.name, hasLUT, ok)
			}
			for i, s := range validSamples {
				wantV, wantNull, wantOK := evalRadixDateTruncBytes(unit, []byte(s))
				if !wantOK {
					t.Fatalf("baseline rejected %q", s)
				}
				gotNull := nulls[i] != 0
				if gotNull != wantNull || (!wantNull && vals[i] != wantV) {
					t.Fatalf("unit=%d mode=%s idx=%d (%q): got (%d,%v) want (%d,%v)", unit, mode.name, i, s, vals[i], gotNull, wantV, wantNull)
				}
			}
		}

		// 'T' separator MUST return ok=false so caller falls back to evalDateTrunc.
		tSep := []string{"2013-07-15 00:00:00", "2013-07-15T12:00:00"}
		for _, col := range []*collections.ProjectedColumnSlice{
			buildDictBytes(tSep),
			buildFlatDict(tSep),
			buildStringDict(tSep),
		} {
			var vals []int64
			var nulls []uint8
			if hasLUT, ok := prepareDateTruncLUT(col, unit, &vals, &nulls); hasLUT || ok {
				t.Fatalf("unit=%d: expected (false,false) for 'T' separator, got (%v,%v)", unit, hasLUT, ok)
			}
		}
	}

	eFields := []extractFieldKind{
		extractFieldYear,
		extractFieldMonth,
		extractFieldDay,
		extractFieldHour,
		extractFieldMinute,
		extractFieldSecond,
		extractFieldDOW,
	}
	extSamples := append(append([]string(nil), samples...), "2013-07-15T12:34:56", "2013-07-15T12:34:57")
	for _, field := range eFields {
		for _, mode := range []struct {
			name string
			col  *collections.ProjectedColumnSlice
		}{
			{"DictBytes", buildDictBytes(extSamples)},
			{"FlatDict", buildFlatDict(extSamples)},
			{"Dict", buildStringDict(extSamples)},
		} {
			var vals []int64
			var nulls []uint8
			if !prepareExtractLUT(mode.col, field, &vals, &nulls) {
				t.Fatalf("field=%d mode=%s: expected true", field, mode.name)
			}
			for i, s := range extSamples {
				wantV, wantNull := evalRadixExtractBytes(field, []byte(s))
				gotNull := nulls[i] != 0
				if gotNull != wantNull || (!wantNull && vals[i] != wantV) {
					t.Fatalf("field=%d mode=%s idx=%d (%q): got (%d,%v) want (%d,%v)", field, mode.name, i, s, vals[i], gotNull, wantV, wantNull)
				}
			}
		}
	}
}

func TestRadixA9_HashCombineOrderAndAvalanche(t *testing.T) {
	base := radixCombineInt64Int64StrHash(123, 456, 0xabcdef0123456789, 0, 0)
	swapped := radixCombineInt64Int64StrHash(456, 123, 0xabcdef0123456789, 0, 0)
	if base == swapped {
		t.Fatalf("expected order-sensitive hash, got collision %x", base)
	}
	diffStr := radixCombineInt64Int64StrHash(123, 456, 0xabcdef0123456788, 0, 0)
	if base == diffStr {
		t.Fatalf("expected strHash change to alter hash, got collision %x", base)
	}
	diffMask := radixCombineInt64Int64StrHash(123, 456, 0xabcdef0123456789, 2, 0)
	if base == diffMask {
		t.Fatalf("expected nullMask change to alter hash, got collision %x", base)
	}
	diffSeed := radixCombineInt64Int64StrHash(123, 456, 0xabcdef0123456789, 0, 1)
	if base == diffSeed {
		t.Fatalf("expected seed change to alter hash, got collision %x", base)
	}
	// Check equal pairs don't collapse.
	h1 := radixCombineInt64Int64StrHash(1, 1, 0, 0, 0)
	h2 := radixCombineInt64Int64StrHash(2, 2, 0, 0, 0)
	if h1 == h2 {
		t.Fatalf("equal pairs collapsed to %x", h1)
	}
}

func makeA9EventTimeDict(n int) *collections.ProjectedColumnSlice {
	var arena []byte
	offs := make([]uint32, n+1)
	for i := 0; i < n; i++ {
		day := 1 + (i / 256)
		rem := i % 256
		h := (rem / 16) % 24
		mi := (rem * 3) % 60
		s := i % 60
		ts := fmt.Sprintf("2013-07-%02d %02d:%02d:%02d", ((day-1)%28)+1, h, mi, s)
		arena = append(arena, ts...)
		offs[i+1] = uint32(len(arena))
	}
	return &collections.ProjectedColumnSlice{
		Kind:        collections.ProjectedColumnString,
		DictArena:   arena,
		DictOffsets: offs,
	}
}

func BenchmarkRadixA9_DateTruncLUT_Q42(b *testing.B) {
	col := makeA9EventTimeDict(10000)
	var vals []int64
	var nulls []uint8
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		hasLUT, ok := prepareDateTruncLUT(col, dateUnitMinute, &vals, &nulls)
		if !hasLUT || !ok {
			b.Fatalf("unexpected result: %v %v", hasLUT, ok)
		}
	}
}

func BenchmarkRadixA9_ExtractLUT_Q18(b *testing.B) {
	col := makeA9EventTimeDict(10000)
	var vals []int64
	var nulls []uint8
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !prepareExtractLUT(col, extractFieldMinute, &vals, &nulls) {
			b.Fatal("unexpected false")
		}
	}
}

func BenchmarkRadixA9_HashI64I64Str_Q18(b *testing.B) {
	const n = 4096
	k0s := make([]int64, n)
	k1s := make([]int64, n)
	shs := make([]uint64, n)
	for i := 0; i < n; i++ {
		k0s[i] = int64(i * 17)
		k1s[i] = int64(i % 60)
		shs[i] = uint64(i)*0x9e3779b97f4a7c15 + 12345
	}
	var sink uint64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < n; j++ {
			sink ^= radixCombineInt64Int64StrHash(k0s[j], k1s[j], shs[j], 0, 0)
		}
	}
	if sink == 0xdeadbeef {
		b.Fatal("unreachable")
	}
}
