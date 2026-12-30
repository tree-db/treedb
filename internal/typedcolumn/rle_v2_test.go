package typedcolumn

import (
	"encoding/binary"
	"math"
	"math/rand"
	"slices"
	"testing"
)

func TestInt64RLEv2AllModesParityAndCompressionWins(t *testing.T) {
	verifyAllReaders := func(t *testing.T, raw []byte, values []int64, lo, hi int64) {
		t.Helper()
		rows := len(values)
		maxBytes, err := maxInt64RLERawBytesChecked(rows)
		if err != nil {
			t.Fatalf("maxInt64RLERawBytesChecked: %v", err)
		}
		if len(raw) > maxBytes {
			t.Fatalf("encoded len=%d exceeds bound=%d", len(raw), maxBytes)
		}

		got, err := decodeInt64RLE(nil, raw, rows)
		if err != nil || !slices.Equal(got, values) {
			t.Fatalf("decodeInt64RLE mismatch err=%v", err)
		}

		// Cursor parity.
		var reader GranuleReader
		g := EncodedGranule{
			Rows:        rows,
			Encoding:    EncodingInt64RLE,
			Compression: CompressionNone,
			RawBytes:    len(raw),
			StoredBytes: len(raw),
			PayloadRef:  PayloadRef{Kind: PayloadRefInline, Length: len(raw)},
			Payload:     raw,
		}
		cur, err := reader.Int64Cursor(g)
		if err != nil {
			t.Fatalf("Int64Cursor: %v", err)
		}
		for i, want := range values {
			v, err := cur.Next()
			if err != nil || v != want {
				t.Fatalf("cursor row %d=(%d,%v) want (%d,nil)", i, v, err, want)
			}
		}
		if err := cur.Finish(); err != nil {
			t.Fatalf("cursor Finish: %v", err)
		}

		// Point decode parity (spot-check edges and stride).
		for i := 0; i < rows; i += max(1, rows/37) {
			v, err := decodeInt64RLEAt(raw, rows, i)
			if err != nil || v != values[i] {
				t.Fatalf("decodeInt64RLEAt(%d)=(%d,%v) want (%d,nil)", i, v, err, values[i])
			}
		}
		if rows > 0 {
			v, err := decodeInt64RLEAt(raw, rows, rows-1)
			if err != nil || v != values[rows-1] {
				t.Fatalf("decodeInt64RLEAt(last)=(%d,%v) want (%d,nil)", v, err, values[rows-1])
			}
		}

		// CountRange & FilterRange parity.
		wantRange := 0
		for _, v := range values {
			if v >= lo && v <= hi {
				wantRange++
			}
		}
		gotRange, err := countRangeInt64RLE(raw, rows, lo, hi)
		if err != nil || gotRange != wantRange {
			t.Fatalf("countRangeInt64RLE=(%d,%v) want (%d,nil)", gotRange, err, wantRange)
		}
		mask, gotFilterCnt, err := filterRangeInt64RLE(nil, raw, rows, lo, hi)
		if err != nil || gotFilterCnt != wantRange {
			t.Fatalf("filterRangeInt64RLE=(%d,%v) want (%d,nil)", gotFilterCnt, err, wantRange)
		}
		for i, v := range values {
			wantBit := v >= lo && v <= hi
			gotBit := (mask[i>>3] & (1 << uint(i&7))) != 0
			if gotBit != wantBit {
				t.Fatalf("filter bit row %d=%v want %v", i, gotBit, wantBit)
			}
		}
	}

	t.Run("sorted_63bit_userid_runs_use_v2_and_shrink", func(t *testing.T) {
		const rows = 8192
		rng := rand.New(rand.NewSource(101))
		// ~800 distinct sorted 63-bit UserIDs (~10 rows/session).
		distinct := make([]int64, 800)
		for i := range distinct {
			distinct[i] = int64(rng.Uint64() >> 1)
		}
		slices.Sort(distinct)
		values := make([]int64, rows)
		pos := 0
		for di, u := range distinct {
			rem := rows - pos
			left := len(distinct) - di
			runLen := rem / left
			if di == len(distinct)-1 {
				runLen = rem
			}
			for j := 0; j < runLen; j++ {
				values[pos+j] = u
			}
			pos += runLen
		}
		raw := encodeInt64RLE(nil, values)
		if raw[0] != int64RLEVersionV2 {
			t.Fatalf("expected v2 for sorted 63-bit UserID runs, got version=%d (len=%d)", raw[0], len(raw))
		}
		// v1 would need ~800*(9..10) + 800 = ~8400 B; v2 delta_bitpack needs ~6.5B/run + 800 = ~6000 B.
		if len(raw) >= 7500 {
			t.Fatalf("sorted 63-bit UserID RLE v2 len=%d want < 7500", len(raw))
		}
		verifyAllReaders(t, raw, values, distinct[100], distinct[300])
	})

	t.Run("event_time_runs_use_v2_compact", func(t *testing.T) {
		const rows = 8192
		values := make([]int64, rows)
		ts := int64(1372636800) // 2013-07-01 epoch seconds
		for i := 0; i < rows; {
			runLen := 5 + (i % 17)
			if i+runLen > rows {
				runLen = rows - i
			}
			for j := 0; j < runLen; j++ {
				values[i+j] = ts
			}
			ts += int64(1 + (i % 7))
			i += runLen
		}
		raw := encodeInt64RLE(nil, values)
		if raw[0] != int64RLEVersionV2 {
			t.Fatalf("expected v2 for timestamp runs, got version=%d", raw[0])
		}
		// v1 would need ~650*5 + 650 = ~3900 B; v2 needs ~1000 B!
		if len(raw) > 1600 {
			t.Fatalf("timestamp RLE v2 len=%d want <= 1600", len(raw))
		}
		verifyAllReaders(t, raw, values, 1372637000, 1372638000)
		gotRows, gotSum, err := countSumInt64RLE(raw, rows)
		if err != nil || gotRows != rows {
			t.Fatalf("countSumInt64RLE=(%d,%d,%v)", gotRows, gotSum, err)
		}
		var wantSum int64
		for _, v := range values {
			wantSum += v
		}
		if gotSum != wantSum {
			t.Fatalf("sum=%d want %d", gotSum, wantSum)
		}
	})

	t.Run("client_ip_32bit_runs_use_v2_for_bitpack", func(t *testing.T) {
		const rows = 8192
		rng := rand.New(rand.NewSource(202))
		values := make([]int64, rows)
		for i := 0; i < rows; {
			runLen := 8 + rng.Intn(16)
			if i+runLen > rows {
				runLen = rows - i
			}
			// 24-bit subnet IPs shifted around 192.168.0.0.
			ip := int64(0xC0A80000) + int64(rng.Intn(65536))
			for j := 0; j < runLen; j++ {
				values[i+j] = ip
			}
			i += runLen
		}
		raw := encodeInt64RLE(nil, values)
		if raw[0] != int64RLEVersionV2 {
			t.Fatalf("expected v2 for clustered ClientIP runs, got version=%d", raw[0])
		}
		verifyAllReaders(t, raw, values, int64(0xC0A81000), int64(0xC0A88000))
	})

	t.Run("signed_extreme_wraparound_runs", func(t *testing.T) {
		values := make([]int64, 0, 200)
		pattern := []int64{math.MinInt64, math.MaxInt64, math.MinInt64 + 1, math.MaxInt64 - 1, -1, 0, 1, -1 << 60, 1 << 60, math.MinInt64}
		for _, v := range pattern {
			for j := 0; j < 20; j++ {
				values = append(values, v)
			}
		}
		raw := encodeInt64RLE(nil, values)
		verifyAllReaders(t, raw, values, -10, 10)
	})

	t.Run("explicit_all_three_v2_val_modes", func(t *testing.T) {
		runVals := []int64{1000000, 1000005, 1000010, 1000012, 1000020, 1000025}
		runLens := []uint64{3, 2, 4, 1, 5, 2}
		var want []int64
		for i, v := range runVals {
			for j := uint64(0); j < runLens[i]; j++ {
				want = append(want, v)
			}
		}

		makeV2 := func(mode byte, valPayload []byte) []byte {
			var b []byte
			b = append(b, int64RLEVersionV2, mode)
			b = appendUvarintFast(b, uint64(len(runVals)))
			b = appendUvarintFast(b, uint64(len(valPayload)))
			b = append(b, valPayload...)
			for _, rl := range runLens {
				b = appendUvarintFast(b, rl)
			}
			return b
		}

		var dz []byte
		dz = appendZigzagVarint(dz, runVals[0])
		for i := 1; i < len(runVals); i++ {
			dz = appendZigzagVarint(dz, runVals[i]-runVals[i-1])
		}
		verifyAllReaders(t, makeV2(int64RLEValModeDeltaZigzag, dz), want, 1000005, 1000020)
		verifyAllReaders(t, makeV2(int64RLEValModeFORBitpack, encodeFORBitpack(nil, runVals)), want, 1000005, 1000020)
		verifyAllReaders(t, makeV2(int64RLEValModeDeltaBitpack, encodeDeltaBitpack(nil, runVals)), want, 1000005, 1000020)
	})

	t.Run("point_read_over_1024_runs_zero_alloc_all_v2_modes", func(t *testing.T) {
		const runs = 2048
		const runLen = 4
		const rows = runs * runLen
		runVals := make([]int64, runs)
		for i := range runVals {
			runVals[i] = 1_000_000_000 + int64(i)*37
		}
		makeV2 := func(mode byte, valPayload []byte) []byte {
			var b []byte
			b = append(b, int64RLEVersionV2, mode)
			b = appendUvarintFast(b, uint64(runs))
			b = appendUvarintFast(b, uint64(len(valPayload)))
			b = append(b, valPayload...)
			for i := 0; i < runs; i++ {
				b = appendUvarintFast(b, runLen)
			}
			return b
		}
		var dz []byte
		dz = appendZigzagVarint(dz, runVals[0])
		for i := 1; i < len(runVals); i++ {
			dz = appendZigzagVarint(dz, runVals[i]-runVals[i-1])
		}
		modes := []struct {
			name string
			raw  []byte
		}{
			{"delta_zigzag", makeV2(int64RLEValModeDeltaZigzag, dz)},
			{"for_bitpack", makeV2(int64RLEValModeFORBitpack, encodeFORBitpack(nil, runVals))},
			{"delta_bitpack", makeV2(int64RLEValModeDeltaBitpack, encodeDeltaBitpack(nil, runVals))},
		}
		for _, m := range modes {
			t.Run(m.name, func(t *testing.T) {
				for _, targetRow := range []int{0, 3, 4, 4097, rows - 1} {
					got, err := decodeInt64RLEAt(m.raw, rows, targetRow)
					want := runVals[targetRow/runLen]
					if err != nil || got != want {
						t.Fatalf("decodeInt64RLEAt(%d)=(%d,%v) want (%d,nil)", targetRow, got, err, want)
					}
				}
				allocs := testing.AllocsPerRun(50, func() {
					v, err := decodeInt64RLEAt(m.raw, rows, 5000)
					if err != nil || v != runVals[5000/runLen] {
						t.Fatalf("decodeInt64RLEAt(5000)=(%d,%v)", v, err)
					}
				})
				if allocs != 0 {
					t.Fatalf("decodeInt64RLEAt(%s, %d runs) allocs=%.1f want 0", m.name, runs, allocs)
				}
			})
		}

		// Corrupt value bytes AFTER the requested early targetRun=0 must still be rejected fail-closed.
		corruptDZ := append(slices.Clone(dz), 0x80) // trailing truncated varint
		if _, err := decodeInt64RLEAt(makeV2(int64RLEValModeDeltaZigzag, corruptDZ), rows, 0); err == nil {
			t.Fatal("decodeInt64RLEAt accepted corrupt trailing delta_zigzag bytes after target")
		}
		dbp := encodeDeltaBitpack(nil, runVals)
		corruptDBP := append(slices.Clone(dbp), 0xff) // trailing byte after last mini-block
		if _, err := decodeInt64RLEAt(makeV2(int64RLEValModeDeltaBitpack, corruptDBP), rows, 0); err == nil {
			t.Fatal("decodeInt64RLEAt accepted corrupt trailing delta_bitpack bytes after target")
		}
	})
}

func TestInt64RLEv2FailClosedCorruptInputs(t *testing.T) {
	makeV2 := func(mode byte, rc uint64, valPayload []byte, lens []uint64) []byte {
		var b []byte
		b = append(b, int64RLEVersionV2, mode)
		b = binary.AppendUvarint(b, rc)
		b = binary.AppendUvarint(b, uint64(len(valPayload)))
		b = append(b, valPayload...)
		for _, rl := range lens {
			b = binary.AppendUvarint(b, rl)
		}
		return b
	}

	validFOR := encodeFORBitpack(nil, []int64{100, 105, 110})
	validDBP := encodeDeltaBitpack(nil, []int64{100, 105, 110})

	badCases := []struct {
		name string
		raw  []byte
		rows int
	}{
		{name: "v2_truncated_val_mode", raw: []byte{int64RLEVersionV2}, rows: 1},
		{name: "v2_invalid_val_mode_0", raw: makeV2(0, 1, []byte{0}, []uint64{1}), rows: 1},
		{name: "v2_invalid_val_mode_4", raw: makeV2(4, 1, []byte{0}, []uint64{1}), rows: 1},
		{name: "v2_zero_run_count", raw: makeV2(int64RLEValModeDeltaZigzag, 0, nil, nil), rows: 3},
		{name: "v2_run_count_gt_rows", raw: makeV2(int64RLEValModeDeltaZigzag, 4, []byte{0, 0, 0, 0}, []uint64{1, 1, 1, 1}), rows: 3},
		{name: "v2_val_len_exceeds_payload", raw: []byte{int64RLEVersionV2, int64RLEValModeDeltaZigzag, 1, 99, 0, 1}, rows: 1},
		{name: "v2_dz_trailing_value_bytes", raw: makeV2(int64RLEValModeDeltaZigzag, 1, []byte{2, 0}, []uint64{3}), rows: 3},
		{name: "v2_dz_truncated_values", raw: makeV2(int64RLEValModeDeltaZigzag, 2, []byte{2}, []uint64{1, 2}), rows: 3},
		{name: "v2_for_corrupt_version", raw: func() []byte {
			c := slices.Clone(validFOR)
			c[0] = 9
			return makeV2(int64RLEValModeFORBitpack, 3, c, []uint64{2, 2, 2})
		}(), rows: 6},
		{name: "v2_dbp_corrupt_version", raw: func() []byte {
			c := slices.Clone(validDBP)
			c[0] = 9
			return makeV2(int64RLEValModeDeltaBitpack, 3, c, []uint64{2, 2, 2})
		}(), rows: 6},
		{name: "v2_zero_run_len", raw: makeV2(int64RLEValModeFORBitpack, 3, validFOR, []uint64{2, 0, 4}), rows: 6},
		{name: "v2_short_run_sum", raw: makeV2(int64RLEValModeFORBitpack, 3, validFOR, []uint64{2, 2, 1}), rows: 6},
		{name: "v2_long_run_sum", raw: makeV2(int64RLEValModeFORBitpack, 3, validFOR, []uint64{2, 2, 3}), rows: 6},
		{name: "v2_trailing_bytes", raw: append(makeV2(int64RLEValModeFORBitpack, 3, validFOR, []uint64{2, 2, 2}), 0x00), rows: 6},
		{name: "v2_zero_rows_nonzero_vlen", raw: makeV2(int64RLEValModeDeltaZigzag, 0, []byte{1}, nil), rows: 0},
	}

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := decodeInt64RLE(nil, tc.raw, tc.rows); err == nil {
				t.Fatalf("decodeInt64RLE accepted corrupt input %s", tc.name)
			}
			if _, _, err := countSumInt64RLE(tc.raw, tc.rows); err == nil {
				t.Fatalf("countSumInt64RLE accepted corrupt input %s", tc.name)
			}
			if _, err := countRangeInt64RLE(tc.raw, tc.rows, math.MinInt64, math.MaxInt64); err == nil {
				t.Fatalf("countRangeInt64RLE accepted corrupt input %s", tc.name)
			}
			if _, _, err := filterRangeInt64RLE(nil, tc.raw, tc.rows, math.MinInt64, math.MaxInt64); err == nil {
				t.Fatalf("filterRangeInt64RLE accepted corrupt input %s", tc.name)
			}
			if tc.rows > 0 {
				if _, err := decodeInt64RLEAt(tc.raw, tc.rows, 0); err == nil {
					t.Fatalf("decodeInt64RLEAt accepted corrupt input %s", tc.name)
				}
			}
			var reader GranuleReader
			g := EncodedGranule{
				Rows:        tc.rows,
				Encoding:    EncodingInt64RLE,
				Compression: CompressionNone,
				RawBytes:    len(tc.raw),
				StoredBytes: len(tc.raw),
				PayloadRef:  PayloadRef{Kind: PayloadRefInline, Length: len(tc.raw)},
				Payload:     tc.raw,
			}
			cur, err := reader.Int64Cursor(g)
			if err == nil {
				for i := 0; i < tc.rows; i++ {
					if _, err = cur.Next(); err != nil {
						break
					}
				}
				if err == nil {
					err = cur.Finish()
				}
			}
			if err == nil {
				t.Fatalf("Int64Cursor accepted corrupt input %s", tc.name)
			}
		})
	}
}

func TestInt64RLEv2ScratchReuseOver1024Runs(t *testing.T) {
	// 1,200 runs (> 1,024 stack buffer) x 2 rows = 2,400 rows.
	const runs = 1200
	vals := make([]int64, 0, runs*2)
	for i := 0; i < runs; i++ {
		v := int64(1000 + i*3)
		vals = append(vals, v, v)
	}
	raw := encodeInt64RLE(nil, vals)
	hdr, err := parseInt64RLEHeader(raw, len(vals))
	if err != nil || hdr.version != int64RLEVersionV2 || hdr.runCount != runs {
		t.Fatalf("expected v2 with %d runs, got hdr=%+v err=%v", runs, hdr, err)
	}
	g := EncodedGranule{
		Rows:        len(vals),
		Encoding:    EncodingInt64RLE,
		Compression: CompressionNone,
		RawBytes:    len(raw),
		StoredBytes: len(raw),
		PayloadRef:  PayloadRef{Kind: PayloadRefInline, Length: len(raw)},
		Payload:     raw,
	}
	var reader GranuleReader
	// Warm up scratch once.
	if _, _, err := reader.CountSumInt64(g); err != nil {
		t.Fatalf("CountSumInt64 warmup: %v", err)
	}
	if _, err := reader.RangeScanCountInt64(g, 1500, 3000); err != nil {
		t.Fatalf("RangeScanCountInt64 warmup: %v", err)
	}
	if allocs := testing.AllocsPerRun(20, func() {
		if _, _, err := reader.CountSumInt64(g); err != nil {
			t.Fatalf("CountSumInt64: %v", err)
		}
		if _, err := reader.RangeScanCountInt64(g, 1500, 3000); err != nil {
			t.Fatalf("RangeScanCountInt64: %v", err)
		}
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/run reusing >1024-run RLE v2 scratch, got %v", allocs)
	}

	// Small v2 granule (<= 1,024 runs) with empty reader scratch must keep its
	// [1024]int64 stack buffer off the heap (0 allocs even on fresh readers).
	const smallRuns = 256
	smallVals := make([]int64, 0, smallRuns*2)
	for i := 0; i < smallRuns; i++ {
		v := int64(500 + i*2)
		smallVals = append(smallVals, v, v)
	}
	smallRaw := encodeInt64RLE(nil, smallVals)
	smallG := EncodedGranule{
		Rows:        len(smallVals),
		Encoding:    EncodingInt64RLE,
		Compression: CompressionNone,
		RawBytes:    len(smallRaw),
		StoredBytes: len(smallRaw),
		PayloadRef:  PayloadRef{Kind: PayloadRefInline, Length: len(smallRaw)},
		Payload:     smallRaw,
	}
	var maskBuf [64]byte
	if allocs := testing.AllocsPerRun(20, func() {
		var fresh GranuleReader
		if _, _, err := fresh.CountSumInt64(smallG); err != nil {
			t.Fatalf("small CountSumInt64: %v", err)
		}
		if _, err := fresh.RangeScanCountInt64(smallG, 600, 900); err != nil {
			t.Fatalf("small RangeScanCountInt64: %v", err)
		}
		if _, _, err := filterRangeInt64RLEWithScratch(maskBuf[:0], &fresh.rleVals, smallRaw, len(smallVals), 600, 900); err != nil {
			t.Fatalf("small filterRangeInt64RLEWithScratch: %v", err)
		}
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/run for <=1024-run RLE v2 with empty scratch, got %v", allocs)
	}
}

func BenchmarkInt64RLEv2CountSumOver1024Runs(b *testing.B) {
	const runs = 1200
	vals := make([]int64, 0, runs*2)
	for i := 0; i < runs; i++ {
		v := int64(1000 + i*3)
		vals = append(vals, v, v)
	}
	raw := encodeInt64RLE(nil, vals)
	g := EncodedGranule{
		Rows:        len(vals),
		Encoding:    EncodingInt64RLE,
		Compression: CompressionNone,
		RawBytes:    len(raw),
		StoredBytes: len(raw),
		PayloadRef:  PayloadRef{Kind: PayloadRefInline, Length: len(raw)},
		Payload:     raw,
	}
	var reader GranuleReader
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := reader.CountSumInt64(g); err != nil {
			b.Fatalf("CountSumInt64: %v", err)
		}
	}
}
