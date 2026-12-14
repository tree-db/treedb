package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"testing"

	backenddb "treedb.dev/engine/db"
)

func wideGenericCompactSpecs() []i6FastCompactColSpec {
	return []i6FastCompactColSpec{
		{name: "K0", vt: "int64"},
		{name: "K1", vt: "string", dict: true},
		{name: "K2", vt: "int64"},
		{name: "I64A", vt: "int64"},
		{name: "I64B", vt: "int64"},
		{name: "I32A", vt: "int32"},
		{name: "I32B", vt: "int32"},
		{name: "I16A", vt: "int16"},
		{name: "I16B", vt: "int16"},
		{name: "I8A", vt: "int8"},
		{name: "I8B", vt: "int8"},
		{name: "U64A", vt: "uint64"},
		{name: "U32A", vt: "uint32"},
		{name: "U16A", vt: "uint16"},
		{name: "U8A", vt: "uint8"},
		{name: "F64A", vt: "double"},
		{name: "F32A", vt: "float32"},
		{name: "FlagA", vt: "bool"},
		{name: "LowStrA", vt: "string", dict: true},
		{name: "HighStrA", vt: "string", dict: true},
		{name: "HighStrB", vt: "string", dict: true},
		{name: "OptI64", vt: "int64", isNull: true},
		{name: "OptBool", vt: "bool", isNull: true},
		{name: "OptStr", vt: "string", dict: true, isNull: true},
	}
}

func seedWideGenericCompactBatches(tb testing.TB, col *Collection, numBatches, rowsPerBatch int) {
	tb.Helper()
	dates := make([]string, 31)
	for i := range dates {
		dates[i] = fmt.Sprintf("2024-07-%02d", i+1)
	}
	lowStrs := []string{"alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"}
	seq := 0
	for b := 0; b < numBatches; b++ {
		ids := make([][]byte, rowsPerBatch)
		docs := make([][]byte, rowsPerBatch)
		for i := 0; i < rowsPerBatch; i++ {
			k0 := int64((i*17+b*7)%400 + 1)
			k1 := dates[(b*5+i)%len(dates)]
			k2 := int64(seq*1013 + 7)
			docObj := map[string]any{
				"K0":       k0,
				"K1":       k1,
				"K2":       k2,
				"I64A":     int64(seq * 31),
				"I64B":     int64(-seq * 13),
				"I32A":     int32((seq % 100000) - 50000),
				"I32B":     int32((seq * 3) % 75000),
				"I16A":     int16((seq % 4000) - 2000),
				"I16B":     int16((seq * 5) % 3000),
				"I8A":      int8((seq % 200) - 100),
				"I8B":      int8((seq % 120) - 60),
				"U64A":     uint64(seq*97 + 1),
				"U32A":     uint32(seq*19 + 3),
				"U16A":     uint16(seq % 60000),
				"U8A":      uint8(seq % 251),
				"F64A":     float64(seq%10000) * 0.125,
				"F32A":     float32(seq%1000) * 0.25,
				"FlagA":    seq%2 == 0,
				"LowStrA":  lowStrs[seq%len(lowStrs)],
				"HighStrA": fmt.Sprintf("https://host-%03d.example.test/path/%05d/item?q=%d", seq%127, seq%8192, seq%29),
				"HighStrB": fmt.Sprintf("ref://src-%04d/segment/%06d", seq%509, seq%16384),
			}
			switch seq % 4 {
			case 0:
				docObj["OptI64"] = int64(seq * 11)
				docObj["OptBool"] = seq%8 == 0
				docObj["OptStr"] = fmt.Sprintf("opt-val-%04d", seq%1024)
			case 1:
				docObj["OptI64"] = nil
				docObj["OptBool"] = nil
				docObj["OptStr"] = nil
			case 2:
				// Omit optional columns to exercise missing/default flags.
			case 3:
				docObj["OptI64"] = int64(0)
				docObj["OptBool"] = false
				docObj["OptStr"] = ""
			}
			raw, err := json.Marshal(docObj)
			if err != nil {
				tb.Fatalf("marshal: %v", err)
			}
			ids[i] = []byte(fmt.Sprintf("row-%07d", seq))
			docs[i] = raw
			seq++
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("InsertBatch %d: %v", b, err)
		}
	}
}

func TestCompactStringDictArena_InternSealAndReset(t *testing.T) {
	var d compactStringDictArena
	d.init()

	inputs := []string{"", "a", "hello", "日本語-utf8", "https://example.test/path/1", "hello", ""}
	codes := make([]uint32, len(inputs))
	for i, s := range inputs {
		code, _, err := d.intern([]byte(s))
		if err != nil {
			t.Fatalf("intern(%q): %v", s, err)
		}
		codes[i] = code
	}
	if d.count() != 5 {
		t.Fatalf("count=%d want 5", d.count())
	}
	if codes[0] != codes[6] || codes[2] != codes[5] {
		t.Fatalf("duplicate intern codes mismatch: %v", codes)
	}
	for i, s := range inputs {
		if got := d.stringAt(codes[i]); got != s {
			t.Fatalf("stringAt(%d)=%q want %q", codes[i], got, s)
		}
	}
	// Force multiple table resizes.
	for i := 0; i < 500; i++ {
		s := fmt.Sprintf("entry-%05d-payload", i)
		c1, added1, err := d.intern([]byte(s))
		if err != nil || !added1 {
			t.Fatalf("first intern(%q): added=%v err=%v", s, added1, err)
		}
		c2, added2, err := d.intern([]byte(s))
		if err != nil || added2 || c1 != c2 {
			t.Fatalf("second intern(%q): c1=%d c2=%d added=%v err=%v", s, c1, c2, added2, err)
		}
	}
	d.seal()
	if got := d.stringAt(codes[3]); got != "日本語-utf8" {
		t.Fatalf("post-seal stringAt=%q want 日本語-utf8", got)
	}
	// Re-intern after seal must rebuild slots seamlessly.
	cAgain, added, err := d.intern([]byte("日本語-utf8"))
	if err != nil || added || cAgain != codes[3] {
		t.Fatalf("post-seal re-intern: code=%d want %d added=%v err=%v", cAgain, codes[3], added, err)
	}

	// Reset and reuse capacity cleanly without stale entries.
	d.reset(false)
	d.init()
	if d.count() != 0 {
		t.Fatalf("post-reset count=%d want 0", d.count())
	}
	cNew, addedNew, err := d.intern([]byte("fresh"))
	if err != nil || !addedNew || cNew != 0 {
		t.Fatalf("post-reset intern: code=%d added=%v err=%v", cNew, addedNew, err)
	}
}

type wideCompactRowSnap struct {
	k0       int64
	k1       string
	k2       int64
	i64a     int64
	i64b     int64
	i32a     int32
	i32b     int32
	i16a     int16
	i16b     int16
	i8a      int8
	i8b      int8
	u64a     uint64
	u32a     uint32
	u16a     uint16
	u8a      uint8
	f64a     float64
	f32a     float32
	flagA    bool
	lowStr   string
	highStrA string
	highStrB string
	optI64N  bool
	optI64   int64
	optBoolN bool
	optBool  bool
	optStrN  bool
	optStr   string
}

func scanWideCompactRows(t *testing.T, col *Collection) []wideCompactRowSnap {
	t.Helper()
	colNames := []string{
		"K0", "K1", "K2", "I64A", "I64B",
		"I32A", "I32B", "I16A", "I16B", "I8A", "I8B",
		"U64A", "U32A", "U16A", "U8A",
		"F64A", "F32A", "FlagA",
		"LowStrA", "HighStrA", "HighStrB",
		"OptI64", "OptBool", "OptStr",
	}
	var out []wideCompactRowSnap
	_, err := col.ScanProjectedColumnsParallel(context.Background(), colNames, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
		for r := 0; r < batch.Rows; r++ {
			optI64N := batch.Columns[21].Valid != nil && !batch.Columns[21].Valid[r]
			var optI64 int64
			if !optI64N {
				optI64 = batch.Columns[21].Int64s[r]
			}
			optBoolN := batch.Columns[22].Valid != nil && !batch.Columns[22].Valid[r]
			var optBool bool
			if !optBoolN {
				optBool = batch.Columns[22].Bools[r]
			}
			optStrN := batch.Columns[23].Valid != nil && !batch.Columns[23].Valid[r]
			var optStr string
			if !optStrN {
				optStr = batch.Columns[23].Dict[batch.Columns[23].DictCodes[r]]
			}
			out = append(out, wideCompactRowSnap{
				k0:       batch.Columns[0].Int64s[r],
				k1:       batch.Columns[1].Dict[batch.Columns[1].DictCodes[r]],
				k2:       batch.Columns[2].Int64s[r],
				i64a:     batch.Columns[3].Int64s[r],
				i64b:     batch.Columns[4].Int64s[r],
				i32a:     int32(batch.Columns[5].Int64s[r]),
				i32b:     int32(batch.Columns[6].Int64s[r]),
				i16a:     int16(batch.Columns[7].Int64s[r]),
				i16b:     int16(batch.Columns[8].Int64s[r]),
				i8a:      int8(batch.Columns[9].Int64s[r]),
				i8b:      int8(batch.Columns[10].Int64s[r]),
				u64a:     uint64(batch.Columns[11].Int64s[r]),
				u32a:     uint32(batch.Columns[12].Int64s[r]),
				u16a:     uint16(batch.Columns[13].Int64s[r]),
				u8a:      uint8(batch.Columns[14].Int64s[r]),
				f64a:     batch.Columns[15].Float64s[r],
				f32a:     float32(batch.Columns[16].Float64s[r]),
				flagA:    batch.Columns[17].Bools[r],
				lowStr:   batch.Columns[18].Dict[batch.Columns[18].DictCodes[r]],
				highStrA: batch.Columns[19].Dict[batch.Columns[19].DictCodes[r]],
				highStrB: batch.Columns[20].Dict[batch.Columns[20].DictCodes[r]],
				optI64N:  optI64N,
				optI64:   optI64,
				optBoolN: optBoolN,
				optBool:  optBool,
				optStrN:  optStrN,
				optStr:   optStr,
			})
		}
		return nil
	})
	if err != nil {
		t.Fatalf("scanWideCompactRows: %v", err)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].k0 != out[j].k0 {
			return out[i].k0 < out[j].k0
		}
		if out[i].k1 != out[j].k1 {
			return out[i].k1 < out[j].k1
		}
		return out[i].k2 < out[j].k2
	})
	return out
}

func TestGlobalSortAndInsertOnlyMerge_WideMultiTypeParity(t *testing.T) {
	ctx := context.Background()
	for _, omitPK := range []bool{false, true} {
		for _, globalSort := range []bool{true, false} {
			name := fmt.Sprintf("omitPK=%v_globalSort=%v", omitPK, globalSort)
			t.Run(name, func(t *testing.T) {
				dir := t.TempDir()
				d := openGlobalSortCompactTestDB(t, dir)
				mgr := NewCollectionManager(d)
				col := i6FastCompactBuildCollection(
					t, mgr, "wide_parity", omitPK, wideGenericCompactSpecs(),
					[]ColumnSortKey{{Column: "K0"}, {Column: "K1"}, {Column: "K2"}},
				)
				const numBatches = 12
				const rowsPerBatch = 100
				seedWideGenericCompactBatches(t, col, numBatches, rowsPerBatch)
				want := scanWideCompactRows(t, col)

				stats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
					MergeInsertOnlyParts:   true,
					GlobalSortMerge:        globalSort,
					TargetMergedPartRows:   250,
					TypedColumnCompression: ColumnStoreTypedColumnCompressionAuto,
				})
				if err != nil {
					t.Fatalf("ColumnStoreCompact: %v", err)
				}
				if !stats.Compacted || stats.RowsCompacted != numBatches*rowsPerBatch {
					t.Fatalf("unexpected stats: compacted=%v rows=%d want %d", stats.Compacted, stats.RowsCompacted, numBatches*rowsPerBatch)
				}

				if err := mgr.Close(); err != nil {
					t.Fatalf("mgr.Close: %v", err)
				}
				if err := d.Close(); err != nil {
					t.Fatalf("d.Close: %v", err)
				}

				d2, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
				if err != nil {
					t.Fatalf("reopen db: %v", err)
				}
				defer func() { _ = d2.Close() }()
				mgr2 := NewCollectionManager(d2)
				defer func() { _ = mgr2.Close() }()
				col2, err := mgr2.OpenCollection("wide_parity")
				if err != nil {
					t.Fatalf("reopen col: %v", err)
				}

				got := scanWideCompactRows(t, col2)
				if len(got) != len(want) {
					t.Fatalf("row count=%d want %d", len(got), len(want))
				}
				for i := range want {
					if got[i] != want[i] {
						t.Fatalf("row[%d] mismatch:\ngot:  %+v\nwant: %+v", i, got[i], want[i])
					}
				}
				if !omitPK {
					for _, id := range []string{"row-0000000", "row-0000599", "row-0001199"} {
						doc, err := col2.Get([]byte(id))
						if err != nil || len(doc) == 0 {
							t.Fatalf("Get(%q) failed: len=%d err=%v", id, len(doc), err)
						}
					}
				}
			})
		}
	}
}

func BenchmarkGlobalSortMergeCompactWideMultiPart(b *testing.B) {
	ctx := context.Background()
	const numBatches = 24
	const rowsPerBatch = 2000
	const totalRows = numBatches * rowsPerBatch
	const targetRows = 6000

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		iterDir := b.TempDir()
		if err := backenddb.SaveFormatConfig(iterDir, backenddb.FormatConfig{
			RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
		}); err != nil {
			b.Fatalf("SaveFormatConfig: %v", err)
		}
		d, err := backenddb.Open(backenddb.Options{
			Dir:                    iterDir,
			DisableBackgroundPrune: true,
		})
		if err != nil {
			b.Fatalf("backenddb.Open: %v", err)
		}
		mgr := NewCollectionManager(d)
		col := i6FastCompactBuildCollection(
			b, mgr, "wide_compact", true, wideGenericCompactSpecs(),
			[]ColumnSortKey{{Column: "K0"}, {Column: "K1"}, {Column: "K2"}},
		)
		seedWideGenericCompactBatches(b, col, numBatches, rowsPerBatch)

		b.StartTimer()
		compacted, _, _, rowsCompacted, _, err := runGlobalSortMergeCompactWithAutoCodec(ctx, col, targetRows, 0, true)
		b.StopTimer()

		if err != nil {
			b.Fatalf("GlobalSortMerge compact: %v", err)
		}
		if !compacted || rowsCompacted != totalRows {
			b.Fatalf("unexpected compact stats: compacted=%v rows=%d want=%d", compacted, rowsCompacted, totalRows)
		}
		_ = mgr.Close()
		_ = d.Close()
	}
	b.ReportMetric(float64(totalRows), "rows/op")
}

func BenchmarkInsertOnlyMergeCompactWideMultiPart(b *testing.B) {
	ctx := context.Background()
	const numBatches = 24
	const rowsPerBatch = 2000
	const totalRows = numBatches * rowsPerBatch
	const targetRows = 6000

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		iterDir := b.TempDir()
		if err := backenddb.SaveFormatConfig(iterDir, backenddb.FormatConfig{
			RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
		}); err != nil {
			b.Fatalf("SaveFormatConfig: %v", err)
		}
		d, err := backenddb.Open(backenddb.Options{
			Dir:                    iterDir,
			DisableBackgroundPrune: true,
		})
		if err != nil {
			b.Fatalf("backenddb.Open: %v", err)
		}
		mgr := NewCollectionManager(d)
		col := i6FastCompactBuildCollection(
			b, mgr, "wide_merge", true, wideGenericCompactSpecs(),
			[]ColumnSortKey{{Column: "K0"}, {Column: "K1"}, {Column: "K2"}},
		)
		seedWideGenericCompactBatches(b, col, numBatches, rowsPerBatch)

		b.StartTimer()
		stats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts:   true,
			TargetMergedPartRows:   targetRows,
			TypedColumnCompression: ColumnStoreTypedColumnCompressionAuto,
		})
		b.StopTimer()

		if err != nil {
			b.Fatalf("InsertOnlyMerge compact: %v", err)
		}
		if !stats.Compacted || stats.RowsCompacted != totalRows {
			b.Fatalf("unexpected compact stats: compacted=%v rows=%d want=%d", stats.Compacted, stats.RowsCompacted, totalRows)
		}
		_ = mgr.Close()
		_ = d.Close()
	}
	b.ReportMetric(float64(totalRows), "rows/op")
}
