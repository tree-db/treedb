package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
)

func openAlwaysTrueZoneTestCollection(tb testing.TB, sorted bool) (*Collection, func()) {
	tb.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := NewCollectionManager(d)
	sortKeyJSON := ""
	if sorted {
		sortKeyJSON = `,
			"sort_key": [
				{"column": "CounterID"},
				{"column": "EventDate"},
				{"column": "ClientIP"}
			]`
	}
	cfgJSON := fmt.Sprintf(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "DontCountHits", "path": "DontCountHits", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "OptInt", "path": "OptInt", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "OptDate", "path": "OptDate", "value_type": "string", "nullable": true, "dictionary": true, "owner": "typed_column_part"},
				{"name": "ClientIP", "path": "ClientIP", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]%s
		}
	}`, sortKeyJSON)
	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(cfgJSON), &colOpts); err != nil {
		_ = d.Close()
		cleanup()
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "hits", Options: colOpts}); err != nil {
		_ = d.Close()
		cleanup()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("hits")
	if err != nil {
		_ = d.Close()
		cleanup()
		tb.Fatalf("OpenCollection: %v", err)
	}
	return col, func() {
		_ = d.Close()
		cleanup()
	}
}

func TestAlwaysTrueZoneMask_IntAndStringOperatorsAndOverflow(t *testing.T) {
	col, cleanup := openAlwaysTrueZoneTestCollection(t, true)
	defer cleanup()

	// Part 0 (interior): CounterID=62, EventDate in [2013-07-05, 2013-07-12],
	// DontCountHits=0, IsRefresh=0, OptInt=7 (no nulls), OptDate="2013-07-08" (no nulls),
	// URL in ["https://a", "https://z"] (non-empty).
	// Part 1 (nullable has NULL/Missing): CounterID=62, EventDate="2013-07-10",
	// OptInt has NULL on row 0, OptDate has Missing on row 1.
	// Part 2 (boundary straddling): CounterID in [61, 62] across 2 granules (16384 rows).
	insertPart := func(partIdx, n int, rowFn func(i int) string) {
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			ids[i] = []byte(fmt.Sprintf("p%d-r%06d", partIdx, i))
			docs[i] = []byte(rowFn(i))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", partIdx, err)
		}
	}

	insertPart(0, 128, func(i int) string {
		dt := fmt.Sprintf("2013-07-%02d", 5+(i%8))
		return fmt.Sprintf(`{"CounterID":62,"EventDate":%q,"DontCountHits":0,"IsRefresh":0,"OptInt":7,"OptDate":"2013-07-08","ClientIP":%d,"URL":"https://site/%02d"}`, dt, 1000+i, i%16)
	})
	insertPart(1, 128, func(i int) string {
		switch i {
		case 0:
			return `{"CounterID":62,"EventDate":"2013-07-10","DontCountHits":0,"IsRefresh":0,"OptInt":null,"OptDate":"2013-07-08","ClientIP":2000,"URL":"https://site/00"}`
		case 1:
			return `{"CounterID":62,"EventDate":"2013-07-10","DontCountHits":0,"IsRefresh":0,"OptInt":7,"ClientIP":2001,"URL":"https://site/01"}`
		default:
			return fmt.Sprintf(`{"CounterID":62,"EventDate":"2013-07-10","DontCountHits":0,"IsRefresh":0,"OptInt":7,"OptDate":"2013-07-08","ClientIP":%d,"URL":"https://site/%02d"}`, 2000+i, i%16)
		}
	})
	insertPart(2, 16384, func(i int) string {
		cid := 61
		dt := "2013-06-30"
		if i >= 8192 {
			cid = 62
			dt = "2013-07-10"
		}
		return fmt.Sprintf(`{"CounterID":%d,"EventDate":%q,"DontCountHits":0,"IsRefresh":0,"OptInt":7,"OptDate":"2013-07-08","ClientIP":%d,"URL":"https://site/%02d"}`, cid, dt, 3000+i, i%16)
	})

	// Build > 64 predicates to exercise both AlwaysTrueZoneMask (< 64) and AlwaysTrueZonePreds (>= 64).
	preds := []ColumnZonePredicate{
		{Column: "CounterID", Op: ColumnZoneOpEq, IntVal: 62},                                                 // 0
		{Column: "EventDate", Op: ColumnZoneOpGte, IsString: true, StrVal: "2013-07-01"},                      // 1
		{Column: "EventDate", Op: ColumnZoneOpLte, IsString: true, StrVal: "2013-07-31"},                      // 2
		{Column: "DontCountHits", Op: ColumnZoneOpEq, IntVal: 0},                                              // 3
		{Column: "IsRefresh", Op: ColumnZoneOpNeq, IntVal: 1},                                                 // 4
		{Column: "URL", Op: ColumnZoneOpNeq, IsString: true, StrVal: ""},                                      // 5
		{Column: "OptInt", Op: ColumnZoneOpEq, IntVal: 7},                                                     // 6 (true on p0 & p2, FALSE on p1 due to NULL)
		{Column: "OptDate", Op: ColumnZoneOpEq, IsString: true, StrVal: "2013-07-08"},                         // 7 (true on p0 & p2, FALSE on p1 due to Missing)
		{Column: "CounterID", Op: ColumnZoneOpIn, IntSet: []int64{10, 62, 99}},                                // 8
		{Column: "DontCountHits", Op: ColumnZoneOpIn, IntSet: []int64{1, 2}, Negated: true},                   // 9 (NOT IN)
		{Column: "EventDate", Op: ColumnZoneOpGt, IsString: true, StrVal: "2013-07-00"},                       // 10
		{Column: "EventDate", Op: ColumnZoneOpLt, IsString: true, StrVal: "2013-08-01"},                       // 11
		{Column: "URL", Op: ColumnZoneOpLike, IsString: true, StrVal: "%site%"},                               // 12 (LIKE never always-true)
		{Column: "OptDate", Op: ColumnZoneOpIn, IsString: true, StrSet: []string{"2013-07-08", "2013-07-09"}}, // 13
	}
	for len(preds) < 66 {
		preds = append(preds, ColumnZonePredicate{Column: "DontCountHits", Op: ColumnZoneOpLte, IntVal: 10})
	}
	// Predicate 66 (index >= 64): CounterID == 62.
	preds = append(preds, ColumnZonePredicate{Column: "CounterID", Op: ColumnZoneOpEq, IntVal: 62})

	cols := []string{"CounterID", "EventDate", "DontCountHits", "IsRefresh", "OptInt", "OptDate", "ClientIP", "URL"}
	ctx := context.Background()

	type observedPart struct {
		rows     int
		mask     uint64
		pred66   bool
		granules int
	}
	var mu sync.Mutex
	seen := make(map[int]observedPart)
	stats, err := col.ScanProjectedColumnsParallel(ctx, cols, ColumnarBatchScanOptions{
		Workers:                       2,
		ZonePredicates:                preds,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
	}, func(_ int, batch *ProjectedColumnBatch) error {
		mu.Lock()
		seen[batch.PartIdx] = observedPart{
			rows:     batch.Rows,
			mask:     batch.AlwaysTrueZoneMask,
			pred66:   batch.IsZonePredicateAlwaysTrue(66),
			granules: batch.Granules,
		}
		mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel: %v", err)
	}
	if stats.AlwaysTrueParts != 3 {
		t.Fatalf("AlwaysTrueParts=%d want 3", stats.AlwaysTrueParts)
	}

	// Part 0: all preds except 12 (LIKE) must be always-true, including overflow pred 66.
	p0, ok := seen[0]
	if !ok {
		t.Fatalf("missing part 0")
	}
	for _, idx := range []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 13} {
		if (p0.mask & (uint64(1) << uint(idx))) == 0 {
			t.Fatalf("part 0 expected pred %d always-true, mask=0x%x", idx, p0.mask)
		}
	}
	if (p0.mask & (uint64(1) << 12)) != 0 {
		t.Fatalf("part 0 LIKE pred 12 must NOT be always-true")
	}
	if !p0.pred66 {
		t.Fatalf("part 0 expected overflow pred 66 always-true")
	}

	// Part 1: OptInt (6) and OptDate (7, 13) have NULL/Missing -> MUST NOT be always-true.
	p1, ok := seen[1]
	if !ok {
		t.Fatalf("missing part 1")
	}
	for _, idx := range []int{6, 7, 13} {
		if (p1.mask & (uint64(1) << uint(idx))) != 0 {
			t.Fatalf("part 1 nullable pred %d must NOT be always-true when NULL/Missing rows exist", idx)
		}
	}
	for _, idx := range []int{0, 1, 2, 3, 4, 5, 8, 9} {
		if (p1.mask & (uint64(1) << uint(idx))) == 0 {
			t.Fatalf("part 1 non-null pred %d expected always-true", idx)
		}
	}

	// Part 2 with ZeroCopyGranules: granule 0 (CounterID=61, EventDate=2013-06-30) is pruned by zone block mask,
	// surviving granule 1 (CounterID=62, EventDate=2013-07-10) MUST prove pred 0, 1, 66 always-true at granule level!
	var part2GranulePred0, part2GranulePred1, part2GranulePred66 atomic.Bool
	_, err = col.ScanProjectedColumnsParallel(ctx, cols, ColumnarBatchScanOptions{
		Workers:                       2,
		ZonePredicates:                preds,
		ZeroCopyGranules:              true,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
	}, func(_ int, batch *ProjectedColumnBatch) error {
		if batch.PartIdx == 2 {
			if batch.IsZonePredicateAlwaysTrue(0) {
				part2GranulePred0.Store(true)
			}
			if batch.IsZonePredicateAlwaysTrue(1) {
				part2GranulePred1.Store(true)
			}
			if batch.IsZonePredicateAlwaysTrue(66) {
				part2GranulePred66.Store(true)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel zero-copy: %v", err)
	}
	if !part2GranulePred0.Load() || !part2GranulePred1.Load() || !part2GranulePred66.Load() {
		t.Fatalf("part 2 surviving granule expected per-granule always-true for preds 0,1,66: got (%v,%v,%v)",
			part2GranulePred0.Load(), part2GranulePred1.Load(), part2GranulePred66.Load())
	}
}

func TestAlwaysTrueZone_FilterOnlyColumnSkipAndPreFilterGranuleParity(t *testing.T) {
	col, cleanup := openAlwaysTrueZoneTestCollection(t, true)
	defer cleanup()

	// 3 parts:
	// - Part 0: CounterID=62, EventDate in [2013-07-05..2013-07-12], DontCountHits=0, IsRefresh=0 (all 4 filter-only cols always-true!)
	// - Part 1: CounterID=62, EventDate in [2013-06-29..2013-07-04], DontCountHits=0, IsRefresh in {0,1} (EventDate & IsRefresh NOT always-true at part level)
	// - Part 2: CounterID=99 (pruned completely)
	for p := 0; p < 3; p++ {
		n := 256
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			ids[i] = []byte(fmt.Sprintf("p%d-r%04d", p, i))
			switch p {
			case 0:
				dt := fmt.Sprintf("2013-07-%02d", 5+(i%8))
				docs[i] = []byte(fmt.Sprintf(`{"CounterID":62,"EventDate":%q,"DontCountHits":0,"IsRefresh":0,"OptInt":1,"OptDate":"2013-07-05","ClientIP":%d,"URL":"https://ex/%d"}`, dt, i, i%8))
			case 1:
				dt := "2013-06-29"
				if i >= n/2 {
					dt = "2013-07-03"
				}
				ref := i % 2
				docs[i] = []byte(fmt.Sprintf(`{"CounterID":62,"EventDate":%q,"DontCountHits":0,"IsRefresh":%d,"OptInt":1,"OptDate":"2013-07-03","ClientIP":%d,"URL":"https://ex/%d"}`, dt, ref, 1000+i, i%8))
			case 2:
				docs[i] = []byte(fmt.Sprintf(`{"CounterID":99,"EventDate":"2013-07-10","DontCountHits":0,"IsRefresh":0,"OptInt":1,"OptDate":"2013-07-10","ClientIP":%d,"URL":"https://ex/%d"}`, 2000+i, i%8))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	cols := []string{"CounterID", "EventDate", "DontCountHits", "IsRefresh", "ClientIP", "URL"}
	filterOnly := []bool{true, true, true, true, false, false}
	preds := []ColumnZonePredicate{
		{Column: "CounterID", Op: ColumnZoneOpEq, IntVal: 62},
		{Column: "EventDate", Op: ColumnZoneOpGte, IsString: true, StrVal: "2013-07-01"},
		{Column: "EventDate", Op: ColumnZoneOpLte, IsString: true, StrVal: "2013-07-31"},
		{Column: "DontCountHits", Op: ColumnZoneOpEq, IntVal: 0},
		{Column: "IsRefresh", Op: ColumnZoneOpEq, IntVal: 0},
	}

	ctx := context.Background()

	// Run across 4 scan modes: standard, ZeroCopyGranules, PreFilter, PreFilterGranule.
	type modeSpec struct {
		name             string
		zeroCopy         bool
		usePreFilter     bool
		usePreFilterGran bool
	}
	modes := []modeSpec{
		{name: "part_batch"},
		{name: "zero_copy_granules", zeroCopy: true},
		{name: "pre_filter", usePreFilter: true},
		{name: "pre_filter_granule", usePreFilterGran: true},
	}

	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) {
			var p0SkippedCols atomic.Int64
			var sumClientIP atomic.Int64
			var matchedRows atomic.Int64

			evalBatch := func(batch *ProjectedColumnBatch) (int64, int64) {
				var rows, sum int64
				c0True := batch.IsZonePredicateAlwaysTrue(0)
				c1True := batch.IsZonePredicateAlwaysTrue(1) && batch.IsZonePredicateAlwaysTrue(2)
				c2True := batch.IsZonePredicateAlwaysTrue(3)
				c3True := batch.IsZonePredicateAlwaysTrue(4)

				for r := 0; r < batch.Rows; r++ {
					if !c0True && batch.Columns[0].Int64s[r] != 62 {
						continue
					}
					if !c1True {
						code := batch.Columns[1].DictCodes[r]
						dt := string(batch.Columns[1].DictArena[batch.Columns[1].DictOffsets[code]:batch.Columns[1].DictOffsets[code+1]])
						if dt < "2013-07-01" || dt > "2013-07-31" {
							continue
						}
					}
					if !c2True && batch.Columns[2].Int64s[r] != 0 {
						continue
					}
					if !c3True && batch.Columns[3].Int64s[r] != 0 {
						continue
					}
					rows++
					sum += batch.Columns[4].Int64s[r]
				}
				return rows, sum
			}

			opts := ColumnarBatchScanOptions{
				Workers:                       2,
				ZonePredicates:                preds,
				FilterOnlyColumns:             filterOnly,
				ZeroCopyGranules:              m.zeroCopy,
				SkipStringDictMaterialization: true,
				SkipDictBytesMaterialization:  true,
			}
			if m.usePreFilter {
				opts.PreFilterColumns = []string{"CounterID", "EventDate", "DontCountHits", "IsRefresh"}
				opts.PreFilter = func(_ int, b *ProjectedColumnBatch, _ []bool) (bool, error) {
					return b.Rows > 0, nil
				}
			}
			if m.usePreFilterGran {
				opts.PreFilterColumns = []string{"CounterID", "EventDate", "DontCountHits", "IsRefresh"}
				opts.PreFilterGranule = func(_ int, b *ProjectedColumnBatch) (bool, error) {
					return b.Rows > 0, nil
				}
			}

			stats, err := col.ScanProjectedColumnsParallel(ctx, cols, opts, func(_ int, batch *ProjectedColumnBatch) error {
				if batch.PartIdx == 0 {
					for ci := 0; ci < 4; ci++ {
						if batch.Columns[ci].Int64s == nil && batch.Columns[ci].DictCodes == nil {
							p0SkippedCols.Add(1)
						}
						if batch.Columns[ci].Name == "" {
							t.Errorf("skipped column %d lost Name", ci)
						}
					}
					if len(batch.Columns[4].Int64s) != batch.Rows || len(batch.Columns[5].DictCodes) != batch.Rows {
						t.Errorf("non-filter-only columns must be decoded on part 0")
					}
				}
				r, s := evalBatch(batch)
				matchedRows.Add(r)
				sumClientIP.Add(s)
				return nil
			})
			if err != nil {
				t.Fatalf("scan %s: %v", m.name, err)
			}
			if stats.PartsPruned != 1 {
				t.Fatalf("%s: PartsPruned=%d want 1", m.name, stats.PartsPruned)
			}
			if stats.SkippedFilterOnlyColParts < 6 {
				// Part 0 skips 4 cols (CounterID, EventDate, DontCountHits, IsRefresh);
				// Part 1 skips 2 cols (CounterID, DontCountHits). Total = 6.
				t.Fatalf("%s: SkippedFilterOnlyColParts=%d want >= 6", m.name, stats.SkippedFilterOnlyColParts)
			}
			if p0SkippedCols.Load() < 4 {
				t.Fatalf("%s: part 0 skipped cols=%d want >= 4", m.name, p0SkippedCols.Load())
			}
			// Expected matching rows: all 256 rows of part 0 + 64 rows of part 1 (second half, even i).
			wantRows := int64(256 + 64)
			var wantSum int64
			for i := 0; i < 256; i++ {
				wantSum += int64(i)
			}
			for i := 128; i < 256; i += 2 {
				wantSum += int64(1000 + i)
			}
			if matchedRows.Load() != wantRows || sumClientIP.Load() != wantSum {
				t.Fatalf("%s: got (rows=%d, sum=%d) want (rows=%d, sum=%d)", m.name, matchedRows.Load(), sumClientIP.Load(), wantRows, wantSum)
			}
		})
	}

	// Verify all-filter-only scan (e.g., COUNT(*) WHERE ...): ALL columns skipped on part 0!
	var p0AllSkipped atomic.Bool
	var totalRows atomic.Int64
	allFilterOnly := []bool{true, true, true, true}
	_, err := col.ScanProjectedColumnsParallel(ctx, cols[:4], ColumnarBatchScanOptions{
		Workers:                       2,
		ZonePredicates:                preds,
		FilterOnlyColumns:             allFilterOnly,
		ZeroCopyGranules:              true,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
	}, func(_ int, batch *ProjectedColumnBatch) error {
		if batch.PartIdx == 0 {
			allNil := true
			for ci := range batch.Columns {
				if batch.Columns[ci].Int64s != nil || batch.Columns[ci].DictCodes != nil {
					allNil = false
				}
			}
			p0AllSkipped.Store(allNil)
		}
		totalRows.Add(int64(batch.Rows))
		return nil
	})
	if err != nil {
		t.Fatalf("all-filter-only scan: %v", err)
	}
	if !p0AllSkipped.Load() || totalRows.Load() != 512 {
		t.Fatalf("all-filter-only scan: p0AllSkipped=%v totalRows=%d want (true, 512)", p0AllSkipped.Load(), totalRows.Load())
	}
}

func BenchmarkScanProjected_AlwaysTrueFilterOnlySkip(b *testing.B) {
	col, cleanup := openAlwaysTrueZoneTestCollection(b, true)
	defer cleanup()

	const numParts = 12
	const rowsPerPart = 32768
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("p%02d-r%06d", p, i))
			dt := fmt.Sprintf("2013-07-%02d", 2+(i%28))
			docs[i] = []byte(fmt.Sprintf(`{"CounterID":62,"EventDate":%q,"DontCountHits":0,"IsRefresh":0,"OptInt":1,"OptDate":"2013-07-05","ClientIP":%d,"URL":"https://example.org/item/%04d"}`, dt, (p*rowsPerPart+i)%50000, i%2048))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	cols := []string{"CounterID", "EventDate", "DontCountHits", "IsRefresh", "ClientIP", "URL"}
	filterOnly := []bool{true, true, true, true, false, false}
	preds := []ColumnZonePredicate{
		{Column: "CounterID", Op: ColumnZoneOpEq, IntVal: 62},
		{Column: "EventDate", Op: ColumnZoneOpGte, IsString: true, StrVal: "2013-07-01"},
		{Column: "EventDate", Op: ColumnZoneOpLte, IsString: true, StrVal: "2013-07-31"},
		{Column: "DontCountHits", Op: ColumnZoneOpEq, IntVal: 0},
		{Column: "IsRefresh", Op: ColumnZoneOpEq, IntVal: 0},
	}
	ctx := context.Background()

	runWarm := func(opts ColumnarBatchScanOptions) {
		_, err := col.ScanProjectedColumnsParallel(ctx, cols, opts, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err != nil {
			b.Fatalf("warmup: %v", err)
		}
	}

	b.Run("PartBatch_NoFilterOnlySkip", func(b *testing.B) {
		opts := ColumnarBatchScanOptions{
			Workers:                       4,
			ZonePredicates:                preds,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
		}
		runWarm(opts)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, err := col.ScanProjectedColumnsParallel(ctx, cols, opts, func(_ int, batch *ProjectedColumnBatch) error {
				_ = batch.Columns[4].Int64s
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("PartBatch_AlwaysTrueSkip", func(b *testing.B) {
		opts := ColumnarBatchScanOptions{
			Workers:                       4,
			ZonePredicates:                preds,
			FilterOnlyColumns:             filterOnly,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
		}
		runWarm(opts)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, err := col.ScanProjectedColumnsParallel(ctx, cols, opts, func(_ int, batch *ProjectedColumnBatch) error {
				_ = batch.Columns[4].Int64s
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("ZeroCopyGranules_AlwaysTrueSkip", func(b *testing.B) {
		opts := ColumnarBatchScanOptions{
			Workers:                       4,
			ZonePredicates:                preds,
			FilterOnlyColumns:             filterOnly,
			ZeroCopyGranules:              true,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
		}
		runWarm(opts)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, err := col.ScanProjectedColumnsParallel(ctx, cols, opts, func(_ int, batch *ProjectedColumnBatch) error {
				_ = batch.Columns[4].Int64s
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("PreFilter_PartLevel", func(b *testing.B) {
		opts := ColumnarBatchScanOptions{
			Workers:                       4,
			ZonePredicates:                preds,
			PreFilterColumns:              []string{"CounterID", "EventDate", "DontCountHits", "IsRefresh"},
			PreFilter:                     func(_ int, b *ProjectedColumnBatch, _ []bool) (bool, error) { return b.Rows > 0, nil },
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
		}
		runWarm(opts)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, err := col.ScanProjectedColumnsParallel(ctx, cols, opts, func(_ int, batch *ProjectedColumnBatch) error {
				_ = batch.Columns[4].Int64s
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("PreFilterGranule_ZeroCopy_AlwaysTrueSkip", func(b *testing.B) {
		opts := ColumnarBatchScanOptions{
			Workers:                       4,
			ZonePredicates:                preds,
			FilterOnlyColumns:             filterOnly,
			PreFilterColumns:              []string{"CounterID", "EventDate", "DontCountHits", "IsRefresh"},
			PreFilterGranule:              func(_ int, b *ProjectedColumnBatch) (bool, error) { return b.Rows > 0, nil },
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
		}
		runWarm(opts)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, err := col.ScanProjectedColumnsParallel(ctx, cols, opts, func(_ int, batch *ProjectedColumnBatch) error {
				_ = batch.Columns[4].Int64s
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
