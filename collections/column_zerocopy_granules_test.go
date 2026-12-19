package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	treedb "treedb.dev"
	"treedb.dev/internal/typedcolumn"
)

func openZeroCopyTestCollection(tb testing.TB, name string, parts, rowsPerPart int, sorted bool) (*Collection, func()) {
	tb.Helper()
	return openZeroCopyTestCollectionWithAmountBase(tb, name, parts, rowsPerPart, sorted, 0)
}

func openZeroCopyTestCollectionWithAmountBase(tb testing.TB, name string, parts, rowsPerPart int, sorted bool, amountBase int64) (*Collection, func()) {
	tb.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	done := func() {
		_ = d.Close()
		cleanup()
	}
	mgr := NewCollectionManager(d)

	sortKeyClause := ""
	if sorted {
		sortKeyClause = `"sort_key": [{"column": "day"}],`
	}
	var colOpts CollectionOptions
	if err := json.Unmarshal([]byte(fmt.Sprintf(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			%s
			"columns": [
				{"name": "day", "path": "day", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "opt_num", "path": "opt_num", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "score", "path": "score", "value_type": "double", "owner": "typed_column_part"},
				{"name": "flag", "path": "flag", "value_type": "bool", "owner": "typed_column_part"},
				{"name": "url", "path": "url", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "tag", "path": "tag", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`, sortKeyClause)), &colOpts); err != nil {
		done()
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name, Options: colOpts}); err != nil {
		done()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		done()
		tb.Fatalf("OpenCollection: %v", err)
	}

	tags := []string{"alpha", "café-🚀", "日本語", ""}
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			day := int64(p*100000 + i)
			amount := amountBase + int64((p+1)*1000+(i%131)*7)
			score := float64(p+1) + float64(i%80)*0.25
			flag := (p+i)%2 == 0
			url := fmt.Sprintf("https://example.org/p%02d/item-%04d?q=café-%d", p, i%256, i%17)
			if i%53 == 0 {
				url = ""
			}
			ids[i] = []byte(fmt.Sprintf("p%02d-r%06d", p, i))
			switch (p + i) % 5 {
			case 0:
				// explicit NULL opt_num and tag
				docs[i] = []byte(fmt.Sprintf(
					`{"day":%d,"amount":%d,"opt_num":null,"score":%.2f,"flag":%t,"url":%q,"tag":null}`,
					day, amount, score, flag, url,
				))
			case 1:
				// missing opt_num and tag
				docs[i] = []byte(fmt.Sprintf(
					`{"day":%d,"amount":%d,"score":%.2f,"flag":%t,"url":%q}`,
					day, amount, score, flag, url,
				))
			default:
				tag := tags[(p+i)%len(tags)]
				docs[i] = []byte(fmt.Sprintf(
					`{"day":%d,"amount":%d,"opt_num":%d,"score":%.2f,"flag":%t,"url":%q,"tag":%q}`,
					day, amount, amount*3, score, flag, url, tag,
				))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			done()
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	return col, done
}

type zcDecodedRow struct {
	partIdx       int
	physRow       int
	day           int64
	amount        int64
	optNumValid   bool
	optNumMissing bool
	optNum        int64
	score         float64
	flag          bool
	url           string
	urlRuneLen    int
	tagValid      bool
	tagMissing    bool
	tag           string
}

func collectProjectedRows(
	t *testing.T,
	col *Collection,
	cols []string,
	opts ColumnarBatchScanOptions,
) ([]zcDecodedRow, ColumnarBatchScanStats, int64) {
	t.Helper()
	var (
		mu        sync.Mutex
		rows      []zcDecodedRow
		callbacks atomic.Int64
	)
	stats, err := col.ScanProjectedColumnsParallel(context.Background(), cols, opts, func(workerID int, batch *ProjectedColumnBatch) error {
		callbacks.Add(1)
		local := make([]zcDecodedRow, 0, batch.Rows)
		cDay := batch.Columns[0]
		cAmt := batch.Columns[1]
		cOpt := batch.Columns[2]
		cScore := batch.Columns[3]
		cFlag := batch.Columns[4]
		cURL := batch.Columns[5]
		cTag := batch.Columns[6]

		dictStr := func(c ProjectedColumnSlice, code int64) string {
			idx := int(code)
			if len(c.DictOffsets) > 1 {
				return string(c.DictArena[c.DictOffsets[idx]:c.DictOffsets[idx+1]])
			}
			if c.DictBytes != nil {
				return string(c.DictBytes[idx])
			}
			return c.Dict[idx]
		}

		for r := 0; r < batch.Rows; r++ {
			if batch.Visible != nil && !batch.Visible[r] {
				continue
			}
			physRow := r
			if len(batch.GranulePhysicalFirstRows) > 0 && len(batch.GranuleRowOffsets) == len(batch.GranulePhysicalFirstRows)+1 {
				for g := 0; g < len(batch.GranulePhysicalFirstRows); g++ {
					if r >= batch.GranuleRowOffsets[g] && r < batch.GranuleRowOffsets[g+1] {
						physRow = batch.GranulePhysicalFirstRows[g] + (r - batch.GranuleRowOffsets[g])
						break
					}
				}
			}
			row := zcDecodedRow{
				partIdx:       batch.PartIdx,
				physRow:       physRow,
				day:           cDay.Int64s[r],
				amount:        cAmt.Int64s[r],
				optNumValid:   cOpt.Valid == nil || cOpt.Valid[r],
				optNumMissing: cOpt.Missing != nil && cOpt.Missing[r],
				score:         cScore.Float64s[r],
				flag:          cFlag.Bools[r],
				url:           dictStr(cURL, cURL.DictCodes[r]),
				tagValid:      cTag.Valid == nil || cTag.Valid[r],
				tagMissing:    cTag.Missing != nil && cTag.Missing[r],
			}
			if row.optNumValid {
				row.optNum = cOpt.Int64s[r]
			}
			if row.tagValid {
				row.tag = dictStr(cTag, cTag.DictCodes[r])
			}
			if opts.PopulateDictRuneLens && len(cURL.DictRuneLens) > 0 {
				row.urlRuneLen = int(cURL.DictRuneLens[cURL.DictCodes[r]])
			} else {
				row.urlRuneLen = utf8.RuneCountInString(row.url)
			}
			local = append(local, row)
		}
		mu.Lock()
		rows = append(rows, local...)
		mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel(ZeroCopyGranules=%v): %v", opts.ZeroCopyGranules, err)
	}
	slices.SortFunc(rows, func(a, b zcDecodedRow) int {
		if a.partIdx != b.partIdx {
			if a.partIdx < b.partIdx {
				return -1
			}
			return 1
		}
		if a.physRow < b.physRow {
			return -1
		}
		if a.physRow > b.physRow {
			return 1
		}
		return 0
	})
	return rows, stats, callbacks.Load()
}

func TestScanProjectedColumnsParallel_ZeroCopyGranules_ParityAndPointerIdentity(t *testing.T) {
	// 3 parts × 20,000 rows/part = 60,000 rows, 3 granules/part (8192 + 8192 + 3616 = 9 granules total).
	// Keep amount wider than the compact integer cache representations.
	col, cleanup := openZeroCopyTestCollectionWithAmountBase(t, "zc_parity", 3, 20000, true, 1<<33)
	defer cleanup()

	cache := newColumnBlockCache(64 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	defer func() {
		restore()
		cache.Close()
	}()

	cols := []string{"day", "amount", "opt_num", "score", "flag", "url", "tag"}
	baseOpts := ColumnarBatchScanOptions{
		Workers:                       4,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PopulateDictRuneLens:          true,
		ZeroCopyGranules:              false,
	}
	zcOpts := baseOpts
	zcOpts.ZeroCopyGranules = true

	// Warm cache via baseline scan, then compare baseline vs ZeroCopyGranules.
	wantRows, wantStats, baseCallbacks := collectProjectedRows(t, col, cols, baseOpts)
	if baseCallbacks != 3 {
		t.Fatalf("baseline callbacks=%d want 3 parts", baseCallbacks)
	}
	gotRows, gotStats, zcCallbacks := collectProjectedRows(t, col, cols, zcOpts)
	if zcCallbacks != 9 {
		t.Fatalf("ZeroCopyGranules callbacks=%d want 9 granules", zcCallbacks)
	}
	if gotStats != wantStats {
		t.Fatalf("stats mismatch: zc=%+v want=%+v", gotStats, wantStats)
	}
	if len(gotRows) != len(wantRows) {
		t.Fatalf("row count mismatch: got=%d want=%d", len(gotRows), len(wantRows))
	}
	for i := range wantRows {
		if gotRows[i] != wantRows[i] {
			t.Fatalf("row %d mismatch:\n got=%+v\nwant=%+v", i, gotRows[i], wantRows[i])
		}
	}

	// Verify true zero-copy pointer identity: slices handed to callback must
	// alias the exact cached granule backing arrays (zero memmove) and share the
	// exact same DictArena/DictOffsets/DictRuneLens across all granules of a part.
	type partPtrs struct {
		dictArena   *byte
		dictOffsets *uint32
		dictRuneLen *uint32
		granules    int
		int64Ptrs   map[int]*int64
		float64Ptrs map[int]*float64
		boolPtrs    map[int]*bool
		codePtrs    map[int]*uint32
		validPtrs   map[int]*bool
		missingPtrs map[int]*bool
	}
	recordPass := func() map[int]*partPtrs {
		var mu sync.Mutex
		seen := make(map[int]*partPtrs)
		borrowOpts := zcOpts
		borrowOpts.AcceptDictCodesU32 = true
		_, err := col.ScanProjectedColumnsParallel(context.Background(), cols, borrowOpts, func(workerID int, batch *ProjectedColumnBatch) error {
			if batch.Granules != 1 {
				return fmt.Errorf("expected single-granule batch, got Granules=%d", batch.Granules)
			}
			if len(batch.GranuleRowOffsets) != 2 || batch.GranuleRowOffsets[0] != 0 || batch.GranuleRowOffsets[1] != batch.Rows {
				return fmt.Errorf("unexpected GranuleRowOffsets=%v for Rows=%d", batch.GranuleRowOffsets, batch.Rows)
			}
			if len(batch.GranulePhysicalFirstRows) != 1 {
				return fmt.Errorf("unexpected GranulePhysicalFirstRows=%v", batch.GranulePhysicalFirstRows)
			}
			firstRow := batch.GranulePhysicalFirstRows[0]
			mu.Lock()
			defer mu.Unlock()
			pp, ok := seen[batch.PartIdx]
			if !ok {
				pp = &partPtrs{
					dictArena:   &batch.Columns[5].DictArena[0],
					dictOffsets: &batch.Columns[5].DictOffsets[0],
					dictRuneLen: &batch.Columns[5].DictRuneLens[0],
					int64Ptrs:   make(map[int]*int64),
					float64Ptrs: make(map[int]*float64),
					boolPtrs:    make(map[int]*bool),
					codePtrs:    make(map[int]*uint32),
					validPtrs:   make(map[int]*bool),
					missingPtrs: make(map[int]*bool),
				}
				seen[batch.PartIdx] = pp
			} else {
				if &batch.Columns[5].DictArena[0] != pp.dictArena {
					return fmt.Errorf("part %d: DictArena pointer changed across granules", batch.PartIdx)
				}
				if &batch.Columns[5].DictOffsets[0] != pp.dictOffsets {
					return fmt.Errorf("part %d: DictOffsets pointer changed across granules", batch.PartIdx)
				}
				if &batch.Columns[5].DictRuneLens[0] != pp.dictRuneLen {
					return fmt.Errorf("part %d: DictRuneLens pointer changed across granules", batch.PartIdx)
				}
			}
			pp.granules++
			pp.int64Ptrs[firstRow] = &batch.Columns[1].Int64s[0]
			pp.float64Ptrs[firstRow] = &batch.Columns[3].Float64s[0]
			pp.boolPtrs[firstRow] = &batch.Columns[4].Bools[0]
			if len(batch.Columns[5].DictCodesU32) != batch.Rows {
				return fmt.Errorf("expected borrowed uint32 dictionary codes for all %d rows", batch.Rows)
			}
			pp.codePtrs[firstRow] = &batch.Columns[5].DictCodesU32[0]
			if len(batch.Columns[2].Valid) > 0 {
				pp.validPtrs[firstRow] = &batch.Columns[2].Valid[0]
			}
			if len(batch.Columns[2].Missing) > 0 {
				pp.missingPtrs[firstRow] = &batch.Columns[2].Missing[0]
			}
			return nil
		})
		if err != nil {
			t.Fatalf("pointer identity pass: %v", err)
		}
		return seen
	}

	p1 := recordPass()
	p2 := recordPass()
	for partIdx, a := range p1 {
		b := p2[partIdx]
		if a.granules != 3 || b.granules != 3 {
			t.Fatalf("part %d granules=%d/%d want 3", partIdx, a.granules, b.granules)
		}
		for firstRow, ptr := range a.int64Ptrs {
			if b.int64Ptrs[firstRow] != ptr {
				t.Fatalf("part %d firstRow=%d: Int64s not zero-copy borrowed from cache", partIdx, firstRow)
			}
			if b.float64Ptrs[firstRow] != a.float64Ptrs[firstRow] {
				t.Fatalf("part %d firstRow=%d: Float64s not zero-copy borrowed from cache", partIdx, firstRow)
			}
			if b.boolPtrs[firstRow] != a.boolPtrs[firstRow] {
				t.Fatalf("part %d firstRow=%d: Bools not zero-copy borrowed from cache", partIdx, firstRow)
			}
			if b.codePtrs[firstRow] != a.codePtrs[firstRow] {
				t.Fatalf("part %d firstRow=%d: DictCodesU32 not zero-copy borrowed from cache", partIdx, firstRow)
			}
			if b.validPtrs[firstRow] != a.validPtrs[firstRow] {
				t.Fatalf("part %d firstRow=%d: Valid not zero-copy borrowed from cache", partIdx, firstRow)
			}
			if b.missingPtrs[firstRow] != a.missingPtrs[firstRow] {
				t.Fatalf("part %d firstRow=%d: Missing not zero-copy borrowed from cache", partIdx, firstRow)
			}
		}
	}
}

func TestScanProjectedColumnsParallel_ZeroCopyGranules_ZonePruningDeletesAndFallbacks(t *testing.T) {
	// 1. Zone pruning + fallbacks on sorted collection.
	t.Run("ZonePruningAndFallbacks", func(t *testing.T) {
		col, cleanup := openZeroCopyTestCollection(t, "zc_zone_fallback", 3, 20000, true)
		defer cleanup()

		cache := newColumnBlockCache(64 << 20)
		restore := setGlobalColumnBlockCacheForTest(cache)
		defer func() {
			restore()
			cache.Close()
		}()

		cols := []string{"day", "amount", "opt_num", "score", "flag", "url", "tag"}
		zonePreds := []ColumnZonePredicate{
			{Column: "day", Op: ColumnZoneOpGte, IntVal: 108192}, // skips part 0 completely and granule 0 of part 1
			{Column: "day", Op: ColumnZoneOpLt, IntVal: 208192},  // skips granules 1 & 2 of part 2
		}

		wantRows, wantStats, _ := collectProjectedRows(t, col, cols, ColumnarBatchScanOptions{
			Workers:                       2,
			ZonePredicates:                zonePreds,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
			ZeroCopyGranules:              false,
		})
		gotRows, gotStats, zcCallbacks := collectProjectedRows(t, col, cols, ColumnarBatchScanOptions{
			Workers:                       2,
			ZonePredicates:                zonePreds,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
			ZeroCopyGranules:              true,
		})
		if gotStats != wantStats {
			t.Fatalf("zone pruned stats mismatch: got=%+v want=%+v", gotStats, wantStats)
		}
		if gotStats.GranulesPruned == 0 || zcCallbacks != gotStats.GranulesScanned {
			t.Fatalf("expected granule pruning + 1 callback per kept granule: callbacks=%d stats=%+v", zcCallbacks, gotStats)
		}
		if !slices.Equal(gotRows, wantRows) {
			t.Fatalf("zone pruned rows mismatch: got=%d want=%d", len(gotRows), len(wantRows))
		}

		// Fallback 1: IncludeDocIDs=true must cleanly fall back and populate DocIDs.
		var docCount atomic.Int64
		var docCallbacks atomic.Int64
		stDoc, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"day"}, ColumnarBatchScanOptions{
			Workers:          2,
			IncludeDocIDs:    true,
			ZeroCopyGranules: true,
		}, func(workerID int, batch *ProjectedColumnBatch) error {
			docCallbacks.Add(1)
			if len(batch.DocIDs) != batch.Rows {
				return fmt.Errorf("expected DocIDs len=%d got %d", batch.Rows, len(batch.DocIDs))
			}
			docCount.Add(int64(len(batch.DocIDs)))
			return nil
		})
		if err != nil {
			t.Fatalf("IncludeDocIDs fallback: %v", err)
		}
		if docCount.Load() != 60000 || docCallbacks.Load() != 3 || stDoc.PartsScanned != 3 {
			t.Fatalf("IncludeDocIDs fallback mismatch: docs=%d callbacks=%d stats=%+v", docCount.Load(), docCallbacks.Load(), stDoc)
		}

		// Fallback 2: PreFilter != nil must cleanly fall back to PreFilter path.
		var preCalls atomic.Int64
		_, err = col.ScanProjectedColumnsParallel(context.Background(), []string{"day", "amount"}, ColumnarBatchScanOptions{
			Workers:          2,
			ZeroCopyGranules: true,
			PreFilterColumns: []string{"day"},
			PreFilter: func(workerID int, batch *ProjectedColumnBatch, keepGranules []bool) (bool, error) {
				preCalls.Add(1)
				return true, nil
			},
		}, func(workerID int, batch *ProjectedColumnBatch) error {
			return nil
		})
		if err != nil || preCalls.Load() != 3 {
			t.Fatalf("PreFilter fallback: err=%v preCalls=%d want 3", err, preCalls.Load())
		}

		// Fallback 3: Zero projected columns must cleanly fall back.
		var zeroColRows atomic.Int64
		_, err = col.ScanProjectedColumnsParallel(context.Background(), nil, ColumnarBatchScanOptions{
			Workers:          2,
			ZeroCopyGranules: true,
		}, func(workerID int, batch *ProjectedColumnBatch) error {
			zeroColRows.Add(int64(batch.Rows))
			return nil
		})
		if err != nil || zeroColRows.Load() != 60000 {
			t.Fatalf("zero-column fallback: err=%v rows=%d want 60000", err, zeroColRows.Load())
		}

		// Fallback 4: Callback error must stop scan and propagate exact error.
		sentinelErr := errors.New("stop early")
		_, err = col.ScanProjectedColumnsParallel(context.Background(), []string{"day"}, ColumnarBatchScanOptions{
			Workers:          1,
			ZeroCopyGranules: true,
		}, func(workerID int, batch *ProjectedColumnBatch) error {
			return sentinelErr
		})
		if !errors.Is(err, sentinelErr) {
			t.Fatalf("expected sentinel error, got %v", err)
		}

		// Fallback 5: Disabled block cache must cleanly fall back.
		restoreDisabled := setGlobalColumnBlockCacheForTest(newColumnBlockCache(0))
		disabledRows, disabledStats, disabledCallbacks := collectProjectedRows(t, col, cols, ColumnarBatchScanOptions{
			Workers:          2,
			ZeroCopyGranules: true,
		})
		restoreDisabled()
		if disabledCallbacks != 3 || disabledStats.RowsScanned != 60000 || len(disabledRows) != 60000 {
			t.Fatalf("disabled cache fallback: callbacks=%d rows=%d stats=%+v", disabledCallbacks, len(disabledRows), disabledStats)
		}
	})

	// 2. Unsorted collection with deletes (including an entire deleted granule + partial granule deletes).
	t.Run("DeletesAndVisibilityParity", func(t *testing.T) {
		col, cleanup := openZeroCopyTestCollection(t, "zc_deletes", 2, 20000, false)
		defer cleanup()

		// Delete ALL rows in granule 0 of part 0 ([0, 8192)) and half of granule 1 ([8192, 12288)).
		delIDs := make([][]byte, 0, 12288)
		for i := 0; i < 12288; i++ {
			delIDs = append(delIDs, []byte(fmt.Sprintf("p00-r%06d", i)))
		}
		if _, err := col.DeleteBatch(delIDs); err != nil {
			t.Fatalf("DeleteBatch: %v", err)
		}

		cache := newColumnBlockCache(64 << 20)
		restore := setGlobalColumnBlockCacheForTest(cache)
		defer func() {
			restore()
			cache.Close()
		}()

		cols := []string{"day", "amount", "opt_num", "score", "flag", "url", "tag"}
		wantRows, wantStats, _ := collectProjectedRows(t, col, cols, ColumnarBatchScanOptions{
			Workers:                       2,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
			ZeroCopyGranules:              false,
		})
		gotRows, gotStats, zcCallbacks := collectProjectedRows(t, col, cols, ColumnarBatchScanOptions{
			Workers:                       2,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
			ZeroCopyGranules:              true,
		})
		if gotStats != wantStats {
			t.Fatalf("deleted visibility stats mismatch: got=%+v want=%+v", gotStats, wantStats)
		}
		// 6 total granules across 2 parts, 1 completely deleted granule skipped => 5 callbacks.
		if zcCallbacks != 5 {
			t.Fatalf("expected 5 callbacks (skipping 1 all-deleted granule), got %d", zcCallbacks)
		}
		if len(gotRows) != 40000-12288 || !slices.Equal(gotRows, wantRows) {
			t.Fatalf("deleted visibility rows mismatch: got=%d want=%d", len(gotRows), len(wantRows))
		}
	})
}

func TestColumnBlockCache_HighCardinalityDictThrashGuard(t *testing.T) {
	// Simulate a tight cache (2 MiB, 4 shards) scanned repeatedly across 48 parts
	// where a single high-cardinality column ("url") has ~64 KiB dict/part
	// (~3.0 MiB total > 2 MiB cache), plus small hot granules ("url" codes and
	// "counter_id" values) totaling ~256 KiB.
	const maxBytes int64 = 2 << 20 // 2 MiB (4 shards)
	cache := newColumnBlockCache(maxBytes)
	defer cache.Close()

	const numParts = 48
	makeDict := func(partIdx int, colTag string) *columnBlockCachedDict {
		// ~64 KiB flat dictionary per part.
		const entries = 1024
		vals := make([]string, entries)
		for i := 0; i < entries; i++ {
			vals[i] = fmt.Sprintf("https://example.org/%s/part-%03d/entry-%04d/pad-xxxxxxxxxxxx", colTag, partIdx, i)
		}
		return newColumnBlockCachedDictFromFlat(nil, nil, vals, nil, nil)
	}
	makeGranule := func(seed int64) *columnBlockCachedGranule {
		vals := make([]int64, 512) // ~4 KiB per granule
		for i := range vals {
			vals[i] = seed + int64(i)
		}
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}

	pks := make([]columnBlockPartKey, numParts)
	dicts := make([]*columnBlockCachedDict, numParts)
	granules := make([]*columnBlockCachedGranule, numParts)
	for p := 0; p < numParts; p++ {
		pks[p] = i5BlockCachePartKey("/tmp/thrash_guard", "ns", uint32(p+1), 0)
		dicts[p] = makeDict(p, "url")
		granules[p] = makeGranule(int64(p * 1000))
	}

	runScan := func() (dictHits, granHits int) {
		for p := 0; p < numParts; p++ {
			if _, ok := cache.getDict(pks[p], "url", columnBlockDictModeValuesByCode); ok {
				dictHits++
			} else {
				cache.putDict(pks[p], "url", columnBlockDictModeValuesByCode, dicts[p])
			}
			if _, ok := cache.getGranule(pks[p], "counter_id", 0); ok {
				granHits++
			} else {
				cache.putGranule(pks[p], "counter_id", 0, granules[p])
			}
		}
		return dictHits, granHits
	}

	// Scan 1 (cold): admits up to ~75% soft cap (~1.5 MiB ≈ 21-22 dicts), skips overflow.
	dHits1, gHits1 := runScan()
	if dHits1 != 0 || gHits1 != 0 {
		t.Fatalf("cold scan unexpectedly had hits: dict=%d gran=%d", dHits1, gHits1)
	}
	st1 := cache.Stats()
	if st1.UsedBytes > maxBytes {
		t.Fatalf("scan 1 exceeded maxBytes: used=%d max=%d", st1.UsedBytes, maxBytes)
	}
	if st1.ThrashSkipped == 0 {
		t.Fatalf("expected ThrashSkipped > 0 on oversized single-column dict scan, got 0 (stats=%+v)", st1)
	}

	// Scan 2 & Scan 3 (hot): must retain high dict hit rate AND 100% granule hit rate
	// with zero eviction storm (unlike pure LRU which collapses to 0% dict hits).
	evictsBeforeHot := st1.Evictions
	dHits2, gHits2 := runScan()
	dHits3, gHits3 := runScan()
	st3 := cache.Stats()

	if dHits2 < numParts/3 || dHits3 < numParts/3 {
		t.Fatalf("thrash guard failed to preserve resident dicts on repeated scans: scan2=%d/%d scan3=%d/%d (stats=%+v)",
			dHits2, numParts, dHits3, numParts, st3)
	}
	if gHits2 != numParts || gHits3 != numParts {
		t.Fatalf("oversized dict scan evicted hot granules: granHits scan2=%d/%d scan3=%d/%d", gHits2, numParts, gHits3, numParts)
	}
	if st3.Evictions != evictsBeforeHot {
		t.Fatalf("expected 0 evictions on steady-state hot scans under thrash guard, got delta=%d (before=%d after=%d)",
			st3.Evictions-evictsBeforeHot, evictsBeforeHot, st3.Evictions)
	}
	if st3.UsedBytes > maxBytes {
		t.Fatalf("hot scans exceeded maxBytes: used=%d max=%d", st3.UsedBytes, maxBytes)
	}

	// Switching to a DIFFERENT column ("title") must NOT be blocked by "url"'s cap.
	titleDict := makeDict(0, "title")
	if !cache.putDict(pks[0], "title", columnBlockDictModeValuesByCode, titleDict) {
		t.Fatalf("expected different column 'title' to admit cleanly")
	}
	if _, ok := cache.getDict(pks[0], "title", columnBlockDictModeValuesByCode); !ok {
		t.Fatalf("expected 'title' dict to be resident after admission")
	}

	// Concurrent multi-worker high-cardinality dict storm must stay strictly within budget.
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for iter := 0; iter < 4; iter++ {
				for p := 0; p < numParts; p++ {
					idx := (p + worker*7) % numParts
					if _, ok := cache.getDict(pks[idx], "url", columnBlockDictModeValuesByCode); !ok {
						cache.putDict(pks[idx], "url", columnBlockDictModeValuesByCode, dicts[idx])
					}
					if _, ok := cache.getGranule(pks[idx], "counter_id", 0); !ok {
						cache.putGranule(pks[idx], "counter_id", 0, granules[idx])
					}
				}
			}
		}(w)
	}
	wg.Wait()
	if st := cache.Stats(); st.UsedBytes < 0 || st.UsedBytes > maxBytes {
		t.Fatalf("concurrent storm violated byte budget: stats=%+v", st)
	}

	// Working-set shift: repeatedly querying ONLY the unadmitted tail parts
	// eventually admits them via bounded same-column replacement without evicting granules.
	var tailParts []int
	for p := 0; p < numParts; p++ {
		if _, ok := cache.getDict(pks[p], "url", columnBlockDictModeValuesByCode); !ok {
			tailParts = append(tailParts, p)
		}
	}
	if len(tailParts) == 0 {
		t.Fatalf("expected unadmitted tail parts")
	}
	admittedTail := false
	for round := 0; round < 6 && !admittedTail; round++ {
		for _, p := range tailParts {
			if _, ok := cache.getDict(pks[p], "url", columnBlockDictModeValuesByCode); ok {
				admittedTail = true
				break
			}
			if cache.putDict(pks[p], "url", columnBlockDictModeValuesByCode, dicts[p]) {
				admittedTail = true
				break
			}
		}
	}
	if !admittedTail {
		t.Fatalf("working-set shift failed to eventually admit tail dict")
	}

	// Full reclamation on InvalidateRoot (including zero phantom per-column dict bytes/entries).
	cache.InvalidateRoot("/tmp/thrash_guard")
	if st := cache.Stats(); st.UsedBytes != 0 || st.ActiveEntries != 0 {
		t.Fatalf("after InvalidateRoot: stats=%+v want 0 bytes and 0 entries", st)
	}
	if m := cache.colDictMap.Load(); m != nil {
		for colID, st := range *m {
			if st.bytes.Load() != 0 || st.entries.Load() != 0 {
				t.Fatalf("colID=%d leaked phantom dict usage after InvalidateRoot: bytes=%d entries=%d", colID, st.bytes.Load(), st.entries.Load())
			}
		}
	}
}

func TestColumnBlockCache_LazyValidUTF8_Concurrent(t *testing.T) {
	validVals := make([]string, 512)
	invalidVals := make([]string, 512)
	for i := range validVals {
		validVals[i] = fmt.Sprintf("item-%04d-日本語-café-🚀", i)
		invalidVals[i] = validVals[i]
	}
	invalidVals[400] = "corrupt-\xff-entry"

	dValid := newColumnBlockCachedDictFromFlat(nil, nil, validVals, nil, nil)
	dInvalid := newColumnBlockCachedDictFromFlat(nil, nil, invalidVals, nil, nil)

	if dValid.isValidUTF8Known() || dInvalid.isValidUTF8Known() {
		t.Fatalf("non-ASCII dicts must start with unknown UTF-8 state")
	}

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !dValid.ensureValidUTF8() {
				t.Errorf("dValid.ensureValidUTF8() = false, want true")
			}
			if dInvalid.ensureValidUTF8() {
				t.Errorf("dInvalid.ensureValidUTF8() = true, want false")
			}
		}()
	}
	wg.Wait()

	if !dValid.isValidUTF8Known() || dValid.validUTF8.Load() != columnBlockDictUTF8Valid {
		t.Fatalf("dValid final state=%d want valid", dValid.validUTF8.Load())
	}
	if dInvalid.isValidUTF8Known() || dInvalid.validUTF8.Load() != columnBlockDictUTF8Invalid {
		t.Fatalf("dInvalid final state=%d want invalid", dInvalid.validUTF8.Load())
	}
}

func BenchmarkScanProjectedColumnsParallel_ZeroCopyGranules_AB(b *testing.B) {
	// 4 parts × 65,536 rows/part = 262,144 rows (8 granules/part = 32 granules total).
	col, cleanup := openZeroCopyTestCollection(b, "bench_zc_ab", 4, 65536, true)
	defer cleanup()

	cache := newColumnBlockCache(256 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	defer func() {
		restore()
		cache.Close()
	}()

	cols := []string{"day", "amount", "score", "url"}
	// Warm the cache once before timing.
	warmOpts := ColumnarBatchScanOptions{
		Workers:                       1,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
	}
	if _, err := col.ScanProjectedColumnsParallel(context.Background(), cols, warmOpts, func(int, *ProjectedColumnBatch) error {
		return nil
	}); err != nil {
		b.Fatalf("warm scan: %v", err)
	}

	for _, zeroCopy := range []bool{false, true} {
		name := "ZeroCopyGranules=false"
		if zeroCopy {
			name = "ZeroCopyGranules=true"
		}
		b.Run(name, func(b *testing.B) {
			opts := ColumnarBatchScanOptions{
				Workers:                       1,
				SkipStringDictMaterialization: true,
				SkipDictBytesMaterialization:  true,
				ZeroCopyGranules:              zeroCopy,
			}
			b.ReportAllocs()
			b.ResetTimer()
			var sink int64
			for i := 0; i < b.N; i++ {
				var sum int64
				_, err := col.ScanProjectedColumnsParallel(context.Background(), cols, opts, func(workerID int, batch *ProjectedColumnBatch) error {
					days := batch.Columns[0].Int64s
					amts := batch.Columns[1].Int64s
					codes := batch.Columns[3].DictCodes
					for r := 0; r < batch.Rows; r++ {
						sum += days[r] + amts[r] + codes[r]
					}
					return nil
				})
				if err != nil {
					b.Fatal(err)
				}
				sink += sum
			}
			_ = sink
		})
	}
}

func BenchmarkProjectedDictDecode_NonASCII_LazyUTF8_AB(b *testing.B) {
	const rows = 32768
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:          fields,
		SchemaVersion:   1,
		RowsPerGranule:  8192,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{"url": {ValuesByCode: true}},
	}
	adapterRows := make([]typedColumnAdapterRow, rows)
	for i := 0; i < rows; i++ {
		var u string
		if i%3 == 0 {
			u = fmt.Sprintf("https://example.org/日本語/café/page-%06d?k=🚀&s=%s", i, strings.Repeat("x", 16))
		} else {
			u = fmt.Sprintf("https://cdn.example.org/p/%03d/doc-%06d.html?v=%d", i%128, i, i%997)
		}
		adapterRows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"id":  {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
				"url": {Type: ColumnStoreValueString, Present: true, String: u},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, adapterRows)
	if err != nil {
		b.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := builtPart.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
	if err != nil {
		b.Fatalf("BuildColumnPartImage: %v", err)
	}
	names := []string{"url"}
	projFields := []TypedStorageField{fields[1]}

	for _, popRuneLens := range []bool{false, true} {
		label := "PopulateDictRuneLens=false"
		if popRuneLens {
			label = "PopulateDictRuneLens=true"
		}
		b.Run(label, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			var sink int
			for i := 0; i < b.N; i++ {
				// Fresh single-shot cache per iteration to measure cold/evicted dict decode cost.
				cache := newColumnBlockCache(64 << 20)
				pk := i5BlockCachePartKey("/tmp/bench_lazy_utf8", "ns", uint32(i+1), 0)
				parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
				if err != nil {
					b.Fatal(err)
				}
				if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, pk, true); err != nil {
					b.Fatal(err)
				}
				var scratch typedColumnProjectedBatchScratch
				scratch.skipStringDict = true
				scratch.skipDictBytes = true
				scratch.populateDictRuneLens = popRuneLens
				scanDst := make(map[string][]int64, 1)
				var scanColNames []string
				batch := ProjectedColumnBatch{
					Rows:     parsed.rowCount,
					Granules: parsed.granuleCount,
					Columns:  make([]ProjectedColumnSlice, 1),
				}
				if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, projFields, scanDst, &scanColNames, nil, &batch, cache, pk, true, &scratch); err != nil {
					b.Fatal(err)
				}
				if popRuneLens {
					if !batch.Columns[0].DictValidUTF8 || len(batch.Columns[0].DictRuneLens) == 0 {
						b.Fatal("expected DictValidUTF8=true and DictRuneLens populated")
					}
					sink += len(batch.Columns[0].DictRuneLens)
				} else {
					if batch.Columns[0].DictValidUTF8 {
						b.Fatal("expected deferred DictValidUTF8=false for non-ASCII cold decode")
					}
					sink += len(batch.Columns[0].DictOffsets)
				}
				cache.Close()
			}
			_ = sink
		})
	}
}
