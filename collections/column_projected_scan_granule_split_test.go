package collections

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type granuleSplitRowSummary struct {
	partIdx int
	day     int64
	amount  int64
	optOk   bool
	optNum  int64
	url     string
	tagOk   bool
	tag     string
}

func granuleSplitCollectRows(
	t *testing.T,
	col *Collection,
	ctx context.Context,
	cols []string,
	opts ColumnarBatchScanOptions,
	onBatch func(workerID int, batch *ProjectedColumnBatch) error,
) ([]granuleSplitRowSummary, ColumnarBatchScanStats) {
	t.Helper()
	var (
		mu   sync.Mutex
		rows []granuleSplitRowSummary
	)
	stats, err := col.ScanProjectedColumnsParallel(ctx, cols, opts, func(workerID int, batch *ProjectedColumnBatch) error {
		if onBatch != nil {
			if err := onBatch(workerID, batch); err != nil {
				return err
			}
		}
		if batch.Rows == 0 {
			return nil
		}
		colByName := make(map[string]*ProjectedColumnSlice, len(batch.Columns))
		for i := range batch.Columns {
			colByName[batch.Columns[i].Name] = &batch.Columns[i]
		}
		dayCol := colByName["day"]
		amtCol := colByName["amount"]
		optCol := colByName["opt_num"]
		urlCol := colByName["url"]
		tagCol := colByName["tag"]

		local := make([]granuleSplitRowSummary, 0, batch.Rows)
		for r := 0; r < batch.Rows; r++ {
			if batch.Visible != nil && !batch.Visible[r] {
				continue
			}
			var rec granuleSplitRowSummary
			rec.partIdx = batch.PartIdx
			if dayCol != nil && len(dayCol.Int64s) == batch.Rows {
				rec.day = dayCol.Int64s[r]
			}
			if amtCol != nil && len(amtCol.Int64s) == batch.Rows {
				rec.amount = amtCol.Int64s[r]
			}
			if optCol != nil && len(optCol.Int64s) == batch.Rows {
				if optCol.Valid == nil || optCol.Valid[r] {
					rec.optOk = true
					rec.optNum = optCol.Int64s[r]
				}
			}
			if urlCol != nil {
				rec.url = granuleSplitReadDictString(urlCol, r)
			}
			if tagCol != nil && (len(tagCol.DictCodes) == batch.Rows || len(tagCol.DictCodesU32) == batch.Rows) {
				if tagCol.Valid == nil || tagCol.Valid[r] {
					rec.tagOk = true
					rec.tag = granuleSplitReadDictString(tagCol, r)
				}
			}
			local = append(local, rec)
		}
		mu.Lock()
		rows = append(rows, local...)
		mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel: %v", err)
	}
	slices.SortFunc(rows, func(a, b granuleSplitRowSummary) int {
		if a.partIdx != b.partIdx {
			if a.partIdx < b.partIdx {
				return -1
			}
			return 1
		}
		if a.day != b.day {
			if a.day < b.day {
				return -1
			}
			return 1
		}
		if a.amount != b.amount {
			if a.amount < b.amount {
				return -1
			}
			return 1
		}
		if a.optOk != b.optOk {
			if !a.optOk {
				return -1
			}
			return 1
		}
		if a.optNum != b.optNum {
			if a.optNum < b.optNum {
				return -1
			}
			return 1
		}
		if a.url != b.url {
			if a.url < b.url {
				return -1
			}
			return 1
		}
		if a.tagOk != b.tagOk {
			if !a.tagOk {
				return -1
			}
			return 1
		}
		if a.tag != b.tag {
			if a.tag < b.tag {
				return -1
			}
			return 1
		}
		return 0
	})
	return rows, stats
}

func granuleSplitReadDictString(col *ProjectedColumnSlice, row int) string {
	var code int
	if len(col.DictCodesU32) > row {
		code = int(col.DictCodesU32[row])
	} else if len(col.DictCodes) > row {
		code = int(col.DictCodes[row])
	} else {
		return ""
	}
	if len(col.DictOffsets) > code+1 {
		return string(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]])
	}
	if len(col.Dict) > code {
		return col.Dict[code]
	}
	if len(col.DictBytes) > code {
		return string(col.DictBytes[code])
	}
	return ""
}

func granuleSplitAssertStatsEqual(t *testing.T, label string, got, want ColumnarBatchScanStats) {
	t.Helper()
	if got != want {
		t.Fatalf("%s stats mismatch:\n got: %+v\nwant: %+v", label, got, want)
	}
}

func granuleSplitAssertRowsEqual(t *testing.T, label string, got, want []granuleSplitRowSummary) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s row count mismatch: got=%d want=%d", label, len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s row[%d] mismatch:\n got: %+v\nwant: %+v", label, i, got[i], want[i])
		}
	}
}

func TestScanProjectedColumnsParallel_IntraPartGranuleSplit_ParallelismAndStats(t *testing.T) {
	const (
		numParts    = 2
		granulesPer = 16
		granuleRows = 8192
		rowsPerPart = granulesPer * granuleRows
		totalRows   = numParts * rowsPerPart
		totalGrans  = numParts * granulesPer
	)

	col, cleanup := openZeroCopyTestCollection(t, "granule_split_parallelism", numParts, rowsPerPart, false)
	defer cleanup()

	globalColumnPartHeaderCache.clear()
	defer globalColumnPartHeaderCache.clear()
	cache := newColumnBlockCache(128 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	defer restore()

	cols := []string{"day", "amount", "opt_num", "url", "tag"}

	// Reference single-worker scan.
	refRows, refStats := granuleSplitCollectRows(t, col, context.Background(), cols, ColumnarBatchScanOptions{
		Workers:                       1,
		ZeroCopyGranules:              true,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		AcceptDictCodesU32:            true,
	}, nil)
	if len(refRows) != totalRows {
		t.Fatalf("ref rows=%d want %d", len(refRows), totalRows)
	}
	if refStats.PartsTotal != numParts || refStats.PartsScanned != numParts || refStats.PartsPruned != 0 ||
		refStats.GranulesScanned != totalGrans || refStats.GranulesPruned != 0 ||
		refStats.RowsScanned != totalRows || refStats.VisibleRows != totalRows {
		t.Fatalf("unexpected ref stats: %+v", refStats)
	}

	// Parallel 16-worker ZeroCopyGranules scan over 2 parts (32 granules):
	// must fan out to >= 4 distinct workers while preserving exact rows and stats.
	var (
		workerSeen   [16]atomic.Bool
		batchSum     atomic.Int64
		batchCount   atomic.Int64
		badPartIdent atomic.Bool
	)
	parRows, parStats := granuleSplitCollectRows(t, col, context.Background(), cols, ColumnarBatchScanOptions{
		Workers:                       16,
		ZeroCopyGranules:              true,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		AcceptDictCodesU32:            true,
	}, func(workerID int, batch *ProjectedColumnBatch) error {
		if workerID < 0 || workerID >= 16 {
			return fmt.Errorf("workerID=%d out of range [0,16)", workerID)
		}
		if batch.Generation == 0 || batch.PartID == 0 || batch.PartIdx < 0 || batch.PartIdx >= numParts {
			badPartIdent.Store(true)
		}
		workerSeen[workerID].Store(true)
		batchCount.Add(1)
		for _, v := range batch.Columns[1].Int64s {
			batchSum.Add(v)
		}
		// Keep each sub-task occupied briefly so distinct workers claim slices deterministically.
		time.Sleep(2 * time.Millisecond)
		return nil
	})
	if badPartIdent.Load() {
		t.Fatalf("observed invalid batch part identity (Generation/PartID/PartIdx)")
	}
	distinctWorkers := 0
	for i := range workerSeen {
		if workerSeen[i].Load() {
			distinctWorkers++
		}
	}
	if distinctWorkers < 4 {
		t.Fatalf("expected >= 4 distinct workers on 2-part 32-granule scan at Workers=16, got %d (batches=%d)", distinctWorkers, batchCount.Load())
	}
	granuleSplitAssertStatsEqual(t, "ZeroCopyGranules Workers=16 vs 1", parStats, refStats)
	granuleSplitAssertRowsEqual(t, "ZeroCopyGranules Workers=16 vs 1", parRows, refRows)

	var wantSum int64
	for _, r := range refRows {
		wantSum += r.amount
	}
	if batchSum.Load() != wantSum {
		t.Fatalf("amount sum=%d want %d", batchSum.Load(), wantSum)
	}

	// Parallel 16-worker PreFilterGranule scan over 2 parts (keeping even granules):
	// must also fan out to >= 4 distinct workers with exact stats and row parity.
	preFilter := func(_ int, pre *ProjectedColumnBatch) (bool, error) {
		days := pre.Columns[0].Int64s
		if len(days) == 0 {
			return false, nil
		}
		return ((days[0] / granuleRows) % 2) == 0, nil
	}
	refPreRows, refPreStats := granuleSplitCollectRows(t, col, context.Background(), cols, ColumnarBatchScanOptions{
		Workers:                       1,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PreFilterColumns:              []string{"day"},
		PreFilterGranule:              preFilter,
	}, nil)

	var preWorkers [16]atomic.Bool
	parPreRows, parPreStats := granuleSplitCollectRows(t, col, context.Background(), cols, ColumnarBatchScanOptions{
		Workers:                       16,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PreFilterColumns:              []string{"day"},
		PreFilterGranule: func(workerID int, pre *ProjectedColumnBatch) (bool, error) {
			if workerID < 0 || workerID >= 16 {
				return false, fmt.Errorf("PreFilterGranule workerID=%d out of range", workerID)
			}
			preWorkers[workerID].Store(true)
			time.Sleep(2 * time.Millisecond)
			return preFilter(workerID, pre)
		},
	}, nil)
	distinctPreWorkers := 0
	for i := range preWorkers {
		if preWorkers[i].Load() {
			distinctPreWorkers++
		}
	}
	if distinctPreWorkers < 4 {
		t.Fatalf("expected >= 4 distinct workers in PreFilterGranule at Workers=16, got %d", distinctPreWorkers)
	}
	granuleSplitAssertStatsEqual(t, "PreFilterGranule Workers=16 vs 1", parPreStats, refPreStats)
	granuleSplitAssertRowsEqual(t, "PreFilterGranule Workers=16 vs 1", parPreRows, refPreRows)
}

func TestScanProjectedColumnsParallel_IntraPartGranuleSplit_FullParity(t *testing.T) {
	const (
		numParts    = 2
		granulesPer = 16
		granuleRows = 8192
		rowsPerPart = granulesPer * granuleRows
	)

	col, cleanup := openZeroCopyTestCollection(t, "granule_split_parity", numParts, rowsPerPart, false)
	defer cleanup()

	globalColumnPartHeaderCache.clear()
	defer globalColumnPartHeaderCache.clear()
	cache := newColumnBlockCache(128 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	defer restore()

	cols := []string{"day", "amount", "opt_num", "url", "tag"}
	ctx := context.Background()

	// 1. PartDictFilter (keep) verifying per-worker LUTs are populated on every active worker.
	t.Run("PartDictFilterKeepPerWorkerLUT", func(t *testing.T) {
		runWithWorkers := func(workers int) ([]granuleSplitRowSummary, ColumnarBatchScanStats, int) {
			type lutKey struct {
				gen     uint64
				partID  uint64
				partIdx int
			}
			workerLUTs := make([]map[lutKey][]bool, workers)
			for i := range workerLUTs {
				workerLUTs[i] = make(map[lutKey][]bool)
			}
			var activeWorkers atomic.Int64
			seenWorker := make([]atomic.Bool, workers)
			rows, stats := granuleSplitCollectRows(t, col, ctx, cols, ColumnarBatchScanOptions{
				Workers:                       workers,
				ZeroCopyGranules:              true,
				SkipStringDictMaterialization: true,
				SkipDictBytesMaterialization:  true,
				PartDictFilter: func(workerID int, generation, partID uint64, partIdx int, lookup func(colName string) (ProjectedColumnSlice, bool)) bool {
					if workerID < 0 || workerID >= workers {
						return false
					}
					urlSlice, ok := lookup("url")
					if !ok || len(urlSlice.DictOffsets) < 2 {
						return false
					}
					lut := make([]bool, len(urlSlice.DictOffsets)-1)
					for code := range lut {
						val := urlSlice.DictArena[urlSlice.DictOffsets[code]:urlSlice.DictOffsets[code+1]]
						lut[code] = bytes.Contains(val, []byte("example.org"))
					}
					workerLUTs[workerID][lutKey{gen: generation, partID: partID, partIdx: partIdx}] = lut
					return true
				},
			}, func(workerID int, batch *ProjectedColumnBatch) error {
				if !seenWorker[workerID].Swap(true) {
					activeWorkers.Add(1)
				}
				k := lutKey{gen: batch.Generation, partID: batch.PartID, partIdx: batch.PartIdx}
				lut, ok := workerLUTs[workerID][k]
				if !ok {
					return fmt.Errorf("worker %d missing PartDictFilter LUT for %+v", workerID, k)
				}
				urlCol := &batch.Columns[3]
				if len(lut) != len(urlCol.DictOffsets)-1 {
					return fmt.Errorf("worker %d LUT len=%d want %d", workerID, len(lut), len(urlCol.DictOffsets)-1)
				}
				return nil
			})
			return rows, stats, int(activeWorkers.Load())
		}
		refRows, refStats, _ := runWithWorkers(1)
		parRows, parStats, _ := runWithWorkers(16)
		granuleSplitAssertStatsEqual(t, "PartDictFilterKeep", parStats, refStats)
		granuleSplitAssertRowsEqual(t, "PartDictFilterKeep", parRows, refRows)
	})

	// 2. PartDictFilter (prune 1 part, prune all parts).
	t.Run("PartDictFilterPrune", func(t *testing.T) {
		for _, mode := range []string{"prune_part0", "prune_all"} {
			t.Run(mode, func(t *testing.T) {
				pdf := func(_ int, _, _ uint64, partIdx int, lookup func(colName string) (ProjectedColumnSlice, bool)) bool {
					if mode == "prune_all" {
						return false
					}
					urlSlice, ok := lookup("url")
					if !ok || len(urlSlice.DictOffsets) < 2 {
						return false
					}
					// Keep only part 1 (URLs contain "/p01/").
					for code := 0; code < len(urlSlice.DictOffsets)-1; code++ {
						if bytes.Contains(urlSlice.DictArena[urlSlice.DictOffsets[code]:urlSlice.DictOffsets[code+1]], []byte("/p01/")) {
							return true
						}
					}
					return false
				}
				refRows, refStats := granuleSplitCollectRows(t, col, ctx, cols, ColumnarBatchScanOptions{
					Workers:                       1,
					ZeroCopyGranules:              true,
					SkipStringDictMaterialization: true,
					SkipDictBytesMaterialization:  true,
					PartDictFilter:                pdf,
				}, nil)
				parRows, parStats := granuleSplitCollectRows(t, col, ctx, cols, ColumnarBatchScanOptions{
					Workers:                       16,
					ZeroCopyGranules:              true,
					SkipStringDictMaterialization: true,
					SkipDictBytesMaterialization:  true,
					PartDictFilter:                pdf,
				}, nil)
				granuleSplitAssertStatsEqual(t, mode, parStats, refStats)
				granuleSplitAssertRowsEqual(t, mode, parRows, refRows)
			})
		}
	})

	// 3. PreFilterGranule: all-pruned, 1-part-pruned, and lazy payload PartDictFilter + GranuleDictColFilter.
	t.Run("PreFilterGranuleAndDictFilters", func(t *testing.T) {
		// 3a. All pruned
		refRows, refStats := granuleSplitCollectRows(t, col, ctx, cols, ColumnarBatchScanOptions{
			Workers:          1,
			PreFilterColumns: []string{"day"},
			PreFilterGranule: func(_ int, _ *ProjectedColumnBatch) (bool, error) { return false, nil },
		}, nil)
		parRows, parStats := granuleSplitCollectRows(t, col, ctx, cols, ColumnarBatchScanOptions{
			Workers:          16,
			PreFilterColumns: []string{"day"},
			PreFilterGranule: func(_ int, _ *ProjectedColumnBatch) (bool, error) { return false, nil },
		}, nil)
		granuleSplitAssertStatsEqual(t, "PreFilterAllPruned", parStats, refStats)
		granuleSplitAssertRowsEqual(t, "PreFilterAllPruned", parRows, refRows)
		if parStats.PartsPruned != numParts || parStats.PreFilterPartsPruned != numParts || parStats.PartsScanned != 0 {
			t.Fatalf("unexpected all-pruned stats: %+v", parStats)
		}

		// 3b. Prune part 0, keep subset of part 1 + GranuleDictColFilter + lazy payload PartDictFilter
		runCombo := func(workers int, rejectPayloadDict bool) ([]granuleSplitRowSummary, ColumnarBatchScanStats) {
			type lutKey struct {
				gen     uint64
				partID  uint64
				partIdx int
			}
			workerLUTs := make([]map[lutKey][]bool, workers)
			for i := range workerLUTs {
				workerLUTs[i] = make(map[lutKey][]bool)
			}
			return granuleSplitCollectRows(t, col, ctx, cols, ColumnarBatchScanOptions{
				Workers:                       workers,
				SkipStringDictMaterialization: true,
				SkipDictBytesMaterialization:  true,
				PreFilterColumns:              []string{"day"},
				PreFilterGranule: func(_ int, pre *ProjectedColumnBatch) (bool, error) {
					days := pre.Columns[0].Int64s
					return len(days) > 0 && days[0] >= 100000 && ((days[0]/granuleRows)%3 == 0), nil
				},
				PartDictFilter: func(workerID int, generation, partID uint64, partIdx int, lookup func(colName string) (ProjectedColumnSlice, bool)) bool {
					if rejectPayloadDict {
						return false
					}
					urlSlice, ok := lookup("url")
					if !ok || len(urlSlice.DictOffsets) < 2 {
						return false
					}
					lut := make([]bool, len(urlSlice.DictOffsets)-1)
					for code := range lut {
						val := urlSlice.DictArena[urlSlice.DictOffsets[code]:urlSlice.DictOffsets[code+1]]
						lut[code] = bytes.Contains(val, []byte("item-000"))
					}
					workerLUTs[workerID][lutKey{gen: generation, partID: partID, partIdx: partIdx}] = lut
					return true
				},
				GranuleDictColFilterCols: []string{"url"},
				GranuleDictColFilter: func(workerID int, generation, partID uint64, partIdx int, c *ProjectedColumnSlice, visible []bool) bool {
					lut, ok := workerLUTs[workerID][lutKey{gen: generation, partID: partID, partIdx: partIdx}]
					if !ok {
						t.Errorf("worker %d missing lazy payload PartDictFilter LUT in GranuleDictColFilter", workerID)
						return false
					}
					for r, code := range c.DictCodes {
						if (visible == nil || visible[r]) && int(code) < len(lut) && lut[code] {
							return true
						}
					}
					return false
				},
			}, func(workerID int, batch *ProjectedColumnBatch) error {
				if _, ok := workerLUTs[workerID][lutKey{gen: batch.Generation, partID: batch.PartID, partIdx: batch.PartIdx}]; !ok {
					return fmt.Errorf("worker %d missing lazy payload LUT in fn", workerID)
				}
				return nil
			})
		}
		for _, reject := range []bool{false, true} {
			name := "keep"
			if reject {
				name = "reject_payload_dict"
			}
			refR, refS := runCombo(1, reject)
			parR, parS := runCombo(16, reject)
			granuleSplitAssertStatsEqual(t, "PreFilterCombo/"+name, parS, refS)
			granuleSplitAssertRowsEqual(t, "PreFilterCombo/"+name, parR, refR)
		}
	})

	// 4. ZonePredicates & FilterOnlyColumns (verify AlwaysTrueParts & SkippedFilterOnlyColParts parity).
	t.Run("ZonePredicatesAndFilterOnlyColumns", func(t *testing.T) {
		zoneCases := []struct {
			name       string
			preds      []ColumnZonePredicate
			filterOnly []bool
		}{
			{
				name: "int_range_partial_granules",
				preds: []ColumnZonePredicate{
					{Column: "day", Op: ColumnZoneOpGte, IntVal: 4 * granuleRows},
					{Column: "day", Op: ColumnZoneOpLt, IntVal: 100000 + 6*granuleRows},
				},
			},
			{
				name: "always_true_filter_only_skip",
				preds: []ColumnZonePredicate{
					{Column: "day", Op: ColumnZoneOpGte, IntVal: 0},
					{Column: "amount", Op: ColumnZoneOpGte, IntVal: 1000},
				},
				filterOnly: []bool{true, false, false, false, false},
			},
			{
				name: "string_zone_prunes_part0",
				preds: []ColumnZonePredicate{
					{Column: "url", Op: ColumnZoneOpGte, IsString: true, StrVal: "https://example.org/p01/"},
				},
			},
		}
		for _, tc := range zoneCases {
			t.Run(tc.name, func(t *testing.T) {
				refRows, refStats := granuleSplitCollectRows(t, col, ctx, cols, ColumnarBatchScanOptions{
					Workers:                       1,
					ZeroCopyGranules:              true,
					SkipStringDictMaterialization: true,
					SkipDictBytesMaterialization:  true,
					ZonePredicates:                tc.preds,
					FilterOnlyColumns:             tc.filterOnly,
				}, nil)
				parRows, parStats := granuleSplitCollectRows(t, col, ctx, cols, ColumnarBatchScanOptions{
					Workers:                       16,
					ZeroCopyGranules:              true,
					SkipStringDictMaterialization: true,
					SkipDictBytesMaterialization:  true,
					ZonePredicates:                tc.preds,
					FilterOnlyColumns:             tc.filterOnly,
				}, nil)
				granuleSplitAssertStatsEqual(t, tc.name, parStats, refStats)
				granuleSplitAssertRowsEqual(t, tc.name, parRows, refRows)
				if tc.name == "always_true_filter_only_skip" {
					if parStats.AlwaysTrueParts != numParts || parStats.SkippedFilterOnlyColParts != numParts {
						t.Fatalf("always_true_filter_only_skip expected AlwaysTrueParts=%d SkippedFilterOnlyColParts=%d, got %+v", numParts, numParts, parStats)
					}
				}
			})
		}
	})

	// 5. Cache-disabled fallback safety (must not duplicate rows).
	t.Run("CacheDisabledFallback", func(t *testing.T) {
		restoreOff := setGlobalColumnBlockCacheForTest(newColumnBlockCache(0))
		defer restoreOff()
		refRows, refStats := granuleSplitCollectRows(t, col, ctx, cols, ColumnarBatchScanOptions{
			Workers:          1,
			ZeroCopyGranules: true,
		}, nil)
		parRows, parStats := granuleSplitCollectRows(t, col, ctx, cols, ColumnarBatchScanOptions{
			Workers:          16,
			ZeroCopyGranules: true,
		}, nil)
		granuleSplitAssertStatsEqual(t, "CacheDisabled", parStats, refStats)
		granuleSplitAssertRowsEqual(t, "CacheDisabled", parRows, refRows)
	})

	// 6. RLS pushdown parity (EnforceRLS: true with declarative TenantField).
	t.Run("RLSPushdownParity", func(t *testing.T) {
		rlsCol, rlsCleanup := openZeroCopyTestCollection(t, "granule_split_rls", numParts, rowsPerPart, false)
		defer rlsCleanup()
		rlsCol.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "tag"})
		ctxAlpha := WithPrincipal(context.Background(), Principal{TenantID: "alpha"})

		for _, usePre := range []bool{false, true} {
			mode := "ZeroCopy"
			if usePre {
				mode = "PreFilterGranule"
			}
			t.Run(mode, func(t *testing.T) {
				mkOpts := func(workers int) ColumnarBatchScanOptions {
					o := ColumnarBatchScanOptions{
						Workers:                       workers,
						EnforceRLS:                    true,
						SkipStringDictMaterialization: true,
						SkipDictBytesMaterialization:  true,
					}
					if usePre {
						o.PreFilterColumns = []string{"day"}
						o.PreFilterGranule = func(_ int, pre *ProjectedColumnBatch) (bool, error) {
							days := pre.Columns[0].Int64s
							return len(days) > 0 && ((days[0]/granuleRows)%2 == 0), nil
						}
					} else {
						o.ZeroCopyGranules = true
					}
					return o
				}
				refRows, refStats := granuleSplitCollectRows(t, rlsCol, ctxAlpha, []string{"day", "amount"}, mkOpts(1), nil)
				parRows, parStats := granuleSplitCollectRows(t, rlsCol, ctxAlpha, []string{"day", "amount"}, mkOpts(16), nil)
				if len(refRows) == 0 {
					t.Fatalf("expected non-zero RLS alpha rows")
				}
				granuleSplitAssertStatsEqual(t, "RLS/"+mode, parStats, refStats)
				granuleSplitAssertRowsEqual(t, "RLS/"+mode, parRows, refRows)
			})
		}
	})

	// 7. Mutation visibility parity (partial Delete + full-part Delete + Update).
	t.Run("MutationVisibilityParity", func(t *testing.T) {
		mutCol, mutCleanup := openZeroCopyTestCollection(t, "granule_split_mut", numParts, rowsPerPart, false)
		defer mutCleanup()

		// Delete every 3rd row in part 0 and ALL rows in part 1 (exercises both partial visibility and 0-visible part!).
		var delIDs [][]byte
		for i := 0; i < rowsPerPart; i += 3 {
			delIDs = append(delIDs, []byte(fmt.Sprintf("p00-r%06d", i)))
		}
		for i := 0; i < rowsPerPart; i++ {
			delIDs = append(delIDs, []byte(fmt.Sprintf("p01-r%06d", i)))
		}
		if deleted, err := mutCol.DeleteBatch(delIDs); err != nil || deleted != len(delIDs) {
			t.Fatalf("DeleteBatch deleted=%d want %d err=%v", deleted, len(delIDs), err)
		}
		// Update rows in part 0 (creates an update mutation part).
		for i := 1; i < 60; i += 3 {
			id := []byte(fmt.Sprintf("p00-r%06d", i))
			doc := []byte(fmt.Sprintf(
				`{"day":%d,"amount":%d,"opt_num":999,"score":1.5,"flag":true,"url":"https://example.org/updated","tag":"alpha"}`,
				i, 777777+i,
			))
			matched, modified, err := mutCol.Update(id, func(_ []byte) ([]byte, bool, error) {
				return doc, true, nil
			})
			if err != nil || !matched || !modified {
				t.Fatalf("Update(%q): matched=%v modified=%v err=%v", id, matched, modified, err)
			}
		}

		for _, usePre := range []bool{false, true} {
			mode := "ZeroCopy"
			if usePre {
				mode = "PreFilterGranule"
			}
			t.Run(mode, func(t *testing.T) {
				mkOpts := func(workers int) ColumnarBatchScanOptions {
					o := ColumnarBatchScanOptions{
						Workers:                       workers,
						SkipStringDictMaterialization: true,
						SkipDictBytesMaterialization:  true,
					}
					if usePre {
						o.PreFilterColumns = []string{"day"}
						o.PreFilterGranule = func(_ int, pre *ProjectedColumnBatch) (bool, error) {
							return len(pre.Columns[0].Int64s) > 0, nil
						}
					} else {
						o.ZeroCopyGranules = true
					}
					return o
				}
				refRows, refStats := granuleSplitCollectRows(t, mutCol, ctx, cols, mkOpts(1), nil)
				parRows, parStats := granuleSplitCollectRows(t, mutCol, ctx, cols, mkOpts(16), nil)
				granuleSplitAssertStatsEqual(t, "Mutation/"+mode, parStats, refStats)
				granuleSplitAssertRowsEqual(t, "Mutation/"+mode, parRows, refRows)
			})
		}
	})

	// 8. Exact 1:1 unsplit path when len(parts) >= workers*2.
	t.Run("UnsplitWhenPartsGeWorkersTimesTwo", func(t *testing.T) {
		col4, cleanup4 := openZeroCopyTestCollection(t, "granule_split_unsplit4", 4, 4*granuleRows, false)
		defer cleanup4()
		refRows, refStats := granuleSplitCollectRows(t, col4, ctx, cols, ColumnarBatchScanOptions{
			Workers:          1,
			ZeroCopyGranules: true,
		}, nil)
		parRows, parStats := granuleSplitCollectRows(t, col4, ctx, cols, ColumnarBatchScanOptions{
			Workers:          2, // len(parts)=4 >= 2*2 -> stays on 1:1 part path
			ZeroCopyGranules: true,
		}, nil)
		granuleSplitAssertStatsEqual(t, "Unsplit4Parts", parStats, refStats)
		granuleSplitAssertRowsEqual(t, "Unsplit4Parts", parRows, refRows)
	})
}

func TestExpandProjectedScanTasksForIntraPartParallelism(t *testing.T) {
	const gr = 8192
	mkTasks := func(granulesPerPart ...int) []projectedScanPartTask {
		out := make([]projectedScanPartTask, len(granulesPerPart))
		for i, g := range granulesPerPart {
			out[i] = projectedScanPartTask{
				partIdx:  i,
				physical: columnManifestAssetRefForScan{Rows: g * gr},
				typedRef: columnManifestAssetRefForScan{Rows: g * gr},
			}
		}
		return out
	}

	// 1. len(parts) >= requestedWorkers*2 stays completely untouched (zero overhead).
	in4 := mkTasks(16, 16, 16, 16)
	got4 := expandProjectedScanTasksForIntraPartParallelism(in4, 2, false, "")
	if len(got4) != 4 {
		t.Fatalf("expected unsplit 4 tasks when len(parts)>=workers*2, got %d", len(got4))
	}
	for i, tk := range got4 {
		if tk.group != nil || tk.blockStart != 0 || tk.blockEnd != 0 {
			t.Fatalf("task[%d] unexpectedly split: %+v", i, tk)
		}
	}

	// 2. Parts with < 4 granules are never split.
	inSmall := mkTasks(1, 2, 3)
	gotSmall := expandProjectedScanTasksForIntraPartParallelism(inSmall, 16, false, "")
	if len(gotSmall) != 3 {
		t.Fatalf("expected small parts unsplit, got %d tasks", len(gotSmall))
	}

	// 3. 2 parts x 16 granules at 16 workers -> 16 tasks (8 per part, 2 granules each, last blockEnd==0).
	got2x16 := expandProjectedScanTasksForIntraPartParallelism(mkTasks(16, 16), 16, false, "")
	if len(got2x16) != 16 {
		t.Fatalf("2x16 @ 16w: got %d tasks, want 16", len(got2x16))
	}
	for p := 0; p < 2; p++ {
		base := p * 8
		grp := got2x16[base].group
		if grp == nil || grp.remainingSubTasks.Load() != 8 {
			t.Fatalf("part %d group=%v remaining=%d want 8", p, grp, grp.remainingSubTasks.Load())
		}
		prevEnd := 0
		for s := 0; s < 8; s++ {
			tk := got2x16[base+s]
			if tk.group != grp || tk.partIdx != p {
				t.Fatalf("part %d slice %d mismatch group/partIdx", p, s)
			}
			if tk.blockStart != prevEnd {
				t.Fatalf("part %d slice %d blockStart=%d want %d", p, s, tk.blockStart, prevEnd)
			}
			if s < 7 {
				if tk.blockEnd <= tk.blockStart {
					t.Fatalf("part %d slice %d invalid [%d,%d)", p, s, tk.blockStart, tk.blockEnd)
				}
				prevEnd = tk.blockEnd
			} else if tk.blockEnd != 0 {
				t.Fatalf("part %d last slice blockEnd=%d want 0 sentinel", p, tk.blockEnd)
			}
		}
	}

	// 4. ClickBench 192-core shape: 79 parts x 16 granules @ 192 workers -> ~384 tasks.
	g79 := make([]int, 79)
	for i := range g79 {
		g79[i] = 16
	}
	got79 := expandProjectedScanTasksForIntraPartParallelism(mkTasks(g79...), 192, false, "")
	if len(got79) != 384 {
		t.Fatalf("79x16 @ 192w: got %d tasks, want 384", len(got79))
	}

	// 5. Mixed tiny + huge parts: 1 huge (64 granules) + 3 tiny (1 granule each) @ 16 workers -> 32 tasks.
	gotMixed := expandProjectedScanTasksForIntraPartParallelism(mkTasks(64, 1, 1, 1), 16, false, "")
	if len(gotMixed) != 32 {
		t.Fatalf("mixed @ 16w: got %d tasks, want 32", len(gotMixed))
	}
	if gotMixed[0].group == nil || gotMixed[0].group.remainingSubTasks.Load() != 29 {
		t.Fatalf("expected huge part split into 29 sub-tasks, got %+v", gotMixed[0])
	}
	for i := 29; i < 32; i++ {
		if gotMixed[i].group != nil {
			t.Fatalf("expected tiny part at task %d to stay unsplit", i)
		}
	}
}

func BenchmarkScanProjectedColumnsParallel_IntraPartGranuleSplit(b *testing.B) {
	const (
		numParts    = 2
		granulesPer = 32
		granuleRows = 8192
		rowsPerPart = granulesPer * granuleRows
	)

	col, cleanup := openZeroCopyTestCollection(b, "granule_split_bench", numParts, rowsPerPart, false)
	defer cleanup()

	globalColumnPartHeaderCache.clear()
	defer globalColumnPartHeaderCache.clear()
	cache := newColumnBlockCache(256 << 20)
	restore := setGlobalColumnBlockCacheForTest(cache)
	defer restore()

	cols := []string{"day", "amount", "url"}
	ctx := context.Background()

	// Warm caches once before timing.
	_, err := col.ScanProjectedColumnsParallel(ctx, cols, ColumnarBatchScanOptions{
		Workers:                       1,
		ZeroCopyGranules:              true,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		AcceptDictCodesU32:            true,
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	if err != nil {
		b.Fatalf("warmup scan: %v", err)
	}

	for _, workers := range []int{1, 2, 16} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			var sink atomic.Uint64
			opts := ColumnarBatchScanOptions{
				Workers:                       workers,
				ZeroCopyGranules:              true,
				SkipStringDictMaterialization: true,
				SkipDictBytesMaterialization:  true,
				AcceptDictCodesU32:            true,
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var iterSum atomic.Uint64
				_, err := col.ScanProjectedColumnsParallel(ctx, cols, opts, func(_ int, batch *ProjectedColumnBatch) error {
					days := batch.Columns[0].Int64s
					amts := batch.Columns[1].Int64s
					urlCol := &batch.Columns[2]
					codes := urlCol.DictCodesU32
					arena := urlCol.DictArena
					offs := urlCol.DictOffsets
					var acc uint64
					for r := 0; r < batch.Rows; r++ {
						v := uint64(days[r])*0x9e3779b97f4a7c15 ^ uint64(amts[r])
						if len(codes) > r {
							c := codes[r]
							s := arena[offs[c]:offs[c+1]]
							for k := 0; k < len(s); k++ {
								acc = acc*31 + uint64(s[k]) + v
							}
						}
					}
					iterSum.Add(acc)
					return nil
				})
				if err != nil {
					b.Fatalf("scan: %v", err)
				}
				sink.Store(iterSum.Load())
			}
		})
	}
}
