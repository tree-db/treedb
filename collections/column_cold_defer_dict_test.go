package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/typedcolumn"
)

func buildColdDeferDictCollection(t *testing.T, rowsPerPart int) (*Collection, *backenddb.DB, func()) {
	t.Helper()
	d, cleanupErr, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	cleanup := func() {
		if d != nil {
			_ = globalColumnAssetMmapPool.InvalidateRoot(d.ColumnAssetRootDir())
			if bc := activeColumnBlockCache(); bc != nil {
				bc.InvalidateRoot(d.ColumnAssetRootDir())
			}
		}
		_ = cleanupErr()
	}
	mgr := NewCollectionManager(d)
	cols := []ColumnStoreColumn{
		{Name: "grp_id", Path: "grp_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "filter_str", Path: "filter_str", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "heavy_str", Path: "heavy_str", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "aux_str", Path: "aux_str", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
		DocumentFormat:      DocumentFormatJSON,
		Columns:             cols,
		RetainedPayload:     ColumnRetainedPayloadNonColumn,
		ProfileSupport:      ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: true,
	})
	if err != nil {
		cleanup()
		t.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "cold_defer_dict", Options: colOpts}); err != nil {
		cleanup()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("cold_defer_dict")
	if err != nil {
		cleanup()
		t.Fatalf("OpenCollection: %v", err)
	}

	// Single multi-granule part (>= 2 granules at 8192 rows/granule when rowsPerPart=16384):
	//   - Rows [0, rowsPerPart/2):   grp_id = 1, filter_str = "plain_..." (no "target_token")
	//   - Rows [rowsPerPart/2, end): grp_id = 2, filter_str = "target_token_..."
	//   - heavy_str has high-cardinality long strings so its compressed dictionary section is large.
	//   - aux_str mixes ASCII and non-ASCII UTF-8 strings to test DictRuneLens/DictHashes on deferred dicts.
	half := rowsPerPart / 2
	ids := make([][]byte, rowsPerPart)
	docs := make([][]byte, rowsPerPart)
	for r := 0; r < rowsPerPart; r++ {
		grpID := int64(1)
		filterStr := fmt.Sprintf("plain_%03d", r%32)
		if r >= half {
			grpID = 2
			filterStr = fmt.Sprintf("target_token_%03d", r%32)
		}
		seed := uint64(r + 1)
		h1 := (seed*0x9e3779b97f4a7c15 + 1) ^ (seed >> 3)
		h2 := (h1*0xbf58476d1ce4e5b9 + 7) ^ (h1 >> 17)
		h3 := (h2*0x94d049bb133111eb + 13) ^ (h2 >> 19)
		h4 := (h3*0x2545f4914f6cdd1d + 29) ^ (h3 >> 23)
		heavyStr := fmt.Sprintf("https://example.invalid/path/%016x/%016x/%016x/%016x/item_%06d", h1, h2, h3, h4, r)
		auxStr := fmt.Sprintf("café_%04d_%08x", r%512, uint32(h1))

		row := map[string]any{
			"grp_id":     grpID,
			"filter_str": filterStr,
			"heavy_str":  heavyStr,
			"aux_str":    auxStr,
		}
		raw, err := json.Marshal(row)
		if err != nil {
			cleanup()
			t.Fatalf("json.Marshal: %v", err)
		}
		ids[r] = []byte(fmt.Sprintf("r%06d", r))
		docs[r] = raw
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		cleanup()
		t.Fatalf("InsertBatch: %v", err)
	}
	return col, d, cleanup
}

func inspectFirstPartLayoutChecksums(t *testing.T, col *Collection, d *backenddb.DB) (ColumnAssetRef, typedcolumn.ColumnPartImage, *columnPartLayoutChecksums) {
	t.Helper()
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(context.Background(), columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	ref := view.TypedColumnPartRefs[0].Ref
	closeView()
	raw, err := readColumnPhysicalAssetFromManagerIntoWithIntegrity(d.ColumnAssetRootDir(), ref, nil, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("read part: %v", err)
	}
	img, err := typedcolumn.ParseColumnPartImage(raw)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	contractSec, err := img.LayoutContractSection()
	if err != nil {
		t.Fatalf("LayoutContractSection: %v", err)
	}
	contractPayload, err := typedcolumn.DecompressColumnPartLayoutContractSection(contractSec, raw[contractSec.Offset:contractSec.Offset+contractSec.Length])
	if err != nil {
		t.Fatalf("DecompressColumnPartLayoutContractSection: %v", err)
	}
	lc, err := parseColumnPartLayoutChecksumsFast(contractPayload)
	if err != nil {
		t.Fatalf("parseColumnPartLayoutChecksumsFast: %v", err)
	}
	return ref, img, lc
}

func partDictContainsNeedle(col ProjectedColumnSlice, needle []byte) bool {
	if len(col.DictOffsets) > 1 {
		for code := 0; code < len(col.DictOffsets)-1; code++ {
			if bytes.Contains(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]], needle) {
				return true
			}
		}
		return false
	}
	for _, s := range col.Dict {
		if strings.Contains(s, string(needle)) {
			return true
		}
	}
	return false
}

func sliceDictValue(col ProjectedColumnSlice, row int) string {
	var code int
	if col.DictCodesU32 != nil {
		code = int(col.DictCodesU32[row])
	} else {
		code = int(col.DictCodes[row])
	}
	if len(col.DictOffsets) > code+1 {
		return string(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]])
	}
	return col.Dict[code]
}

func TestColdDeferPayloadDict_PrunedPartsNeverVerifyOrDecodeDeferredDicts(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap view requires unix platform")
	}
	ctx := context.Background()
	col, d, cleanup := buildColdDeferDictCollection(t, 16384)
	defer cleanup()

	rootDir := d.ColumnAssetRootDir()
	ref, _, lc := inspectFirstPartLayoutChecksums(t, col, d)
	if !lc.HasDictIndexHeader {
		t.Fatal("expected v2 per-column dictionary index header")
	}
	filterDictSec := lc.Columns["filter_str"].Dictionary
	heavyDictSec := lc.Columns["heavy_str"].Dictionary
	auxDictSec := lc.Columns["aux_str"].Dictionary
	if heavyDictSec.Length <= 64<<10 {
		t.Fatalf("expected heavy_str compressed dictionary > 64 KiB for realistic cold-I/O test, got %d", heavyDictSec.Length)
	}

	assertDictVerified := func(t *testing.T, label string, sec typedcolumn.ColumnPartLayoutContractSection, want bool) {
		t.Helper()
		view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
		if err != nil {
			t.Fatalf("prepare view: %v", err)
		}
		defer closeView()
		rc, err := newColumnPhysicalAssetReadCacheForView(view, ColumnAssetReadIntegrityCachedVerify)
		if err != nil {
			t.Fatalf("newColumnPhysicalAssetReadCacheForView: %v", err)
		}
		defer func() { _ = rc.close() }()
		rc.returnViews = true
		pview, usedLazy, err := rc.acquireProjectedMappedView(ref)
		if err != nil || !usedLazy {
			t.Fatalf("acquireProjectedMappedView: usedLazy=%v err=%v", usedLazy, err)
		}
		got := columnAssetVerifiedSectionCacheContains(rootDir, ref, pview.fileIdentity, sec.Offset, sec.Length, sec.Checksum)
		if got != want {
			t.Fatalf("%s verified-section cache state=%v want %v (off=%d len=%d)", label, got, want, sec.Offset, sec.Length)
		}
	}

	assertDictInBlockCache := func(t *testing.T, cache *columnBlockCache, colName string, want bool) {
		t.Helper()
		pk, ok := columnBlockPartKeyForCleanRoot(filepath.Clean(rootDir), ref)
		if !ok {
			t.Fatal("expected cacheable part key")
		}
		_, hit := cache.getDict(pk, colName, columnBlockDictModeValuesByCode)
		if hit != want {
			t.Fatalf("block cache dict(%q) hit=%v want %v", colName, hit, want)
		}
	}

	projCols := []string{"grp_id", "filter_str", "heavy_str", "aux_str"}

	t.Run("PreFilterGranule_PartDictFilterPrunes", func(t *testing.T) {
		cache := newColumnBlockCache(64 << 20)
		restore := setGlobalColumnBlockCacheForTest(cache)
		defer restore()
		resetAllColdColumnCachesForRoot(rootDir)

		beforeBytes := columnAssetSectionChecksumBytes.Load()
		var rowsOut int64
		stats, err := col.ScanProjectedColumnsParallel(ctx, projCols, ColumnarBatchScanOptions{
			Workers:                       1,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
			PreFilterColumns:              []string{"grp_id"},
			PreFilterGranule: func(_ int, _ *ProjectedColumnBatch) (bool, error) {
				return true, nil
			},
			PartDictFilter: func(_ int, _, _ uint64, _ int, lookup func(string) (ProjectedColumnSlice, bool)) bool {
				c, ok := lookup("filter_str")
				if !ok {
					return true
				}
				return partDictContainsNeedle(c, []byte("definitely_absent_needle"))
			},
		}, func(_ int, b *ProjectedColumnBatch) error {
			rowsOut += int64(b.Rows)
			return nil
		})
		if err != nil {
			t.Fatalf("scan: %v", err)
		}
		deltaBytes := columnAssetSectionChecksumBytes.Load() - beforeBytes
		if rowsOut != 0 || stats.PartsPruned != 1 || stats.PartsScanned != 0 {
			t.Fatalf("expected full prune: rowsOut=%d stats=%+v", rowsOut, stats)
		}
		if deltaBytes >= int64(heavyDictSec.Length) {
			t.Fatalf("expected deferred heavy_str dict (%d B) to be skipped, got total checksum bytes=%d", heavyDictSec.Length, deltaBytes)
		}
		assertDictVerified(t, "filter_str", filterDictSec, true)
		assertDictVerified(t, "heavy_str", heavyDictSec, false)
		assertDictVerified(t, "aux_str", auxDictSec, false)
		assertDictInBlockCache(t, cache, "filter_str", true)
		assertDictInBlockCache(t, cache, "heavy_str", false)
		assertDictInBlockCache(t, cache, "aux_str", false)
	})

	t.Run("PreFilterGranule_GranuleDictColFilterPrunesAllGranules", func(t *testing.T) {
		cache := newColumnBlockCache(64 << 20)
		restore := setGlobalColumnBlockCacheForTest(cache)
		defer restore()
		resetAllColdColumnCachesForRoot(rootDir)

		beforeBytes := columnAssetSectionChecksumBytes.Load()
		var rowsOut int64
		var matchingCodes []bool
		stats, err := col.ScanProjectedColumnsParallel(ctx, projCols, ColumnarBatchScanOptions{
			Workers:                       1,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
			PreFilterColumns:              []string{"grp_id"},
			PreFilterGranule: func(_ int, b *ProjectedColumnBatch) (bool, error) {
				// Keep only granule 0 (grp_id == 1), where filter_str has NO "target_token".
				for _, v := range b.Columns[0].Int64s {
					if v == 1 {
						return true, nil
					}
				}
				return false, nil
			},
			PartDictFilter: func(_ int, _, _ uint64, _ int, lookup func(string) (ProjectedColumnSlice, bool)) bool {
				c, ok := lookup("filter_str")
				if !ok {
					return true
				}
				// Part-level dict DOES contain "target_token" (from granule 1), so PartDictFilter keeps the part!
				n := len(c.DictOffsets) - 1
				matchingCodes = make([]bool, n)
				any := false
				for code := 0; code < n; code++ {
					if bytes.Contains(c.DictArena[c.DictOffsets[code]:c.DictOffsets[code+1]], []byte("target_token")) {
						matchingCodes[code] = true
						any = true
					}
				}
				return any
			},
			GranuleDictColFilterCols: []string{"filter_str"},
			GranuleDictColFilter: func(_ int, _, _ uint64, _ int, c *ProjectedColumnSlice, _ []bool) bool {
				// Granule 0 only has "plain_*" codes, so GranuleDictColFilter prunes it.
				for _, code := range c.DictCodes {
					if int(code) >= 0 && int(code) < len(matchingCodes) && matchingCodes[code] {
						return true
					}
				}
				return false
			},
		}, func(_ int, b *ProjectedColumnBatch) error {
			rowsOut += int64(b.Rows)
			return nil
		})
		if err != nil {
			t.Fatalf("scan: %v", err)
		}
		deltaBytes := columnAssetSectionChecksumBytes.Load() - beforeBytes
		if rowsOut != 0 || stats.PartsPruned != 1 || stats.PartsScanned != 0 {
			t.Fatalf("expected all granules pruned: rowsOut=%d stats=%+v", rowsOut, stats)
		}
		if deltaBytes >= int64(heavyDictSec.Length) {
			t.Fatalf("expected deferred heavy_str dict (%d B) to be skipped when all granules fail GranuleDictColFilter, got total checksum bytes=%d", heavyDictSec.Length, deltaBytes)
		}
		assertDictVerified(t, "filter_str", filterDictSec, true)
		assertDictVerified(t, "heavy_str", heavyDictSec, false)
		assertDictVerified(t, "aux_str", auxDictSec, false)
		assertDictInBlockCache(t, cache, "filter_str", true)
		assertDictInBlockCache(t, cache, "heavy_str", false)
		assertDictInBlockCache(t, cache, "aux_str", false)
	})

	t.Run("NonPreFilter_ZeroCopy_PartDictFilterPrunes", func(t *testing.T) {
		cache := newColumnBlockCache(64 << 20)
		restore := setGlobalColumnBlockCacheForTest(cache)
		defer restore()
		resetAllColdColumnCachesForRoot(rootDir)

		beforeBytes := columnAssetSectionChecksumBytes.Load()
		var rowsOut int64
		stats, err := col.ScanProjectedColumnsParallel(ctx, projCols, ColumnarBatchScanOptions{
			Workers:                       1,
			ZeroCopyGranules:              true,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
			PartDictFilter: func(_ int, _, _ uint64, _ int, lookup func(string) (ProjectedColumnSlice, bool)) bool {
				c, ok := lookup("filter_str")
				if !ok {
					return true
				}
				return partDictContainsNeedle(c, []byte("definitely_absent_needle"))
			},
		}, func(_ int, b *ProjectedColumnBatch) error {
			rowsOut += int64(b.Rows)
			return nil
		})
		if err != nil {
			t.Fatalf("scan: %v", err)
		}
		deltaBytes := columnAssetSectionChecksumBytes.Load() - beforeBytes
		if rowsOut != 0 || stats.PartsPruned != 1 || stats.PartsScanned != 0 {
			t.Fatalf("expected part prune: rowsOut=%d stats=%+v", rowsOut, stats)
		}
		if deltaBytes >= int64(heavyDictSec.Length) {
			t.Fatalf("expected deferred heavy_str dict (%d B) skipped in non-PreFilter path, got checksum bytes=%d", heavyDictSec.Length, deltaBytes)
		}
		assertDictVerified(t, "filter_str", filterDictSec, true)
		assertDictVerified(t, "heavy_str", heavyDictSec, false)
		assertDictVerified(t, "aux_str", auxDictSec, false)
		assertDictInBlockCache(t, cache, "filter_str", true)
		assertDictInBlockCache(t, cache, "heavy_str", false)
		assertDictInBlockCache(t, cache, "aux_str", false)
	})

	t.Run("PartLevelPreFilter_PartDictFilterPrunes", func(t *testing.T) {
		cache := newColumnBlockCache(64 << 20)
		restore := setGlobalColumnBlockCacheForTest(cache)
		defer restore()
		resetAllColdColumnCachesForRoot(rootDir)

		beforeBytes := columnAssetSectionChecksumBytes.Load()
		var rowsOut int64
		stats, err := col.ScanProjectedColumnsParallel(ctx, projCols, ColumnarBatchScanOptions{
			Workers:                       1,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
			PreFilterColumns:              []string{"grp_id"},
			PreFilter: func(_ int, _ *ProjectedColumnBatch, _ []bool) (bool, error) {
				return true, nil
			},
			PartDictFilter: func(_ int, _, _ uint64, _ int, lookup func(string) (ProjectedColumnSlice, bool)) bool {
				c, ok := lookup("filter_str")
				if !ok {
					return true
				}
				return partDictContainsNeedle(c, []byte("definitely_absent_needle"))
			},
		}, func(_ int, b *ProjectedColumnBatch) error {
			rowsOut += int64(b.Rows)
			return nil
		})
		if err != nil {
			t.Fatalf("scan: %v", err)
		}
		deltaBytes := columnAssetSectionChecksumBytes.Load() - beforeBytes
		if rowsOut != 0 || stats.PartsPruned != 1 || stats.PartsScanned != 0 {
			t.Fatalf("expected part-level PreFilter prune: rowsOut=%d stats=%+v", rowsOut, stats)
		}
		if deltaBytes >= int64(heavyDictSec.Length) {
			t.Fatalf("expected deferred heavy_str dict (%d B) skipped in part-level PreFilter path, got checksum bytes=%d", heavyDictSec.Length, deltaBytes)
		}
		assertDictVerified(t, "filter_str", filterDictSec, true)
		assertDictVerified(t, "heavy_str", heavyDictSec, false)
		assertDictVerified(t, "aux_str", auxDictSec, false)
		assertDictInBlockCache(t, cache, "filter_str", true)
		assertDictInBlockCache(t, cache, "heavy_str", false)
		assertDictInBlockCache(t, cache, "aux_str", false)
	})
}

func TestColdDeferPayloadDict_SurvivingGranuleParityAndFailClosedCorruption(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap view requires unix platform")
	}
	ctx := context.Background()
	const totalRows = 16384
	col, d, cleanup := buildColdDeferDictCollection(t, totalRows)
	defer cleanup()

	rootDir := d.ColumnAssetRootDir()
	ref, _, lc := inspectFirstPartLayoutChecksums(t, col, d)
	projCols := []string{"grp_id", "filter_str", "heavy_str", "aux_str"}

	// Reference scan without PartDictFilter / GranuleDictColFilter for rows matching filter_str LIKE '%target_token%'.
	type rowRec struct {
		grpID     int64
		filterStr string
		heavyStr  string
		auxStr    string
	}
	collectRef := func() []rowRec {
		var mu sync.Mutex
		var out []rowRec
		_, err := col.ScanProjectedColumnsParallel(ctx, projCols, ColumnarBatchScanOptions{
			Workers: 1,
		}, func(_ int, b *ProjectedColumnBatch) error {
			mu.Lock()
			defer mu.Unlock()
			for r := 0; r < b.Rows; r++ {
				fs := sliceDictValue(b.Columns[1], r)
				if !strings.Contains(fs, "target_token") {
					continue
				}
				out = append(out, rowRec{
					grpID:     b.Columns[0].Int64s[r],
					filterStr: fs,
					heavyStr:  sliceDictValue(b.Columns[2], r),
					auxStr:    sliceDictValue(b.Columns[3], r),
				})
			}
			return nil
		})
		if err != nil {
			t.Fatalf("reference scan: %v", err)
		}
		sort.Slice(out, func(i, j int) bool { return out[i].heavyStr < out[j].heavyStr })
		return out
	}
	refRows := collectRef()
	if len(refRows) != totalRows/2 {
		t.Fatalf("unexpected ref rows=%d want %d", len(refRows), totalRows/2)
	}

	t.Run("SurvivingGranuleExactParityAllModes", func(t *testing.T) {
		for _, workers := range []int{1, 4} {
			for _, u32 := range []bool{false, true} {
				cache := newColumnBlockCache(64 << 20)
				restore := setGlobalColumnBlockCacheForTest(cache)
				resetAllColdColumnCachesForRoot(rootDir)

				var mu sync.Mutex
				var got []rowRec
				var sawHeavyHashes, sawAuxRuneLens atomic.Bool
				workerLUTs := make([][]bool, workers)

				stats, err := col.ScanProjectedColumnsParallel(ctx, projCols, ColumnarBatchScanOptions{
					Workers:                       workers,
					SkipStringDictMaterialization: true,
					SkipDictBytesMaterialization:  true,
					PopulateDictHashes:            true,
					PopulateDictRuneLens:          true,
					AcceptDictCodesU32:            u32,
					PreFilterColumns:              []string{"grp_id"},
					PreFilterGranule: func(_ int, _ *ProjectedColumnBatch) (bool, error) {
						return true, nil
					},
					PartDictFilter: func(wID int, _, _ uint64, _ int, lookup func(string) (ProjectedColumnSlice, bool)) bool {
						c, ok := lookup("filter_str")
						if !ok || len(c.DictOffsets) < 2 {
							return false
						}
						lut := make([]bool, len(c.DictOffsets)-1)
						any := false
						for code := range lut {
							if bytes.Contains(c.DictArena[c.DictOffsets[code]:c.DictOffsets[code+1]], []byte("target_token")) {
								lut[code] = true
								any = true
							}
						}
						workerLUTs[wID] = lut
						return any
					},
					GranuleDictColFilterCols: []string{"filter_str"},
					GranuleDictColFilter: func(wID int, _, _ uint64, _ int, c *ProjectedColumnSlice, _ []bool) bool {
						lut := workerLUTs[wID]
						if c.DictCodesU32 != nil {
							for _, code := range c.DictCodesU32 {
								if int(code) < len(lut) && lut[code] {
									return true
								}
							}
							return false
						}
						for _, code := range c.DictCodes {
							if int(code) >= 0 && int(code) < len(lut) && lut[code] {
								return true
							}
						}
						return false
					},
				}, func(_ int, b *ProjectedColumnBatch) error {
					if len(b.Columns[2].DictHashes) > 0 {
						sawHeavyHashes.Store(true)
					}
					if len(b.Columns[3].DictRuneLens) > 0 {
						sawAuxRuneLens.Store(true)
					}
					mu.Lock()
					defer mu.Unlock()
					for r := 0; r < b.Rows; r++ {
						fs := sliceDictValue(b.Columns[1], r)
						if !strings.Contains(fs, "target_token") {
							continue
						}
						got = append(got, rowRec{
							grpID:     b.Columns[0].Int64s[r],
							filterStr: fs,
							heavyStr:  sliceDictValue(b.Columns[2], r),
							auxStr:    sliceDictValue(b.Columns[3], r),
						})
					}
					return nil
				})
				restore()
				if err != nil {
					t.Fatalf("workers=%d u32=%v scan: %v", workers, u32, err)
				}
				if stats.PartsScanned != 1 || stats.GranulesPruned == 0 || stats.GranulesScanned == 0 {
					t.Fatalf("workers=%d u32=%v unexpected stats: %+v", workers, u32, stats)
				}
				if !sawHeavyHashes.Load() || !sawAuxRuneLens.Load() {
					t.Fatalf("workers=%d u32=%v expected deferred dict metadata: hashes=%v runeLens=%v", workers, u32, sawHeavyHashes.Load(), sawAuxRuneLens.Load())
				}
				sort.Slice(got, func(i, j int) bool { return got[i].heavyStr < got[j].heavyStr })
				if len(got) != len(refRows) {
					t.Fatalf("workers=%d u32=%v len=%d want %d", workers, u32, len(got), len(refRows))
				}
				for i := range refRows {
					if got[i] != refRows[i] {
						t.Fatalf("workers=%d u32=%v row %d mismatch: got=%+v want=%+v", workers, u32, i, got[i], refRows[i])
					}
				}
			}
		}
	})

	t.Run("CorruptedDeferredDictFailsClosedWhenGranuleSurvives", func(t *testing.T) {
		heavyDictSec := lc.Columns["heavy_str"].Dictionary
		corruptOff := int64(heavyDictSec.Offset + heavyDictSec.Length/2)
		corruptPartFileByteAt(t, rootDir, ref, corruptOff)
		defer corruptPartFileByteAt(t, rootDir, ref, corruptOff) // restore original byte

		// 1. PreFilterGranule + PartDictFilter + GranuleDictColFilter surviving granule -> MUST fail closed with checksum error and 0 rows emitted!
		t.Run("ZeroCopyPreFilterGranule", func(t *testing.T) {
			cache := newColumnBlockCache(64 << 20)
			restore := setGlobalColumnBlockCacheForTest(cache)
			defer restore()
			resetAllColdColumnCachesForRoot(rootDir)

			var fnCalls atomic.Int64
			_, err := col.ScanProjectedColumnsParallel(ctx, projCols, ColumnarBatchScanOptions{
				Workers:                       1,
				SkipStringDictMaterialization: true,
				SkipDictBytesMaterialization:  true,
				PreFilterColumns:              []string{"grp_id"},
				PreFilterGranule:              func(_ int, _ *ProjectedColumnBatch) (bool, error) { return true, nil },
				PartDictFilter: func(_ int, _, _ uint64, _ int, lookup func(string) (ProjectedColumnSlice, bool)) bool {
					c, ok := lookup("filter_str")
					return ok && partDictContainsNeedle(c, []byte("target_token"))
				},
				GranuleDictColFilterCols: []string{"filter_str"},
				GranuleDictColFilter:     func(_ int, _, _ uint64, _ int, _ *ProjectedColumnSlice, _ []bool) bool { return true },
			}, func(_ int, _ *ProjectedColumnBatch) error {
				fnCalls.Add(1)
				return nil
			})
			if err == nil || !strings.Contains(err.Error(), "checksum") {
				t.Fatalf("expected checksum error for corrupted deferred dict, got err=%v", err)
			}
			if fnCalls.Load() != 0 {
				t.Fatalf("expected 0 callback invocations on corrupted deferred dict, got %d", fnCalls.Load())
			}
		})

		// 2. Part-level PreFilter + PartDictFilter surviving -> MUST fail closed with checksum error!
		t.Run("PartLevelPreFilter", func(t *testing.T) {
			cache := newColumnBlockCache(64 << 20)
			restore := setGlobalColumnBlockCacheForTest(cache)
			defer restore()
			resetAllColdColumnCachesForRoot(rootDir)

			var fnCalls atomic.Int64
			_, err := col.ScanProjectedColumnsParallel(ctx, projCols, ColumnarBatchScanOptions{
				Workers:                       1,
				SkipStringDictMaterialization: true,
				SkipDictBytesMaterialization:  true,
				PreFilterColumns:              []string{"grp_id"},
				PreFilter:                     func(_ int, _ *ProjectedColumnBatch, _ []bool) (bool, error) { return true, nil },
				PartDictFilter: func(_ int, _, _ uint64, _ int, lookup func(string) (ProjectedColumnSlice, bool)) bool {
					c, ok := lookup("filter_str")
					return ok && partDictContainsNeedle(c, []byte("target_token"))
				},
			}, func(_ int, _ *ProjectedColumnBatch) error {
				fnCalls.Add(1)
				return nil
			})
			if err == nil || !strings.Contains(err.Error(), "checksum") {
				t.Fatalf("expected checksum error in part-level PreFilter, got err=%v", err)
			}
			if fnCalls.Load() != 0 {
				t.Fatalf("expected 0 callback invocations, got %d", fnCalls.Load())
			}
		})

		// 3. Non-PreFilter + PartDictFilter surviving -> MUST fail closed with checksum error!
		t.Run("NonPreFilter", func(t *testing.T) {
			cache := newColumnBlockCache(64 << 20)
			restore := setGlobalColumnBlockCacheForTest(cache)
			defer restore()
			resetAllColdColumnCachesForRoot(rootDir)

			var fnCalls atomic.Int64
			_, err := col.ScanProjectedColumnsParallel(ctx, projCols, ColumnarBatchScanOptions{
				Workers:                       1,
				ZeroCopyGranules:              true,
				SkipStringDictMaterialization: true,
				SkipDictBytesMaterialization:  true,
				PartDictFilter: func(_ int, _, _ uint64, _ int, lookup func(string) (ProjectedColumnSlice, bool)) bool {
					c, ok := lookup("filter_str")
					return ok && partDictContainsNeedle(c, []byte("target_token"))
				},
			}, func(_ int, _ *ProjectedColumnBatch) error {
				fnCalls.Add(1)
				return nil
			})
			if err == nil || !strings.Contains(err.Error(), "checksum") {
				t.Fatalf("expected checksum error in non-PreFilter path, got err=%v", err)
			}
			if fnCalls.Load() != 0 {
				t.Fatalf("expected 0 callback invocations, got %d", fnCalls.Load())
			}
		})
	})

	t.Run("CorruptedFilterDictFailsClosedEvenWhenPartDictFilterReturnsFalse", func(t *testing.T) {
		filterDictSec := lc.Columns["filter_str"].Dictionary
		corruptOff := int64(filterDictSec.Offset + filterDictSec.Length/2)
		corruptPartFileByteAt(t, rootDir, ref, corruptOff)
		defer corruptPartFileByteAt(t, rootDir, ref, corruptOff)

		cache := newColumnBlockCache(64 << 20)
		restore := setGlobalColumnBlockCacheForTest(cache)
		defer restore()
		resetAllColdColumnCachesForRoot(rootDir)

		_, err := col.ScanProjectedColumnsParallel(ctx, projCols, ColumnarBatchScanOptions{
			Workers:                       1,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
			PreFilterColumns:              []string{"grp_id"},
			PreFilterGranule:              func(_ int, _ *ProjectedColumnBatch) (bool, error) { return true, nil },
			PartDictFilter: func(_ int, _, _ uint64, _ int, lookup func(string) (ProjectedColumnSlice, bool)) bool {
				_, ok := lookup("filter_str")
				if !ok {
					// Even though the callback returns false ("prune") when lookup returns !ok,
					// the verification error must still fail closed!
					return false
				}
				return true
			},
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("expected fail-closed checksum error on corrupted filter dict, got err=%v", err)
		}
	})
}

func TestVerifyColumnPartSections_TwoPassMadviseWillNeedAndCorruption(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap view requires unix platform")
	}

	const rows = 24576
	fields := []TypedStorageField{
		{Name: "c0", Path: "c0", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "c1", Path: "c1", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "c2", Path: "c2", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "c3", Path: "c3", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "d0", Path: "d0", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "d1", Path: "d1", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "d2", Path: "d2", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 8192,
	}
	rowData := make([]typedColumnAdapterRow, rows)
	for i := range rowData {
		seed := uint64(i + 1)
		mix := func(salt uint64) int64 {
			x := (seed*0x9e3779b97f4a7c15 + salt) ^ (seed >> 13)
			x *= 0xbf58476d1ce4e5b9
			return int64(x ^ (x >> 27))
		}
		rowData[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"c0": {Type: ColumnStoreValueInt64, Present: true, Int64: mix(1)},
				"c1": {Type: ColumnStoreValueInt64, Present: true, Int64: mix(2)},
				"c2": {Type: ColumnStoreValueInt64, Present: true, Int64: mix(3)},
				"c3": {Type: ColumnStoreValueInt64, Present: true, Int64: mix(4)},
				"d0": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("d0_%016x_%06d", uint64(mix(5)), i)},
				"d1": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("d1_%016x_%06d", uint64(mix(6)), i)},
				"d2": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("d2_%016x_%06d", uint64(mix(7)), i)},
			},
		}
	}
	built, err := buildTypedColumnAdapterPart(adapterOpts, rowData)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := built.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(built.Part, imgOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	contractSec, err := img.LayoutContractSection()
	if err != nil {
		t.Fatalf("LayoutContractSection: %v", err)
	}
	contractPayload, err := typedcolumn.DecompressColumnPartLayoutContractSection(contractSec, img.Bytes[contractSec.Offset:contractSec.Offset+contractSec.Length])
	if err != nil {
		t.Fatalf("DecompressColumnPartLayoutContractSection: %v", err)
	}
	lc, err := parseColumnPartLayoutChecksumsFast(contractPayload)
	if err != nil {
		t.Fatalf("parseColumnPartLayoutChecksumsFast: %v", err)
	}

	rootDir := t.TempDir()
	assetPath := filepath.Join(rootDir, "part.tcol")
	if err := os.WriteFile(assetPath, img.Bytes, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	f, err := os.Open(assetPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = f.Close() }()
	mapped, err := mmapColumnPhysicalAssetFile(f)
	if err != nil {
		t.Fatalf("mmap: %v", err)
	}
	defer func() { _ = munmapColumnPhysicalAssetFile(mapped) }()

	ref := ColumnAssetRef{FileID: 77, Offset: 0, Length: int64(len(mapped))}
	rc := columnPhysicalAssetReadCache{rootDir: rootDir}
	pview := columnPhysicalAssetProjectedView{
		raw:           mapped,
		reader:        &columnPhysicalAssetSegmentReader{mmap: mapped},
		fileIdentity:  columnAssetVerifiedChecksumFileIdentityFromFile(f),
		sectionScoped: true,
	}

	type madviseEvent struct {
		off           int64
		length        int64
		checksumBytes int64
	}
	installHook := func(mu *sync.Mutex, events *[]madviseEvent) func() {
		fn := func(_ []byte, off, length int64) {
			mu.Lock()
			*events = append(*events, madviseEvent{
				off:           off,
				length:        length,
				checksumBytes: columnAssetSectionChecksumBytes.Load(),
			})
			mu.Unlock()
		}
		columnAssetMadviseWillNeedHook.Store(&fn)
		return func() {
			columnAssetMadviseWillNeedHook.Store(nil)
		}
	}

	t.Run("AllUnverified_TwoPassUpfrontBeforeAnyCRC32", func(t *testing.T) {
		resetAllColdColumnCachesForRoot(rootDir)
		var mu sync.Mutex
		var events []madviseEvent
		restore := installHook(&mu, &events)
		defer restore()

		beforeBytes := columnAssetSectionChecksumBytes.Load()
		cols := []string{"c0", "c1", "c2", "c3"}
		if err := verifyColumnPartProjectedColumnSections(&rc, ref, pview, img, nil, lc, cols, nil); err != nil {
			t.Fatalf("verifyColumnPartProjectedColumnSections: %v", err)
		}
		afterBytes := columnAssetSectionChecksumBytes.Load()

		if len(events) == 0 || len(events) > len(cols) {
			t.Fatalf("expected 1..%d upfront coalesced madvise calls, got %d: %+v", len(cols), len(events), events)
		}
		var wantSum int64
		for _, name := range cols {
			sec := lc.Columns[name].Section
			wantSum += int64(sec.Length)
			covered := false
			for _, ev := range events {
				if ev.checksumBytes != beforeBytes {
					t.Fatalf("madvise issued AFTER CRC32 started (checksumBytes=%d want %d)", ev.checksumBytes, beforeBytes)
				}
				if ev.off <= int64(sec.Offset) && ev.off+ev.length >= int64(sec.Offset+sec.Length) {
					covered = true
					break
				}
			}
			if !covered {
				t.Fatalf("section %s [%d:%d] not covered by coalesced upfront madvise events=%+v", name, sec.Offset, sec.Offset+sec.Length, events)
			}
		}
		if afterBytes-beforeBytes != wantSum {
			t.Fatalf("checksum bytes delta=%d want %d", afterBytes-beforeBytes, wantSum)
		}
	})

	t.Run("MixedAlreadyVerifiedAndUnverified", func(t *testing.T) {
		resetAllColdColumnCachesForRoot(rootDir)
		// Pre-verify c0 and c2.
		if err := verifyColumnPartProjectedColumnSections(&rc, ref, pview, img, nil, lc, []string{"c0", "c2"}, nil); err != nil {
			t.Fatalf("pre-verify c0,c2: %v", err)
		}

		var mu sync.Mutex
		var events []madviseEvent
		restore := installHook(&mu, &events)
		defer restore()

		beforeBytes := columnAssetSectionChecksumBytes.Load()
		if err := verifyColumnPartProjectedColumnSections(&rc, ref, pview, img, nil, lc, []string{"c0", "c1", "c2", "c3"}, nil); err != nil {
			t.Fatalf("verify mixed: %v", err)
		}
		afterBytes := columnAssetSectionChecksumBytes.Load()

		wantCols := []string{"c1", "c3"}
		if len(events) != len(wantCols) {
			t.Fatalf("expected madvise only for unverified [c1, c3], got %d events: %+v", len(events), events)
		}
		var wantSum int64
		for i, name := range wantCols {
			sec := lc.Columns[name].Section
			wantSum += int64(sec.Length)
			if events[i].off != int64(sec.Offset) || events[i].length != int64(sec.Length) {
				t.Fatalf("event %d (%s): got (%d,%d) want (%d,%d)", i, name, events[i].off, events[i].length, sec.Offset, sec.Length)
			}
			if events[i].checksumBytes != beforeBytes {
				t.Fatalf("event %d (%s): madvise issued after CRC32 started (%d != %d)", i, name, events[i].checksumBytes, beforeBytes)
			}
		}
		if afterBytes-beforeBytes != wantSum {
			t.Fatalf("mixed checksum bytes delta=%d want %d", afterBytes-beforeBytes, wantSum)
		}
	})

	t.Run("MultiDictModes_TwoPassUpfrontBeforeAnyDictCRC32", func(t *testing.T) {
		resetAllColdColumnCachesForRoot(rootDir)
		// Pre-verify dictionaries_index header so hook observes only the dict entry batch.
		if _, _, err := verifyColumnPartDictionaryIndexHeader(&rc, ref, pview, img, lc); err != nil {
			t.Fatalf("verify dict index header: %v", err)
		}

		var mu sync.Mutex
		var events []madviseEvent
		restore := installHook(&mu, &events)
		defer restore()

		beforeBytes := columnAssetSectionChecksumBytes.Load()
		modes := map[string]typedColumnAdapterDictionaryMode{
			"d0": {ValuesByCode: true},
			"d1": {ValuesByCode: true},
			"d2": {ValuesByCode: true},
		}
		if err := verifyColumnPartDictionaryModesIfCompact(&rc, ref, pview, img, nil, lc, modes); err != nil {
			t.Fatalf("verifyColumnPartDictionaryModesIfCompact: %v", err)
		}
		// Expect coalesced upfront dict madvise call(s) covering meta + d0,d1,d2 before any CRC32!
		if len(events) == 0 || len(events) > 4 {
			t.Fatalf("expected 1..4 upfront coalesced dict madvise calls (meta + d0,d1,d2), got %d: %+v", len(events), events)
		}
		for i, ev := range events {
			if ev.checksumBytes != beforeBytes {
				t.Fatalf("dict event %d: madvise issued after CRC32 started (%d != %d)", i, ev.checksumBytes, beforeBytes)
			}
		}
	})

	t.Run("CorruptionOnSecondAndThirdSectionFailsClosed", func(t *testing.T) {
		corruptBytes := bytes.Clone(img.Bytes)
		c2Sec := lc.Columns["c2"].Section
		corruptBytes[c2Sec.Offset+c2Sec.Length/2] ^= 0xff

		corruptPath := filepath.Join(rootDir, "part_corrupt.tcol")
		if err := os.WriteFile(corruptPath, corruptBytes, 0o600); err != nil {
			t.Fatalf("WriteFile corrupt: %v", err)
		}
		cf, err := os.Open(corruptPath)
		if err != nil {
			t.Fatalf("Open corrupt: %v", err)
		}
		defer func() { _ = cf.Close() }()
		cmapped, err := mmapColumnPhysicalAssetFile(cf)
		if err != nil {
			t.Fatalf("mmap corrupt: %v", err)
		}
		defer func() { _ = munmapColumnPhysicalAssetFile(cmapped) }()

		corruptRef := ColumnAssetRef{FileID: 78, Offset: 0, Length: int64(len(cmapped))}
		corruptView := columnPhysicalAssetProjectedView{
			raw:           cmapped,
			reader:        &columnPhysicalAssetSegmentReader{mmap: cmapped},
			fileIdentity:  columnAssetVerifiedChecksumFileIdentityFromFile(cf),
			sectionScoped: true,
		}
		resetAllColdColumnCachesForRoot(rootDir)

		err = verifyColumnPartProjectedColumnSections(&rc, corruptRef, corruptView, img, nil, lc, []string{"c0", "c1", "c2", "c3"}, nil)
		if err == nil || !strings.Contains(err.Error(), "checksum") || !strings.Contains(err.Error(), "c2") {
			t.Fatalf("expected checksum error on c2, got err=%v", err)
		}
		// c0 and c1 passed CRC32 before c2 failed; c2 and c3 MUST NOT be marked verified.
		for _, okCol := range []string{"c0", "c1"} {
			s := lc.Columns[okCol].Section
			if !columnAssetVerifiedSectionCacheContains(rootDir, corruptRef, corruptView.fileIdentity, s.Offset, s.Length, s.Checksum) {
				t.Fatalf("expected prior valid section %s to be cached as verified", okCol)
			}
		}
		for _, unverifiedCol := range []string{"c2", "c3"} {
			s := lc.Columns[unverifiedCol].Section
			if columnAssetVerifiedSectionCacheContains(rootDir, corruptRef, corruptView.fileIdentity, s.Offset, s.Length, s.Checksum) {
				t.Fatalf("expected section %s NOT to be cached as verified after c2 failure", unverifiedCol)
			}
		}
	})

	t.Run("EndToEnd_VerifyPayloadDataBatchesRemainingColumnsUpfront", func(t *testing.T) {
		col, d, cleanup := buildColdDeferDictCollection(t, 16384)
		defer cleanup()

		colRootDir := d.ColumnAssetRootDir()
		partRef, _, partLC := inspectFirstPartLayoutChecksums(t, col, d)
		cache := newColumnBlockCache(64 << 20)
		restoreCache := setGlobalColumnBlockCacheForTest(cache)
		defer restoreCache()
		resetAllColdColumnCachesForRoot(colRootDir)

		var mu sync.Mutex
		var events []madviseEvent
		restoreHook := installHook(&mu, &events)
		defer restoreHook()

		heavyDataSec := partLC.Columns["heavy_str"].Section
		auxDataSec := partLC.Columns["aux_str"].Section

		_, err := col.ScanProjectedColumnsParallel(context.Background(), []string{"grp_id", "filter_str", "heavy_str", "aux_str"}, ColumnarBatchScanOptions{
			Workers:                       1,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
			PreFilterColumns:              []string{"grp_id"},
			PreFilterGranule:              func(_ int, _ *ProjectedColumnBatch) (bool, error) { return true, nil },
			PartDictFilter: func(_ int, _, _ uint64, _ int, lookup func(string) (ProjectedColumnSlice, bool)) bool {
				c, ok := lookup("filter_str")
				return ok && partDictContainsNeedle(c, []byte("target_token"))
			},
			GranuleDictColFilterCols: []string{"filter_str"},
			GranuleDictColFilter:     func(_ int, _, _ uint64, _ int, _ *ProjectedColumnSlice, _ []bool) bool { return true },
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err != nil {
			t.Fatalf("scan: %v", err)
		}

		// Both heavy_str and aux_str data sections must have been covered upfront in the same
		// 2-pass verifyPayloadData batch (either as coalesced run or separate runs with identical checksumBytes!).
		heavyStart := partRef.Offset + int64(heavyDataSec.Offset)
		heavyEnd := heavyStart + int64(heavyDataSec.Length)
		auxStart := partRef.Offset + int64(auxDataSec.Offset)
		auxEnd := auxStart + int64(auxDataSec.Length)
		var heavyEv, auxEv *madviseEvent
		for i := range events {
			ev := &events[i]
			if ev.off <= heavyStart && ev.off+ev.length >= heavyEnd {
				heavyEv = ev
			}
			if ev.off <= auxStart && ev.off+ev.length >= auxEnd {
				auxEv = ev
			}
		}
		if heavyEv == nil || auxEv == nil {
			t.Fatalf("expected upfront madvise events covering both heavy_str [%d:%d] and aux_str [%d:%d], got events=%+v", heavyStart, heavyEnd, auxStart, auxEnd, events)
		}
		if heavyEv.checksumBytes != auxEv.checksumBytes {
			t.Fatalf("expected heavy_str (%d) and aux_str (%d) data sections advised upfront in the same 2-pass batch before either CRC32 ran", heavyEv.checksumBytes, auxEv.checksumBytes)
		}
	})
}
