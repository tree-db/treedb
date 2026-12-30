package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/typedcolumn"
)

func buildColdRangeIOWideCollection(tb testing.TB, numParts, rowsPerPart, wideCols int) (*Collection, *backenddb.DB, func()) {
	tb.Helper()
	return buildColdRangeIOWideCollectionInDir(tb, tb.TempDir(), numParts, rowsPerPart, wideCols)
}

func buildColdRangeIOWideCollectionInDir(tb testing.TB, dir string, numParts, rowsPerPart, wideCols int) (*Collection, *backenddb.DB, func()) {
	tb.Helper()
	d, cleanupErr, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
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
		{Name: "adv_engine_id", Path: "adv_engine_id", ValueType: ColumnStoreValueInt16, Owner: TypedStorageOwnerColumnPart},
		{Name: "event_time", Path: "event_time", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_metric", Path: "opt_metric", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "small_tag", Path: "small_tag", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	for i := 0; i < wideCols; i++ {
		name := fmt.Sprintf("wide_%03d", i)
		switch i % 3 {
		case 0:
			cols = append(cols, ColumnStoreColumn{Name: name, Path: name, ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart})
		case 1:
			cols = append(cols, ColumnStoreColumn{Name: name, Path: name, ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart})
		default:
			cols = append(cols, ColumnStoreColumn{Name: name, Path: name, ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart})
		}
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
		tb.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "wide_cold_io", Options: colOpts}); err != nil {
		cleanup()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("wide_cold_io")
	if err != nil {
		cleanup()
		tb.Fatalf("OpenCollection: %v", err)
	}

	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			row := make(map[string]any, len(cols))
			adv := int16(0)
			if r%7 == 0 {
				adv = int16((p + r) % 25)
			}
			row["adv_engine_id"] = adv
			row["event_time"] = int64(p*1_000_000 + r*13)
			if r%5 == 0 {
				row["opt_metric"] = nil
			} else {
				row["opt_metric"] = int64(p*10_000 + r)
			}
			row["small_tag"] = fmt.Sprintf("tag_%02d", (p+r)%16)
			for i := 0; i < wideCols; i++ {
				name := fmt.Sprintf("wide_%03d", i)
				switch i % 3 {
				case 0:
					// High-entropy values so column payloads stay substantial after compression.
					x := (uint64(p)*1_000_003 + uint64(r)*9176 + uint64(i)*2654435761) * 0x9e3779b97f4a7c15
					row[name] = int64(x ^ (x >> 31))
				case 1:
					row[name] = fmt.Sprintf("https://cdn.example.invalid/col_%03d/part_%02d/item_%06d/payload_%x", i, p, r%2048, (r*31+i*17)%65536)
				default:
					row[name] = float64((p*1000+r)*17+i) * 0.123456789
				}
			}
			raw, err := json.Marshal(row)
			if err != nil {
				cleanup()
				tb.Fatalf("json.Marshal: %v", err)
			}
			ids[r] = []byte(fmt.Sprintf("p%02d_r%06d", p, r))
			docs[r] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			cleanup()
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	return col, d, cleanup
}

func resetAllColdColumnCachesForRoot(rootDir string) {
	columnAssetVerifiedChecksumCache.Lock()
	clear(columnAssetVerifiedChecksumCache.entries[:])
	columnAssetVerifiedChecksumCache.entriesByKey = nil
	columnAssetVerifiedChecksumCache.entryEvictNext = 0
	columnAssetVerifiedChecksumCache.rowIndexBytes = 0
	columnAssetVerifiedChecksumCache.rowIndexEntries = 0
	columnAssetVerifiedChecksumCache.rowIndexEvictNext = 0
	publishColumnAssetRowIndexResidencyLocked()
	columnAssetVerifiedChecksumCache.Unlock()
	resetColumnAssetVerifiedSectionCache()
	globalColumnPartHeaderCache.clear()
	globalColumnMetaStringMinMaxCache.reset()
	projectedPartNullableZoneCache.mu.Lock()
	clear(projectedPartNullableZoneCache.entries)
	projectedPartNullableZoneCache.mu.Unlock()
	if rootDir != "" {
		_ = globalColumnAssetMmapPool.InvalidateRoot(rootDir)
		if bc := activeColumnBlockCache(); bc != nil {
			bc.InvalidateRoot(rootDir)
		}
	}
}

func TestParseColumnPartLayoutChecksumsFastParity(t *testing.T) {
	col, d, cleanup := buildColdRangeIOWideCollection(t, 1, 512, 18)
	defer cleanup()

	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(context.Background(), columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	defer closeView()

	if len(view.TypedColumnPartRefs) != 1 {
		t.Fatalf("typed parts=%d want 1", len(view.TypedColumnPartRefs))
	}
	ref := view.TypedColumnPartRefs[0].Ref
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
	contractBytes, err := typedcolumn.DecompressColumnPartLayoutContractSection(contractSec, raw[contractSec.Offset:contractSec.Offset+contractSec.Length])
	if err != nil {
		t.Fatalf("DecompressColumnPartLayoutContractSection: %v", err)
	}

	full, err := typedcolumn.DecodeColumnPartLayoutContract(contractBytes)
	if err != nil {
		t.Fatalf("DecodeColumnPartLayoutContract: %v", err)
	}
	fast, err := parseColumnPartLayoutChecksumsFast(contractBytes)
	if err != nil {
		t.Fatalf("parseColumnPartLayoutChecksumsFast: %v", err)
	}
	if fast.Version != full.Version || fast.PartID != full.PartID || fast.Rows != full.Rows || fast.ImageVersion != full.ImageVersion || fast.ManifestBytes != full.ManifestBytes {
		t.Fatalf("header mismatch: fast=%+v full=(ver=%d part=%d rows=%d imgver=%d manifest=%d)", fast, full.Version, full.PartID, full.Rows, full.ImageVersion, full.ManifestBytes)
	}
	if fast.Version != typedcolumn.ColumnPartLayoutContractVersionV4 {
		t.Fatalf("expected default Layout Contract v4, got version=%d", fast.Version)
	}
	if fast.Descriptor != full.Descriptor {
		t.Fatalf("descriptor mismatch: fast=%+v full=%+v", fast.Descriptor, full.Descriptor)
	}
	if fast.HasColumnStats != full.HasColumnStats() || fast.ColumnStats != full.ColumnStats {
		t.Fatalf("columnStats mismatch: fast=(%v,%+v) full=(%v,%+v)", fast.HasColumnStats, fast.ColumnStats, full.HasColumnStats(), full.ColumnStats)
	}
	if fast.HasDictLengths != full.HasDictLengths() || fast.DictLengths != full.DictLengths || fast.DictLengthsIndex != full.DictLengthsIndex {
		t.Fatalf("dictLengths mismatch: fast=(%v,%+v,%+v) full=(%v,%+v,%+v)", fast.HasDictLengths, fast.DictLengths, fast.DictLengthsIndex, full.HasDictLengths(), full.DictLengths, full.DictLengthsIndex)
	}
	wantHasDictHdr := full.DictionaryIndexHeader != (typedcolumn.ColumnPartLayoutContractSection{})
	if fast.HasDictIndexHeader != wantHasDictHdr || fast.DictionaryIndexHeader != full.DictionaryIndexHeader {
		t.Fatalf("dictIndexHeader mismatch: fast=(%v,%+v) full=(%v,%+v)", fast.HasDictIndexHeader, fast.DictionaryIndexHeader, wantHasDictHdr, full.DictionaryIndexHeader)
	}
	if len(fast.AuxDictionaries) != len(full.AuxDictionaries) {
		t.Fatalf("auxDictionaries count=%d want %d", len(fast.AuxDictionaries), len(full.AuxDictionaries))
	}
	for _, wantAux := range full.AuxDictionaries {
		gotAux, ok := fast.AuxDictionaries[wantAux.Name]
		if !ok || gotAux != wantAux.Section {
			t.Fatalf("aux dict %q mismatch: ok=%v got=%+v want=%+v", wantAux.Name, ok, gotAux, wantAux.Section)
		}
	}
	if wantHasDictHdr {
		if _, ok := fast.AuxDictionaries[typedColumnAdapterMetadataDictionary]; !ok {
			t.Fatalf("expected %q in auxDictionaries=%+v", typedColumnAdapterMetadataDictionary, fast.AuxDictionaries)
		}
	}
	if len(fast.Columns) != len(full.Columns) {
		t.Fatalf("column count=%d want %d", len(fast.Columns), len(full.Columns))
	}
	for _, want := range full.Columns {
		got, ok := fast.Columns[want.Name]
		if !ok {
			t.Fatalf("missing column %q", want.Name)
		}
		if got.Section != want.Section {
			t.Fatalf("col %q section=%+v want %+v", want.Name, got.Section, want.Section)
		}
		if got.Offsets != want.OffsetsSection || got.Values != want.ValuesSection {
			t.Fatalf("col %q offsets/values mismatch", want.Name)
		}
		if got.HasDictionary != (want.Dictionary && want.DictionarySection != (typedcolumn.ColumnPartLayoutContractSection{})) {
			t.Fatalf("col %q hasDictionary=%v want %v", want.Name, got.HasDictionary, want.Dictionary)
		}
		if got.HasDictionary && got.Dictionary != want.DictionarySection {
			t.Fatalf("col %q dict section=%+v want %+v", want.Name, got.Dictionary, want.DictionarySection)
		}
	}

	// Legacy v2 contract parity: strip v3/v4 header extensions, zero block PayloadCRC32 slots, and set version=2.
	v2ContractBytes := dictContractV3DowngradeContractBytesToV2(t, contractBytes)
	fullV2, err := typedcolumn.DecodeColumnPartLayoutContract(v2ContractBytes)
	if err != nil {
		t.Fatalf("DecodeColumnPartLayoutContract(v2): %v", err)
	}
	fastV2, err := parseColumnPartLayoutChecksumsFast(v2ContractBytes)
	if err != nil {
		t.Fatalf("parseColumnPartLayoutChecksumsFast(v2): %v", err)
	}
	if fastV2.Version != 2 || fullV2.Version != 2 || fastV2.HasDictIndexHeader || fastV2.HasColumnStats || fastV2.HasDictLengths || fastV2.Descriptor != fullV2.Descriptor || len(fastV2.Columns) != len(fullV2.Columns) {
		t.Fatalf("v2 parity mismatch: fast=%+v full.Version=%d", fastV2, fullV2.Version)
	}

	// Negative cases: truncated, trailing byte, non-zero reserved field.
	if _, err := parseColumnPartLayoutChecksumsFast(contractBytes[:len(contractBytes)-1]); err == nil {
		t.Fatalf("expected error on truncated contract")
	}
	withTrailing := append(append([]byte(nil), contractBytes...), 0)
	if _, err := parseColumnPartLayoutChecksumsFast(withTrailing); err == nil {
		t.Fatalf("expected error on trailing byte in contract")
	}
	badReserved := append([]byte(nil), contractBytes...)
	badReserved[2] = 1
	if _, err := parseColumnPartLayoutChecksumsFast(badReserved); err == nil {
		t.Fatalf("expected error on non-zero reserved header")
	}
}

func TestColdProjectedScanSectionScopedIOReduction(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap view requires unix platform")
	}
	col, d, cleanup := buildColdRangeIOWideCollection(t, 2, 2048, 36)
	defer cleanup()
	ctx := context.Background()

	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	var totalPartBytes int64
	for _, ref := range view.TypedColumnPartRefs {
		totalPartBytes += ref.Ref.Length
	}
	closeView()
	if totalPartBytes <= 0 {
		t.Fatalf("unexpected totalPartBytes=%d", totalPartBytes)
	}

	// 1. Baseline: explicit Verify mode verifies all part bytes.
	resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
	fullBefore := columnAssetFullChecksumBytes.Load()
	secBefore := columnAssetSectionChecksumBytes.Load()
	var wantCount atomic.Int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
		Workers:          2,
		ReadIntegrity:    ColumnAssetReadIntegrityVerify,
		ZeroCopyGranules: true,
	}, func(_ int, batch *ProjectedColumnBatch) error {
		for _, v := range batch.Columns[0].Int64s {
			if v != 0 {
				wantCount.Add(1)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Verify scan: %v", err)
	}
	verifyFullCRC := columnAssetFullChecksumBytes.Load() - fullBefore
	verifySecCRC := columnAssetSectionChecksumBytes.Load() - secBefore
	if verifyFullCRC < totalPartBytes {
		t.Fatalf("Verify mode fullCRC=%d want >= totalPartBytes=%d", verifyFullCRC, totalPartBytes)
	}
	if verifySecCRC != 0 {
		t.Fatalf("Verify mode should not run section CRC, got %d", verifySecCRC)
	}

	// 2. Cold CachedVerify narrow projected scan: zero full-part CRC, only descriptor + adv_engine_id!
	resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
	fullBefore = columnAssetFullChecksumBytes.Load()
	secBefore = columnAssetSectionChecksumBytes.Load()
	var gotCount atomic.Int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
		Workers:          2,
		ReadIntegrity:    ColumnAssetReadIntegrityCachedVerify,
		ZeroCopyGranules: true,
	}, func(_ int, batch *ProjectedColumnBatch) error {
		for _, v := range batch.Columns[0].Int64s {
			if v != 0 {
				gotCount.Add(1)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Cold CachedVerify scan: %v", err)
	}
	coldFullCRC := columnAssetFullChecksumBytes.Load() - fullBefore
	coldSecCRC := columnAssetSectionChecksumBytes.Load() - secBefore
	if gotCount.Load() != wantCount.Load() {
		t.Fatalf("count mismatch: got=%d want=%d", gotCount.Load(), wantCount.Load())
	}
	if coldFullCRC != 0 {
		t.Fatalf("cold CachedVerify ran full-part CRC on %d bytes (want 0)", coldFullCRC)
	}
	if coldSecCRC <= 0 {
		t.Fatalf("cold CachedVerify should verify descriptor + projected column sections, got %d bytes", coldSecCRC)
	}
	ratio := float64(totalPartBytes) / float64(coldSecCRC)
	t.Logf("narrow cold projected scan: totalPartBytes=%d coldSecCRC=%d (%.1fx reduction)", totalPartBytes, coldSecCRC, ratio)
	if ratio < 5.0 {
		t.Fatalf("expected >=5x reduction in checksummed/faulted bytes, got %.2fx (total=%d sec=%d)", ratio, totalPartBytes, coldSecCRC)
	}

	// 3. Warm CachedVerify repeat scan: zero CRC work at all!
	fullBefore = columnAssetFullChecksumBytes.Load()
	secBefore = columnAssetSectionChecksumBytes.Load()
	var warmCount atomic.Int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
		Workers:          2,
		ReadIntegrity:    ColumnAssetReadIntegrityCachedVerify,
		ZeroCopyGranules: true,
	}, func(_ int, batch *ProjectedColumnBatch) error {
		for _, v := range batch.Columns[0].Int64s {
			if v != 0 {
				warmCount.Add(1)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Warm CachedVerify scan: %v", err)
	}
	if warmCount.Load() != wantCount.Load() {
		t.Fatalf("warm count mismatch: got=%d want=%d", warmCount.Load(), wantCount.Load())
	}
	if got := columnAssetFullChecksumBytes.Load() - fullBefore; got != 0 {
		t.Fatalf("warm scan ran full CRC on %d bytes", got)
	}
	if got := columnAssetSectionChecksumBytes.Load() - secBefore; got != 0 {
		t.Fatalf("warm scan ran section CRC on %d bytes", got)
	}

	// 4. Cold QueryColumnMetadataAggregates: zero full-part CRC, warm hits persistent pool!
	resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
	fullBefore = columnAssetFullChecksumBytes.Load()
	aggRes, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "event_time"},
		{Op: ColumnMetadataAggMin, Column: "small_tag"},
	})
	if err != nil {
		t.Fatalf("cold QueryColumnMetadataAggregates: %v", err)
	}
	if aggRes.RowsExamined != 2*2048 || aggRes.Values[0].Int64 != 2*2048 {
		t.Fatalf("unexpected agg result: %+v", aggRes)
	}
	if got := columnAssetFullChecksumBytes.Load() - fullBefore; got != 0 {
		t.Fatalf("cold QueryColumnMetadataAggregates ran full CRC on %d bytes (want 0)", got)
	}

	// 5. Cold Top-K zone-ordered scan: zero full-part CRC, exact parity!
	resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
	fullBefore = columnAssetFullChecksumBytes.Load()
	var topKRows atomic.Int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"event_time", "adv_engine_id"}, ColumnarBatchScanOptions{
		Workers:           2,
		ReadIntegrity:     ColumnAssetReadIntegrityCachedVerify,
		OrderByZoneColumn: "event_time",
		OrderByZoneDesc:   true,
	}, func(_ int, batch *ProjectedColumnBatch) error {
		topKRows.Add(int64(batch.Rows))
		return nil
	})
	if err != nil {
		t.Fatalf("cold OrderByZoneColumn scan: %v", err)
	}
	if topKRows.Load() != 2*2048 {
		t.Fatalf("topKRows=%d want %d", topKRows.Load(), 2*2048)
	}
	if got := columnAssetFullChecksumBytes.Load() - fullBefore; got != 0 {
		t.Fatalf("cold OrderByZoneColumn scan ran full CRC on %d bytes (want 0)", got)
	}

	// 6. Cold PreFilterGranule rejecting all rows skips verifying payload columns!
	resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
	fullBefore = columnAssetFullChecksumBytes.Load()
	secBefore = columnAssetSectionChecksumBytes.Load()
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id", "wide_000", "wide_003"}, ColumnarBatchScanOptions{
		Workers:          2,
		ReadIntegrity:    ColumnAssetReadIntegrityCachedVerify,
		PreFilterColumns: []string{"adv_engine_id"},
		PreFilterGranule: func(_ int, _ *ProjectedColumnBatch) (bool, error) {
			return false, nil
		},
	}, func(_ int, _ *ProjectedColumnBatch) error {
		t.Fatalf("visitor must not run when PreFilterGranule rejects all granules")
		return nil
	})
	if err != nil {
		t.Fatalf("cold PreFilterGranule scan: %v", err)
	}
	if got := columnAssetFullChecksumBytes.Load() - fullBefore; got != 0 {
		t.Fatalf("cold PreFilterGranule ran full CRC on %d bytes", got)
	}
	preOnlySecCRC := columnAssetSectionChecksumBytes.Load() - secBefore
	if preOnlySecCRC != coldSecCRC {
		t.Fatalf("cold PreFilterGranule rejecting all granules checksummed %d bytes, want %d (descriptor + adv_engine_id only)", preOnlySecCRC, coldSecCRC)
	}
}

func corruptPartFileByteAt(t *testing.T, rootDir string, ref ColumnAssetRef, relOffset int64) string {
	t.Helper()
	assetPath, err := columnAssetSegmentPath(rootDir, ref)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	f, err := os.OpenFile(assetPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	var b [1]byte
	if _, err := f.ReadAt(b[:], ref.Offset+relOffset); err != nil {
		_ = f.Close()
		t.Fatalf("ReadAt: %v", err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b[:], ref.Offset+relOffset); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return assetPath
}

func TestColdProjectedScanCorruptionFailClosed(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap view requires unix platform")
	}
	ctx := context.Background()

	newFixture := func(t *testing.T) (*Collection, *backenddb.DB, ColumnAssetRef, typedcolumn.ColumnPartImage, func()) {
		t.Helper()
		col, d, cleanup := buildColdRangeIOWideCollection(t, 1, 512, 12)
		view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
		if err != nil {
			cleanup()
			t.Fatalf("prepare view: %v", err)
		}
		ref := view.TypedColumnPartRefs[0].Ref
		closeView()
		raw, err := readColumnPhysicalAssetFromManagerIntoWithIntegrity(d.ColumnAssetRootDir(), ref, nil, ColumnAssetReadIntegrityVerify)
		if err != nil {
			cleanup()
			t.Fatalf("read part: %v", err)
		}
		img, err := typedcolumn.ParseColumnPartImage(raw)
		if err != nil {
			cleanup()
			t.Fatalf("ParseColumnPartImage: %v", err)
		}
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
		return col, d, ref, img, cleanup
	}

	t.Run("corrupt_manifest_magic", func(t *testing.T) {
		col, d, ref, _, cleanup := newFixture(t)
		defer cleanup()
		corruptPartFileByteAt(t, d.ColumnAssetRootDir(), ref, 0)
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())

		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil {
			t.Fatalf("expected error on corrupt manifest under CachedVerify")
		}
		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("Verify err=%v want checksum failure", err)
		}
	})

	t.Run("corrupt_descriptor_section", func(t *testing.T) {
		col, d, ref, img, cleanup := newFixture(t)
		defer cleanup()
		descSec, ok := findColumnPartImageSection(img, typedcolumn.ColumnPartImageSectionDescriptor)
		if !ok || descSec.Length == 0 {
			t.Fatalf("missing descriptor section")
		}
		corruptPartFileByteAt(t, d.ColumnAssetRootDir(), ref, int64(descSec.Offset+descSec.Length/2))
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())

		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("CachedVerify corrupt descriptor err=%v want checksum failure", err)
		}
	})

	t.Run("corrupt_projected_column_section", func(t *testing.T) {
		col, d, ref, img, cleanup := newFixture(t)
		defer cleanup()
		var colSec typedcolumn.ColumnPartImageSection
		found := false
		for _, s := range img.Sections {
			if s.Kind == typedcolumn.ColumnPartImageSectionColumnData && s.Column == "adv_engine_id" {
				colSec = s
				found = true
				break
			}
		}
		if !found || colSec.Length == 0 {
			t.Fatalf("missing adv_engine_id section")
		}
		corruptPartFileByteAt(t, d.ColumnAssetRootDir(), ref, int64(colSec.Offset+colSec.Length/2))
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())

		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("CachedVerify corrupt projected col err=%v want checksum failure", err)
		}
	})

	t.Run("corrupt_unprojected_column_section", func(t *testing.T) {
		col, d, ref, img, cleanup := newFixture(t)
		defer cleanup()
		var unprojSec typedcolumn.ColumnPartImageSection
		found := false
		for _, s := range img.Sections {
			if s.Kind == typedcolumn.ColumnPartImageSectionColumnData && s.Column == "wide_006" {
				unprojSec = s
				found = true
				break
			}
		}
		if !found || unprojSec.Length == 0 {
			t.Fatalf("missing wide_006 section")
		}
		corruptPartFileByteAt(t, d.ColumnAssetRootDir(), ref, int64(unprojSec.Offset+unprojSec.Length/2))
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())

		// Verify mode MUST catch corruption anywhere in the part.
		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("Verify mode err=%v want checksum failure on unprojected column corruption", err)
		}

		// CachedVerify scanning ONLY adv_engine_id never faults wide_006.
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err != nil {
			t.Fatalf("CachedVerify scan of untouched column failed unexpectedly: %v", err)
		}

		// CachedVerify subsequently scanning wide_006 MUST fail closed with checksum error!
		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"wide_006"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("CachedVerify scan of corrupted column wide_006 err=%v want checksum failure", err)
		}
	})

	t.Run("corrupt_compact_dictionary_section", func(t *testing.T) {
		col, d, ref, img, cleanup := newFixture(t)
		defer cleanup()
		contractSec, err := img.LayoutContractSection()
		if err != nil {
			t.Fatalf("LayoutContractSection: %v", err)
		}
		contract, err := typedcolumn.DecodeColumnPartLayoutContractImageSection(contractSec, img.Bytes[contractSec.Offset:contractSec.Offset+contractSec.Length])
		if err != nil {
			t.Fatalf("DecodeColumnPartLayoutContractImageSection: %v", err)
		}
		smallTagContract, ok := contract.Column("small_tag")
		if !ok || smallTagContract.DictionarySection.Length == 0 {
			t.Fatalf("missing small_tag dictionary contract: ok=%v sec=%+v", ok, smallTagContract.DictionarySection)
		}
		corruptPartFileByteAt(t, d.ColumnAssetRootDir(), ref, int64(smallTagContract.DictionarySection.Offset+smallTagContract.DictionarySection.Length/2))
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())

		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"small_tag"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("CachedVerify corrupt compact dict err=%v want checksum failure", err)
		}
	})

	t.Run("corrupt_large_indexed_v2_dictionary_section", func(t *testing.T) {
		// Build a part with an indexed-v2 dictionary section > 256 KiB and verify
		// that flipping the last byte (inside s_b's dictionary block) leaves a cold
		// scan of uncorrupted s_a succeeding while scanning s_b fails closed.
		d, cleanupErr, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		defer func() {
			_ = globalColumnAssetMmapPool.InvalidateRoot(d.ColumnAssetRootDir())
			if bc := activeColumnBlockCache(); bc != nil {
				bc.InvalidateRoot(d.ColumnAssetRootDir())
			}
			_ = cleanupErr()
		}()
		mgr := NewCollectionManager(d)
		colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
			DocumentFormat: DocumentFormatJSON,
			Columns: []ColumnStoreColumn{
				{Name: "s_a", Path: "s_a", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
				{Name: "s_b", Path: "s_b", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
			},
			RetainedPayload:     ColumnRetainedPayloadNonColumn,
			ProfileSupport:      ColumnStoreProfileBenchmarkRelaxed,
			OmitPrimaryKeyIndex: true,
		})
		if err != nil {
			t.Fatalf("NewColumnCollectionOptions: %v", err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "large_v2_dict", Options: colOpts}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("large_v2_dict")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		const nRows = 4096
		ids := make([][]byte, nRows)
		docs := make([][]byte, nRows)
		for r := 0; r < nRows; r++ {
			h1 := (uint64(r)*0x9e3779b97f4a7c15 + 1) ^ (uint64(r) >> 3)
			h2 := (uint64(r)*0xbf58476d1ce4e5b9 + 7) ^ (uint64(r) << 5)
			h3 := (uint64(r)*0x94d049bb133111eb + 13) ^ (h1 >> 17)
			h4 := (uint64(r)*0x2545f4914f6cdd1d + 29) ^ (h2 >> 19)
			sA := fmt.Sprintf("%016x%016x%016x%016x", h1, h2, h3, h4)
			sB := fmt.Sprintf("%016x%016x%016x%016x", h4, h3, h2, h1)
			raw, err := json.Marshal(map[string]any{"s_a": sA, "s_b": sB})
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			ids[r] = []byte(fmt.Sprintf("r%06d", r))
			docs[r] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}

		view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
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
		dictSec, ok := findColumnPartImageSection(img, typedcolumn.ColumnPartImageSectionDictionaries)
		if !ok || dictSec.Length <= 256<<10 {
			t.Fatalf("expected indexed-v2 dictionaries section > 256 KiB, got ok=%v len=%d", ok, dictSec.Length)
		}
		corruptPartFileByteAt(t, d.ColumnAssetRootDir(), ref, int64(dictSec.Offset+dictSec.Length-1))
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())

		// Scanning only s_a must NOT touch s_b's corrupted dictionary block.
		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"s_a"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err != nil {
			t.Fatalf("CachedVerify scan of untouched s_a failed unexpectedly: %v", err)
		}

		// Scanning s_b MUST fail closed with checksum failure!
		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"s_b"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("CachedVerify corrupt large indexed-v2 dict s_b err=%v want checksum failure", err)
		}
	})

	t.Run("corrupt_manifest_swapped_column_names", func(t *testing.T) {
		// Build two equal-length, same-encoding columns ("col_a" and "col_b") so
		// swapping their names in the manifest leaves descriptor/layout-contract
		// CRCs and block lengths valid, and assert our manifest-binding check rejects it!
		d, cleanupErr, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		defer func() {
			_ = globalColumnAssetMmapPool.InvalidateRoot(d.ColumnAssetRootDir())
			if bc := activeColumnBlockCache(); bc != nil {
				bc.InvalidateRoot(d.ColumnAssetRootDir())
			}
			_ = cleanupErr()
		}()
		mgr := NewCollectionManager(d)
		colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
			DocumentFormat: DocumentFormatJSON,
			Columns: []ColumnStoreColumn{
				{Name: "col_a", Path: "col_a", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				{Name: "col_b", Path: "col_b", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
			},
			RetainedPayload:     ColumnRetainedPayloadNonColumn,
			ProfileSupport:      ColumnStoreProfileBenchmarkRelaxed,
			OmitPrimaryKeyIndex: true,
		})
		if err != nil {
			t.Fatalf("NewColumnCollectionOptions: %v", err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "swap_manifest", Options: colOpts}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("swap_manifest")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		const nRows = 256
		ids := make([][]byte, nRows)
		docs := make([][]byte, nRows)
		for r := 0; r < nRows; r++ {
			raw, err := json.Marshal(map[string]any{"col_a": int64(1000 + r), "col_b": int64(2000 + r)})
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			ids[r] = []byte(fmt.Sprintf("r%04d", r))
			docs[r] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}

		view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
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
		secA, okA := findColumnPartImageColumnSection(img, typedcolumn.ColumnPartImageSectionColumnData, "col_a")
		secB, okB := findColumnPartImageColumnSection(img, typedcolumn.ColumnPartImageSectionColumnData, "col_b")
		if !okA || !okB || secA.Length != secB.Length || secA.Encoding != secB.Encoding {
			t.Fatalf("expected equal-length same-encoding col_a/col_b: a=(%v,%d,%v) b=(%v,%d,%v)", okA, secA.Length, secA.Encoding, okB, secB.Length, secB.Encoding)
		}

		assetPath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), ref)
		if err != nil {
			t.Fatalf("columnAssetSegmentPath: %v", err)
		}
		f, err := os.OpenFile(assetPath, os.O_RDWR, 0)
		if err != nil {
			t.Fatalf("OpenFile: %v", err)
		}
		manifest := make([]byte, img.ManifestBytes)
		if _, err := f.ReadAt(manifest, ref.Offset); err != nil {
			_ = f.Close()
			t.Fatalf("ReadAt manifest: %v", err)
		}
		idxA := bytes.Index(manifest, []byte("col_a"))
		idxB := bytes.Index(manifest, []byte("col_b"))
		if idxA < 0 || idxB < 0 {
			_ = f.Close()
			t.Fatalf("expected col_a and col_b in manifest: idxA=%d idxB=%d", idxA, idxB)
		}
		copy(manifest[idxA:idxA+5], "col_b")
		copy(manifest[idxB:idxB+5], "col_a")
		if _, err := f.WriteAt(manifest, ref.Offset); err != nil {
			_ = f.Close()
			t.Fatalf("WriteAt manifest: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())

		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"col_a"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "do not match layout contract") {
			t.Fatalf("CachedVerify swapped manifest column names err=%v want layout contract bounds mismatch", err)
		}
	})

	t.Run("failed_descriptor_check_does_not_poison_layout_cache", func(t *testing.T) {
		col, d, ref, img, cleanup := newFixture(t)
		defer cleanup()
		contractSec, err := img.LayoutContractSection()
		if err != nil {
			t.Fatalf("LayoutContractSection: %v", err)
		}
		var corruptOffset int64
		if contractSec.Compression == typedcolumn.CompressionNone {
			// Descriptor CRC32 in an uncompressed LayoutContract sits at bytes [48:52].
			corruptOffset = int64(contractSec.Offset + 48)
		} else {
			// When LayoutContract is compressed (e.g. minlz/zstd), corrupt the
			// descriptor section payload itself so descriptor verification fails
			// cleanly without assuming raw contract byte offsets.
			descSec, ok := findColumnPartImageSection(img, typedcolumn.ColumnPartImageSectionDescriptor)
			if !ok || descSec.Length == 0 {
				t.Fatalf("missing descriptor section")
			}
			corruptOffset = int64(descSec.Offset + descSec.Length/2)
		}
		assetPath := corruptPartFileByteAt(t, d.ColumnAssetRootDir(), ref, corruptOffset)
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())

		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("corrupt layout contract descriptor CRC err=%v want checksum failure", err)
		}
		// Ensure layoutChecksums was NOT cached in globalColumnPartHeaderCache on failure.
		if hk, ok := columnPartHeaderCacheKeyForRef(d.ColumnAssetRootDir(), ref); ok {
			if _, cached := globalColumnPartHeaderCache.getLayoutChecksums(hk); cached {
				t.Fatalf("failed descriptor verification poisoned globalColumnPartHeaderCache with unverified layoutChecksums")
			}
		}

		// Repair the byte on disk and bump mtime; subsequent scan MUST succeed!
		corruptPartFileByteAt(t, d.ColumnAssetRootDir(), ref, corruptOffset)
		future := time.Now().Add(2 * time.Hour).Round(0)
		if err := os.Chtimes(assetPath, future, future); err != nil {
			t.Fatalf("Chtimes: %v", err)
		}
		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err != nil {
			t.Fatalf("repaired segment scan failed unexpectedly: %v", err)
		}
	})

	t.Run("inplace_mutation_after_warm_scan_fails_closed", func(t *testing.T) {
		col, d, ref, img, cleanup := newFixture(t)
		defer cleanup()

		// Warm scan first.
		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err != nil {
			t.Fatalf("warm scan: %v", err)
		}

		// Corrupt adv_engine_id in-place and bump mtime.
		var colSec typedcolumn.ColumnPartImageSection
		for _, s := range img.Sections {
			if s.Kind == typedcolumn.ColumnPartImageSectionColumnData && s.Column == "adv_engine_id" {
				colSec = s
				break
			}
		}
		assetPath := corruptPartFileByteAt(t, d.ColumnAssetRootDir(), ref, int64(colSec.Offset+colSec.Length/2))
		future := time.Now().Add(2 * time.Hour).Round(0)
		if err := os.Chtimes(assetPath, future, future); err != nil {
			t.Fatalf("Chtimes: %v", err)
		}

		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("post-mutation CachedVerify err=%v want checksum failure", err)
		}
	})
}

func BenchmarkColdProjectedScan_WideTableNarrowColumn(b *testing.B) {
	col, d, cleanup := buildColdRangeIOWideCollection(b, 4, 8192, 36)
	defer cleanup()
	ctx := context.Background()
	rootDir := d.ColumnAssetRootDir()

	runMode := func(b *testing.B, integrity ColumnAssetReadIntegrity) {
		b.Helper()
		b.ReportAllocs()
		var totalFullCRC, totalSecCRC int64
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			resetAllColdColumnCachesForRoot(rootDir)
			fullBefore := columnAssetFullChecksumBytes.Load()
			secBefore := columnAssetSectionChecksumBytes.Load()
			b.StartTimer()

			var matched atomic.Int64
			_, err := col.ScanProjectedColumnsParallel(ctx, []string{"adv_engine_id"}, ColumnarBatchScanOptions{
				Workers:          4,
				ReadIntegrity:    integrity,
				ZeroCopyGranules: true,
			}, func(_ int, batch *ProjectedColumnBatch) error {
				for _, v := range batch.Columns[0].Int64s {
					if v != 0 {
						matched.Add(1)
					}
				}
				return nil
			})
			if err != nil {
				b.Fatalf("ScanProjectedColumnsParallel: %v", err)
			}
			totalFullCRC += columnAssetFullChecksumBytes.Load() - fullBefore
			totalSecCRC += columnAssetSectionChecksumBytes.Load() - secBefore
		}
		b.ReportMetric(float64(totalFullCRC+totalSecCRC)/float64(b.N), "crc-bytes/op")
		b.ReportMetric(float64(totalFullCRC)/float64(b.N), "full-crc-bytes/op")
	}

	b.Run("FullPartVerify_Baseline", func(b *testing.B) {
		runMode(b, ColumnAssetReadIntegrityVerify)
	})
	b.Run("SectionScoped_CachedVerify", func(b *testing.B) {
		runMode(b, ColumnAssetReadIntegrityCachedVerify)
	})
}

func BenchmarkColdMetadataAgg_WideTable(b *testing.B) {
	col, d, cleanup := buildColdRangeIOWideCollection(b, 4, 8192, 36)
	defer cleanup()
	ctx := context.Background()
	rootDir := d.ColumnAssetRootDir()
	specs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "event_time"},
	}

	b.ReportAllocs()
	var totalFullCRC, totalSecCRC int64
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		resetAllColdColumnCachesForRoot(rootDir)
		fullBefore := columnAssetFullChecksumBytes.Load()
		secBefore := columnAssetSectionChecksumBytes.Load()
		b.StartTimer()

		res, err := col.QueryColumnMetadataAggregates(ctx, specs)
		if err != nil {
			b.Fatalf("QueryColumnMetadataAggregates: %v", err)
		}
		if res.RowsExamined != 4*8192 {
			b.Fatalf("RowsExamined=%d want %d", res.RowsExamined, 4*8192)
		}
		totalFullCRC += columnAssetFullChecksumBytes.Load() - fullBefore
		totalSecCRC += columnAssetSectionChecksumBytes.Load() - secBefore
	}
	b.ReportMetric(float64(totalFullCRC+totalSecCRC)/float64(b.N), "crc-bytes/op")
}

func dictContractV3DowngradeContractBytesToV2(t *testing.T, contractBytes []byte) []byte {
	t.Helper()
	const (
		v3HeaderBytes = 80
		v4ExtraBytes  = 60 // ColumnStats(20) + DictLengths(20) + DictLengthsIndex(20)
		sectionBytes  = 20
		scalarBytes   = 76
		blockBytes    = 88
	)
	if len(contractBytes) < v3HeaderBytes {
		t.Fatalf("contract bytes too short: %d", len(contractBytes))
	}
	version := binary.LittleEndian.Uint16(contractBytes[0:2])
	auxCount := binary.LittleEndian.Uint32(contractBytes[72:76])
	off := 76
	for i := uint32(0); i < auxCount; i++ {
		nameLen := int(binary.LittleEndian.Uint32(contractBytes[off : off+4]))
		off += 4 + nameLen + sectionBytes
	}
	if version >= typedcolumn.ColumnPartLayoutContractVersionV4 {
		off += v4ExtraBytes
	}
	out := make([]byte, 0, 52+len(contractBytes)-off)
	out = append(out, contractBytes[:52]...)
	out = append(out, contractBytes[off:]...)
	binary.LittleEndian.PutUint16(out[0:2], 2)
	if version >= typedcolumn.ColumnPartLayoutContractVersionV4 {
		// Legacy v2 requires each block's reserved u32 slot [36:40] (repurposed
		// as PayloadCRC32 in v4) to be zero.
		pos := 52
		colCount := binary.LittleEndian.Uint32(out[pos : pos+4])
		pos += 4
		for i := uint32(0); i < colCount; i++ {
			nameLen := int(binary.LittleEndian.Uint32(out[pos : pos+4]))
			pos += 4 + nameLen
			ltLen := int(binary.LittleEndian.Uint32(out[pos : pos+4]))
			pos += 4 + ltLen
			enc := typedcolumn.Encoding(binary.LittleEndian.Uint16(out[pos+2 : pos+4]))
			pos += 20 + sectionBytes
			if enc == typedcolumn.EncodingRawUint32OffsetsList || enc == typedcolumn.EncodingRawBytesOffsets {
				pos += 2*sectionBytes + 16
			}
			pos += scalarBytes + sectionBytes
			collLen := int(binary.LittleEndian.Uint32(out[pos : pos+4]))
			pos += 4 + collLen
			blockCount := binary.LittleEndian.Uint32(out[pos : pos+4])
			pos += 4
			for b := uint32(0); b < blockCount; b++ {
				bOff := pos + int(b)*blockBytes
				binary.LittleEndian.PutUint32(out[bOff+36:bOff+40], 0)
			}
			pos += int(blockCount) * blockBytes
		}
	}
	return out
}

func dictContractV3BuildLargeStringDictCollection(t *testing.T, numParts, rowsPerPart int) (*Collection, *backenddb.DB, func()) {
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
		{Name: "small_tag", Path: "small_tag", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "small_tag_2", Path: "small_tag_2", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "large_url_0", Path: "large_url_0", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "large_url_1", Path: "large_url_1", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "large_url_2", Path: "large_url_2", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "large_url_3", Path: "large_url_3", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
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
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "dict_v3_cold_io", Options: colOpts}); err != nil {
		cleanup()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("dict_v3_cold_io")
	if err != nil {
		cleanup()
		t.Fatalf("OpenCollection: %v", err)
	}
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			seed := uint64(p*1_000_003 + r + 1)
			mix := func(salt uint64) string {
				h1 := (seed*0x9e3779b97f4a7c15 + salt) ^ (seed >> 3)
				h2 := (h1*0xbf58476d1ce4e5b9 + salt*7) ^ (h1 >> 17)
				h3 := (h2*0x94d049bb133111eb + salt*13) ^ (h2 >> 19)
				h4 := (h3*0x2545f4914f6cdd1d + salt*29) ^ (h3 >> 23)
				return fmt.Sprintf("https://cdn.example.invalid/%016x/%016x/%016x/%016x", h1, h2, h3, h4)
			}
			row := map[string]any{
				"small_tag":   fmt.Sprintf("tag_%02d", (p+r)%16),
				"small_tag_2": fmt.Sprintf("grp_%02d", (p*3+r)%16),
				"large_url_0": mix(1),
				"large_url_1": mix(2),
				"large_url_2": mix(3),
				"large_url_3": mix(4),
			}
			raw, err := json.Marshal(row)
			if err != nil {
				cleanup()
				t.Fatalf("json.Marshal: %v", err)
			}
			ids[r] = []byte(fmt.Sprintf("p%02d_r%06d", p, r))
			docs[r] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			cleanup()
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	return col, d, cleanup
}

func dictContractV3InspectFirstPart(t *testing.T, col *Collection, d *backenddb.DB) (ColumnAssetRef, typedcolumn.ColumnPartImage, typedcolumn.ColumnPartLayoutContract) {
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
	contract, err := typedcolumn.DecodeColumnPartLayoutContractImageSection(contractSec, raw[contractSec.Offset:contractSec.Offset+contractSec.Length])
	if err != nil {
		t.Fatalf("DecodeColumnPartLayoutContractImageSection: %v", err)
	}
	return ref, img, contract
}

func TestColdPerColumnDictContractV3ReductionAndFailClosed(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap view requires unix platform")
	}
	ctx := context.Background()

	t.Run("cold_scan_and_metadata_agg_reduction_gt_10x", func(t *testing.T) {
		col, d, cleanup := dictContractV3BuildLargeStringDictCollection(t, 2, 2048)
		defer cleanup()

		view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
		if err != nil {
			t.Fatalf("prepare view: %v", err)
		}
		var totalDictBytes int64
		for _, pref := range view.TypedColumnPartRefs {
			raw, err := readColumnPhysicalAssetFromManagerIntoWithIntegrity(d.ColumnAssetRootDir(), pref.Ref, nil, ColumnAssetReadIntegrityVerify)
			if err != nil {
				closeView()
				t.Fatalf("read part: %v", err)
			}
			img, err := typedcolumn.ParseColumnPartImage(raw)
			if err != nil {
				closeView()
				t.Fatalf("ParseColumnPartImage: %v", err)
			}
			dictSec, ok := findColumnPartImageSection(img, typedcolumn.ColumnPartImageSectionDictionaries)
			if !ok {
				closeView()
				t.Fatalf("missing dictionaries section")
			}
			totalDictBytes += int64(dictSec.Length)
		}
		closeView()
		if totalDictBytes < 512<<10 {
			t.Fatalf("expected large totalDictBytes >= 512 KiB, got %d", totalDictBytes)
		}

		// 1. Cold ScanProjectedColumnsParallel on small_tag: >10x reduction vs monolithic dict bytes!
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
		fullBefore := columnAssetFullChecksumBytes.Load()
		secBefore := columnAssetSectionChecksumBytes.Load()
		var rowsSeen atomic.Int64
		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"small_tag"}, ColumnarBatchScanOptions{
			Workers:          2,
			ReadIntegrity:    ColumnAssetReadIntegrityCachedVerify,
			ZeroCopyGranules: true,
		}, func(_ int, batch *ProjectedColumnBatch) error {
			rowsSeen.Add(int64(batch.Rows))
			return nil
		})
		if err != nil {
			t.Fatalf("cold ScanProjectedColumnsParallel(small_tag): %v", err)
		}
		if rowsSeen.Load() != 2*2048 {
			t.Fatalf("rowsSeen=%d want %d", rowsSeen.Load(), 2*2048)
		}
		scanFullCRC := columnAssetFullChecksumBytes.Load() - fullBefore
		scanSecCRC := columnAssetSectionChecksumBytes.Load() - secBefore
		if scanFullCRC != 0 {
			t.Fatalf("cold ScanProjectedColumnsParallel ran full-part CRC on %d bytes", scanFullCRC)
		}
		if scanSecCRC <= 0 {
			t.Fatalf("expected positive section checksum bytes on cold scan, got %d", scanSecCRC)
		}
		scanRatio := float64(totalDictBytes) / float64(scanSecCRC)
		t.Logf("cold ScanProjectedColumnsParallel(small_tag): totalDictBytes=%d scanSecCRC=%d (%.1fx reduction)", totalDictBytes, scanSecCRC, scanRatio)
		if scanRatio <= 10.0 {
			t.Fatalf("expected >10x reduction in section checksum bytes on cold scan of small_tag, got %.2fx (totalDict=%d secCRC=%d)", scanRatio, totalDictBytes, scanSecCRC)
		}

		// 2. Cold QueryColumnMetadataAggregates on small_tag: >10x reduction vs monolithic dict bytes!
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
		fullBefore = columnAssetFullChecksumBytes.Load()
		secBefore = columnAssetSectionChecksumBytes.Load()
		aggRes, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
			{Op: ColumnMetadataAggMin, Column: "small_tag"},
			{Op: ColumnMetadataAggMax, Column: "small_tag"},
		})
		if err != nil {
			t.Fatalf("cold QueryColumnMetadataAggregates(small_tag): %v", err)
		}
		if aggRes.Values[0].String != "tag_00" || aggRes.Values[1].String != "tag_15" {
			t.Fatalf("unexpected min/max=%q/%q want tag_00/tag_15", aggRes.Values[0].String, aggRes.Values[1].String)
		}
		aggFullCRC := columnAssetFullChecksumBytes.Load() - fullBefore
		aggSecCRC := columnAssetSectionChecksumBytes.Load() - secBefore
		if aggFullCRC != 0 {
			t.Fatalf("cold QueryColumnMetadataAggregates ran full-part CRC on %d bytes", aggFullCRC)
		}
		if aggSecCRC <= 0 {
			t.Fatalf("expected positive section checksum bytes on cold metadata agg, got %d", aggSecCRC)
		}
		aggRatio := float64(totalDictBytes) / float64(aggSecCRC)
		t.Logf("cold QueryColumnMetadataAggregates(small_tag): totalDictBytes=%d aggSecCRC=%d (%.1fx reduction)", totalDictBytes, aggSecCRC, aggRatio)
		if aggRatio <= 10.0 {
			t.Fatalf("expected >10x reduction in section checksum bytes on cold metadata agg of small_tag, got %.2fx (totalDict=%d secCRC=%d)", aggRatio, totalDictBytes, aggSecCRC)
		}
	})

	t.Run("multi_column_scan_verifies_second_requested_column_and_isolates_unrequested", func(t *testing.T) {
		col, d, cleanup := dictContractV3BuildLargeStringDictCollection(t, 1, 1024)
		defer cleanup()
		ref, _, contract := dictContractV3InspectFirstPart(t, col, d)
		small2Contract, ok := contract.Column("small_tag_2")
		if !ok || small2Contract.DictionarySection.Length == 0 {
			t.Fatalf("missing small_tag_2 dictionary contract")
		}
		// Corrupt the 2nd requested string column's dictionary block.
		corruptPartFileByteAt(t, d.ColumnAssetRootDir(), ref, int64(small2Contract.DictionarySection.Offset+small2Contract.DictionarySection.Length/2))
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())

		// Scanning ONLY small_tag must succeed (small_tag_2 is unrequested).
		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"small_tag"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err != nil {
			t.Fatalf("scan of uncorrupted small_tag failed: %v", err)
		}

		// Multi-column scan of ["small_tag", "small_tag_2"] MUST verify BOTH and fail closed on small_tag_2!
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"small_tag", "small_tag_2"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("multi-column scan with corrupt 2nd column err=%v want checksum failure", err)
		}

		// Multi-column QueryColumnMetadataAggregates MUST also verify BOTH and fail closed on small_tag_2!
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
		_, err = col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
			{Op: ColumnMetadataAggMin, Column: "small_tag"},
			{Op: ColumnMetadataAggMin, Column: "small_tag_2"},
		})
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("multi-column metadata agg with corrupt 2nd column err=%v want checksum failure", err)
		}
	})

	t.Run("corrupt_v2_dictionary_index_header_fails_closed", func(t *testing.T) {
		col, d, cleanup := dictContractV3BuildLargeStringDictCollection(t, 1, 1024)
		defer cleanup()
		ref, _, contract := dictContractV3InspectFirstPart(t, col, d)
		if contract.DictionaryIndexHeader.Length <= 0 {
			t.Fatalf("expected non-empty DictionaryIndexHeader, got %+v", contract.DictionaryIndexHeader)
		}
		// Flip a byte inside the v2 dictionary index header.
		corruptPartFileByteAt(t, d.ColumnAssetRootDir(), ref, int64(contract.DictionaryIndexHeader.Offset+contract.DictionaryIndexHeader.Length/2))
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())

		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"small_tag"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("scan with corrupt v2 dict index header err=%v want checksum failure", err)
		}

		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
		_, err = col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
			{Op: ColumnMetadataAggMin, Column: "small_tag"},
		})
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("metadata agg with corrupt v2 dict index header err=%v want checksum failure", err)
		}
	})

	t.Run("corrupt_unrequested_large_dict_block_not_touched", func(t *testing.T) {
		col, d, cleanup := dictContractV3BuildLargeStringDictCollection(t, 1, 1024)
		defer cleanup()
		ref, _, contract := dictContractV3InspectFirstPart(t, col, d)
		large0, ok := contract.Column("large_url_0")
		if !ok || large0.DictionarySection.Length == 0 {
			t.Fatalf("missing large_url_0 dictionary contract")
		}
		corruptPartFileByteAt(t, d.ColumnAssetRootDir(), ref, int64(large0.DictionarySection.Offset+large0.DictionarySection.Length/2))
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())

		// Scanning small_tag or aggregating small_tag does NOT touch large_url_0.
		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"small_tag"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err != nil {
			t.Fatalf("scan of small_tag touched corrupted unrequested large_url_0: %v", err)
		}
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
		aggRes, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
			{Op: ColumnMetadataAggMin, Column: "small_tag"},
		})
		if err != nil || aggRes.Values[0].String != "tag_00" {
			t.Fatalf("metadata agg of small_tag err=%v res=%+v", err, aggRes)
		}

		// Requesting large_url_0 MUST fail closed with checksum failure!
		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"large_url_0"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("scan of corrupted large_url_0 err=%v want checksum failure", err)
		}
	})

	t.Run("corrupt_adapter_metadata_dictionary_fails_closed", func(t *testing.T) {
		col, d, cleanup := dictContractV3BuildLargeStringDictCollection(t, 1, 1024)
		defer cleanup()
		ref, _, contract := dictContractV3InspectFirstPart(t, col, d)
		metaAux, ok := contract.AuxDictionary(typedColumnAdapterMetadataDictionary)
		if !ok || metaAux.Section.Length == 0 {
			t.Fatalf("missing %q in v3 AuxDictionaries=%+v", typedColumnAdapterMetadataDictionary, contract.AuxDictionaries)
		}
		// Flip a byte inside the __treedb_adapter_metadata v2 dictionary block.
		corruptPartFileByteAt(t, d.ColumnAssetRootDir(), ref, int64(metaAux.Section.Offset+metaAux.Section.Length/2))
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())

		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"small_tag"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("cold scan with corrupt %q dict block err=%v want checksum failure", typedColumnAdapterMetadataDictionary, err)
		}
	})

	t.Run("contract_vs_v2_index_binding_mismatches_fail_closed", func(t *testing.T) {
		col, d, cleanup := dictContractV3BuildLargeStringDictCollection(t, 1, 512)
		defer cleanup()
		ref, img, _ := dictContractV3InspectFirstPart(t, col, d)
		contractSec, err := img.LayoutContractSection()
		if err != nil {
			t.Fatalf("LayoutContractSection: %v", err)
		}
		contractBytes, err := typedcolumn.DecompressColumnPartLayoutContractSection(contractSec, img.Bytes[contractSec.Offset:contractSec.Offset+contractSec.Length])
		if err != nil {
			t.Fatalf("DecompressColumnPartLayoutContractSection: %v", err)
		}
		baseLC, err := parseColumnPartLayoutChecksumsFast(contractBytes)
		if err != nil {
			t.Fatalf("parseColumnPartLayoutChecksumsFast: %v", err)
		}
		rc := columnPhysicalAssetReadCache{rootDir: d.ColumnAssetRootDir()}
		pview := columnPhysicalAssetProjectedView{raw: img.Bytes, sectionScoped: true}

		cloneLC := func() *columnPartLayoutChecksums {
			cols := make(map[string]typedcolumn.ColumnPartLayoutContractFastColumn, len(baseLC.Columns))
			for k, v := range baseLC.Columns {
				cols[k] = v
			}
			aux := make(map[string]typedcolumn.ColumnPartLayoutContractSection, len(baseLC.AuxDictionaries))
			for k, v := range baseLC.AuxDictionaries {
				aux[k] = v
			}
			cp := *baseLC.ColumnPartLayoutContractFast
			cp.AuxDictionaries = aux
			cp.Columns = cols
			return &columnPartLayoutChecksums{
				ColumnPartLayoutContractFast: &cp,
			}
		}

		// 1. Shortened dictIndexHeader.Length (with recomputed CRC matching the
		// truncated prefix) MUST fail closed because it doesn't cover the full v2 index table.
		shortHdrLC := cloneLC()
		shortHdrLC.DictionaryIndexHeader.Length -= 8
		shortHdrLC.DictionaryIndexHeader.Checksum = crc.Checksum(img.Bytes[shortHdrLC.DictionaryIndexHeader.Offset : shortHdrLC.DictionaryIndexHeader.Offset+shortHdrLC.DictionaryIndexHeader.Length])
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
		if err := verifyColumnPartDictionarySectionIfCompact(&rc, ref, pview, img, nil, shortHdrLC, []string{"small_tag"}); err == nil {
			t.Fatalf("expected error on shortened dictIndexHeader.Length")
		}
		// Lengthened dictIndexHeader.Length (with recomputed CRC over extra payload bytes) MUST also fail closed.
		longHdrLC := cloneLC()
		longHdrLC.DictionaryIndexHeader.Length += 4
		longHdrLC.DictionaryIndexHeader.Checksum = crc.Checksum(img.Bytes[longHdrLC.DictionaryIndexHeader.Offset : longHdrLC.DictionaryIndexHeader.Offset+longHdrLC.DictionaryIndexHeader.Length])
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
		if err := verifyColumnPartDictionarySectionIfCompact(&rc, ref, pview, img, nil, longHdrLC, []string{"small_tag"}); err == nil || !strings.Contains(err.Error(), "does not match parsed table end") {
			t.Fatalf("lengthened dictIndexHeader err=%v want table end mismatch", err)
		}

		// 2. Column contract DictionarySection redirected to a DIFFERENT payload sub-range
		// (e.g., small_tag_2's valid block + valid CRC!) MUST fail closed because contract disagrees with v2 index!
		wrongRangeLC := cloneLC()
		smallTag := wrongRangeLC.Columns["small_tag"]
		smallTag2 := wrongRangeLC.Columns["small_tag_2"]
		smallTag.Dictionary = smallTag2.Dictionary
		wrongRangeLC.Columns["small_tag"] = smallTag
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
		if err := verifyColumnPartDictionarySectionIfCompact(&rc, ref, pview, img, nil, wrongRangeLC, []string{"small_tag"}); err == nil || !strings.Contains(err.Error(), "do not match verified v2 index") {
			t.Fatalf("contract/index range mismatch (section) err=%v want verified v2 index mismatch", err)
		}
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
		if err := verifyColumnPartDictionaryModesIfCompact(&rc, ref, pview, img, nil, wrongRangeLC, map[string]typedColumnAdapterDictionaryMode{"small_tag": {Forward: true}}); err == nil || !strings.Contains(err.Error(), "do not match verified v2 index") {
			t.Fatalf("contract/index range mismatch (modes) err=%v want verified v2 index mismatch", err)
		}

		// 3. Omitting a consumed physical column's dictionary contract record MUST fail closed!
		missingColLC := cloneLC()
		st := missingColLC.Columns["small_tag"]
		st.HasDictionary = false
		st.Dictionary = typedcolumn.ColumnPartLayoutContractSection{}
		missingColLC.Columns["small_tag"] = st
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
		if err := verifyColumnPartDictionarySectionIfCompact(&rc, ref, pview, img, nil, missingColLC, []string{"small_tag"}); err == nil || !strings.Contains(err.Error(), "missing from layout contract") {
			t.Fatalf("missing physical column dict contract err=%v want missing from layout contract", err)
		}

		// 4. Omitting __treedb_adapter_metadata from AuxDictionaries while present in v2 index MUST fail closed!
		missingMetaLC := cloneLC()
		delete(missingMetaLC.AuxDictionaries, typedColumnAdapterMetadataDictionary)
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
		if err := verifyColumnPartDictionaryModesIfCompact(&rc, ref, pview, img, nil, missingMetaLC, map[string]typedColumnAdapterDictionaryMode{"small_tag": {Forward: true}}); err == nil || !strings.Contains(err.Error(), "missing from layout contract") {
			t.Fatalf("missing adapter metadata aux dict contract err=%v want missing from layout contract", err)
		}
	})

	t.Run("legacy_v2_monolithic_dict_verification_compat", func(t *testing.T) {
		col, d, cleanup := dictContractV3BuildLargeStringDictCollection(t, 1, 512)
		defer cleanup()
		ref, img, contract := dictContractV3InspectFirstPart(t, col, d)
		dictSec, ok := findColumnPartImageSection(img, typedcolumn.ColumnPartImageSectionDictionaries)
		if !ok {
			t.Fatalf("missing dictionaries section")
		}
		fullDictSec := typedcolumn.ColumnPartLayoutContractSection{
			Offset:   dictSec.Offset,
			Length:   dictSec.Length,
			Checksum: crc.Checksum(img.Bytes[dictSec.Offset : dictSec.Offset+dictSec.Length]),
		}
		legacyLC := &columnPartLayoutChecksums{
			ColumnPartLayoutContractFast: &typedcolumn.ColumnPartLayoutContractFast{
				Version:            2,
				PartID:             contract.PartID,
				Rows:               contract.Rows,
				ImageVersion:       contract.ImageVersion,
				ManifestBytes:      contract.ManifestBytes,
				Descriptor:         contract.Descriptor,
				HasDictIndexHeader: false,
				Columns: map[string]typedcolumn.ColumnPartLayoutContractFastColumn{
					"small_tag":   {Dictionary: fullDictSec, HasDictionary: true},
					"large_url_0": {Dictionary: fullDictSec, HasDictionary: true},
				},
			},
		}
		rc := columnPhysicalAssetReadCache{rootDir: d.ColumnAssetRootDir()}
		pview := columnPhysicalAssetProjectedView{raw: img.Bytes, sectionScoped: true}

		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
		if err := verifyColumnPartDictionarySectionIfCompact(&rc, ref, pview, img, nil, legacyLC, []string{"small_tag"}); err != nil {
			t.Fatalf("legacy v2 monolithic dict verify failed: %v", err)
		}
		if err := verifyColumnPartDictionaryModesIfCompact(&rc, ref, pview, img, nil, legacyLC, map[string]typedColumnAdapterDictionaryMode{"small_tag": {Forward: true}}); err != nil {
			t.Fatalf("legacy v2 monolithic dict modes verify failed: %v", err)
		}

		// Flipping a byte in the monolithic section fails closed under legacy v2.
		corruptRaw := bytes.Clone(img.Bytes)
		corruptRaw[dictSec.Offset+dictSec.Length-1] ^= 0xff
		corruptPview := columnPhysicalAssetProjectedView{raw: corruptRaw, sectionScoped: true}
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())
		if err := verifyColumnPartDictionarySectionIfCompact(&rc, ref, corruptPview, img, nil, legacyLC, []string{"small_tag"}); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("legacy v2 corrupt monolithic dict err=%v want checksum failure", err)
		}
	})

	t.Run("empty_aux_dictionary_name_cold_round_trip_and_fail_closed", func(t *testing.T) {
		opts := typedcolumn.Options{
			SchemaVersion: 1,
			SchemaMode:    typedcolumn.ColumnSchemaFixed,
			Columns: []typedcolumn.ColumnDefinition{
				{Name: "id", Type: typedcolumn.ColumnTypeInt64, Encoding: typedcolumn.EncodingRawInt64, Compression: typedcolumn.CompressionNone, CompressionSet: true},
				{Name: "tag", Type: typedcolumn.ColumnTypeLowCardinalityCode, Encoding: typedcolumn.EncodingLowCardinalityUint32, Compression: typedcolumn.CompressionNone, CompressionSet: true, Cardinality: 2},
			},
			LogicalPrimaryKey: typedcolumn.LogicalPrimaryKey{Columns: []string{"id"}},
			SortKey:           typedcolumn.SortKey{Columns: []typedcolumn.SortKeyColumn{{Column: "id", Direction: typedcolumn.SortKeyAsc}}},
		}
		part, err := typedcolumn.BuildColumnPart(910, opts, typedcolumn.Batch{
			Rows: 4,
			Columns: map[string][]int64{
				"id":  {1, 2, 3, 4},
				"tag": {0, 1, 0, 1},
			},
		})
		if err != nil {
			t.Fatalf("BuildColumnPart: %v", err)
		}
		img, err := typedcolumn.BuildColumnPartImage(part, typedcolumn.ColumnPartImageOptions{
			SectionAlignment:          64,
			PerColumnDictionaryBlocks: true,
			Dictionaries: map[string]map[string]int64{
				"tag": {"alpha": 0, "beta": 1},
				"":    {"empty_aux_0": 0, "empty_aux_1": 1},
			},
			LayoutLogicalTypes: map[string]string{
				"id":  "int64",
				"tag": "string",
			},
		})
		if err != nil {
			t.Fatalf("BuildColumnPartImage: %v", err)
		}
		contractSec, err := img.LayoutContractSection()
		if err != nil {
			t.Fatalf("LayoutContractSection: %v", err)
		}
		contractBytes, err := typedcolumn.DecompressColumnPartLayoutContractSection(contractSec, img.Bytes[contractSec.Offset:contractSec.Offset+contractSec.Length])
		if err != nil {
			t.Fatalf("DecompressColumnPartLayoutContractSection: %v", err)
		}
		lc, err := parseColumnPartLayoutChecksumsFast(contractBytes)
		if err != nil {
			t.Fatalf("parseColumnPartLayoutChecksumsFast: %v", err)
		}
		auxSec, ok := lc.AuxDictionaries[""]
		if !ok || auxSec.Length <= 0 {
			t.Fatalf("expected fast-parsed aux dictionary entry for empty name, got ok=%v sec=%+v", ok, auxSec)
		}
		rootDir := t.TempDir()
		ref := ColumnAssetRef{FileID: 910, Offset: 0, Length: int64(len(img.Bytes))}
		rc := columnPhysicalAssetReadCache{rootDir: rootDir}
		pview := columnPhysicalAssetProjectedView{raw: img.Bytes, sectionScoped: true}

		resetAllColdColumnCachesForRoot(rootDir)
		if err := verifyColumnPartDictionarySectionIfCompact(&rc, ref, pview, img, nil, lc, []string{"", "tag"}); err != nil {
			t.Fatalf("verifyColumnPartDictionarySectionIfCompact with empty aux name: %v", err)
		}
		resetAllColdColumnCachesForRoot(rootDir)
		if err := verifyColumnPartDictionaryModesIfCompact(&rc, ref, pview, img, nil, lc, map[string]typedColumnAdapterDictionaryMode{"": {Forward: true}, "tag": {Forward: true}}); err != nil {
			t.Fatalf("verifyColumnPartDictionaryModesIfCompact with empty aux name: %v", err)
		}

		// Corrupting the empty-named aux dictionary block must fail closed on cold verification.
		corruptRaw := bytes.Clone(img.Bytes)
		corruptRaw[auxSec.Offset] ^= 0xff
		corruptPview := columnPhysicalAssetProjectedView{raw: corruptRaw, sectionScoped: true}
		resetAllColdColumnCachesForRoot(rootDir)
		if err := verifyColumnPartDictionarySectionIfCompact(&rc, ref, corruptPview, img, nil, lc, []string{""}); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("corrupt empty-named aux dict (section) err=%v want checksum failure", err)
		}
		resetAllColdColumnCachesForRoot(rootDir)
		if err := verifyColumnPartDictionaryModesIfCompact(&rc, ref, corruptPview, img, nil, lc, map[string]typedColumnAdapterDictionaryMode{"": {Forward: true}}); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("corrupt empty-named aux dict (modes) err=%v want checksum failure", err)
		}
	})
}
