package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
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
	contractBytes := raw[contractSec.Offset : contractSec.Offset+contractSec.Length]

	full, err := typedcolumn.DecodeColumnPartLayoutContract(contractBytes)
	if err != nil {
		t.Fatalf("DecodeColumnPartLayoutContract: %v", err)
	}
	fast, err := parseColumnPartLayoutChecksumsFast(contractBytes)
	if err != nil {
		t.Fatalf("parseColumnPartLayoutChecksumsFast: %v", err)
	}
	if fast.partID != full.PartID || fast.rows != full.Rows || fast.imageVersion != full.ImageVersion || fast.manifestBytes != full.ManifestBytes {
		t.Fatalf("header mismatch: fast=%+v full=(part=%d rows=%d ver=%d manifest=%d)", fast, full.PartID, full.Rows, full.ImageVersion, full.ManifestBytes)
	}
	if fast.descriptor != full.Descriptor {
		t.Fatalf("descriptor mismatch: fast=%+v full=%+v", fast.descriptor, full.Descriptor)
	}
	if len(fast.columns) != len(full.Columns) {
		t.Fatalf("column count=%d want %d", len(fast.columns), len(full.Columns))
	}
	for _, want := range full.Columns {
		got, ok := fast.columns[want.Name]
		if !ok {
			t.Fatalf("missing column %q", want.Name)
		}
		if got.section != want.Section {
			t.Fatalf("col %q section=%+v want %+v", want.Name, got.section, want.Section)
		}
		if got.offsets != want.OffsetsSection || got.values != want.ValuesSection {
			t.Fatalf("col %q offsets/values mismatch", want.Name)
		}
		if got.hasDictionary != (want.Dictionary && want.DictionarySection != (typedcolumn.ColumnPartLayoutContractSection{})) {
			t.Fatalf("col %q hasDictionary=%v want %v", want.Name, got.hasDictionary, want.Dictionary)
		}
		if got.hasDictionary && got.dictionary != want.DictionarySection {
			t.Fatalf("col %q dict section=%+v want %+v", want.Name, got.dictionary, want.DictionarySection)
		}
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
		dictSec, ok := findColumnPartImageSection(img, typedcolumn.ColumnPartImageSectionDictionaries)
		if !ok || dictSec.Length == 0 {
			t.Fatalf("missing dictionaries section")
		}
		corruptPartFileByteAt(t, d.ColumnAssetRootDir(), ref, int64(dictSec.Offset+dictSec.Length/2))
		resetAllColdColumnCachesForRoot(d.ColumnAssetRootDir())

		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"small_tag"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("CachedVerify corrupt compact dict err=%v want checksum failure", err)
		}
	})

	t.Run("corrupt_large_indexed_v2_dictionary_section", func(t *testing.T) {
		// Build a part with an indexed-v2 dictionary section > 256 KiB and verify
		// that flipping a byte in the dictionary payload fails closed with checksum.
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

		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"s_a"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrityCachedVerify,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("CachedVerify corrupt large indexed-v2 dict err=%v want checksum failure", err)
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
		// Descriptor CRC32 in LayoutContract sits at bytes [48:52] of the section.
		corruptOffset := int64(contractSec.Offset + 48)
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
