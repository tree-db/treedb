package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/typedcolumn"
)

func openColdV4TestCollection(
	t *testing.T,
	name string,
	cols []ColumnStoreColumn,
	sortKey []ColumnSortKey,
	retained ColumnRetainedPayloadPolicy,
) (*Collection, *backenddb.DB, func()) {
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
		if cleanupErr != nil {
			_ = cleanupErr()
		}
	}
	mgr := NewCollectionManager(d)
	colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
		DocumentFormat:      DocumentFormatJSON,
		Columns:             cols,
		SortKey:             sortKey,
		RetainedPayload:     retained,
		ProfileSupport:      ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: retained == ColumnRetainedPayloadNone,
	})
	if err != nil {
		cleanup()
		t.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: name, Options: colOpts}); err != nil {
		cleanup()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		cleanup()
		t.Fatalf("OpenCollection: %v", err)
	}
	return col, d, cleanup
}

func inspectPartLayoutChecksumsAt(t *testing.T, col *Collection, d *backenddb.DB, idx int) (ColumnAssetRef, typedcolumn.ColumnPartImage, *columnPartLayoutChecksums) {
	t.Helper()
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(context.Background(), columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	if idx >= len(view.TypedColumnPartRefs) {
		closeView()
		t.Fatalf("part index %d out of range (%d parts)", idx, len(view.TypedColumnPartRefs))
	}
	ref := view.TypedColumnPartRefs[idx].Ref
	closeView()
	raw, err := readColumnPhysicalAssetFromManagerIntoWithIntegrity(d.ColumnAssetRootDir(), ref, nil, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("read part %d: %v", idx, err)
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

func sectionCacheStateForRef(
	t *testing.T,
	col *Collection,
	rootDir string,
	ref ColumnAssetRef,
	sec typedcolumn.ColumnPartLayoutContractSection,
) bool {
	t.Helper()
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(context.Background(), columnManifestScanNoSidecars())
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
	return columnAssetVerifiedSectionCacheContains(rootDir, ref, pview.fileIdentity, sec.Offset, sec.Length, sec.Checksum)
}

func flipSegmentByteAt(t *testing.T, rootDir string, ref ColumnAssetRef, relOffset int) func() {
	t.Helper()
	corruptPartFileByteAt(t, rootDir, ref, int64(relOffset))
	return func() {
		corruptPartFileByteAt(t, rootDir, ref, int64(relOffset))
	}
}

func TestColdV4MetadataAggregates_VerifyDescriptorFalseZeroCountAndFailClosed(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap view requires unix platform")
	}
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "all_zero", Path: "all_zero", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "no_zero", Path: "no_zero", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "mixed_signed", Path: "mixed_signed", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "narrow_i16", Path: "narrow_i16", ValueType: ColumnStoreValueInt16, Owner: TypedStorageOwnerColumnPart},
		{Name: "nullable_val", Path: "nullable_val", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}
	col, d, cleanup := openColdV4TestCollection(t, "v4_meta_zero", cols, nil, ColumnRetainedPayloadNonColumn)
	defer cleanup()

	specs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggCountNonZero, Column: "all_zero"},
		{Op: ColumnMetadataAggCountZero, Column: "all_zero"},
		{Op: ColumnMetadataAggCountNonZero, Column: "no_zero"},
		{Op: ColumnMetadataAggCountZero, Column: "no_zero"},
		{Op: ColumnMetadataAggCountNonZero, Column: "mixed_signed"},
		{Op: ColumnMetadataAggCountZero, Column: "mixed_signed"},
		{Op: ColumnMetadataAggCountNonZero, Column: "narrow_i16"},
		{Op: ColumnMetadataAggCountZero, Column: "narrow_i16"},
		{Op: ColumnMetadataAggSum, Column: "mixed_signed"},
	}

	// Collection with no active column manifest yet must fail closed with ErrColumnQueryPlanUnsupported.
	if _, err := col.QueryColumnMetadataAggregates(ctx, specs); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("pre-insert QueryColumnMetadataAggregates err=%v want ErrColumnQueryPlanUnsupported", err)
	}

	// Insert 2 parts with known distributions including narrow int16 and nullable int64.
	var (
		wantTotal      int64
		wantMixedZero  int64
		wantMixedNZ    int64
		wantMixedSum   int64
		wantNarrowZero int64
		wantNarrowNZ   int64
	)
	for p := 0; p < 2; p++ {
		const n = 400
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			g := p*n + i
			wantTotal++
			noZero := int64(g + 1)
			if g%2 == 1 {
				noZero = -noZero
			}
			var mixed int64
			switch g % 5 {
			case 0:
				mixed = 0
				wantMixedZero++
			case 1:
				mixed = -int64(g + 7)
				wantMixedNZ++
			default:
				mixed = int64(g + 3)
				wantMixedNZ++
			}
			wantMixedSum += mixed

			var narrow int64
			if g%3 == 0 {
				narrow = 0
				wantNarrowZero++
			} else {
				narrow = int64((g % 30) - 15)
				if narrow == 0 {
					narrow = 7
				}
				wantNarrowNZ++
			}

			row := map[string]any{
				"all_zero":     int64(0),
				"no_zero":      noZero,
				"mixed_signed": mixed,
				"narrow_i16":   narrow,
			}
			switch g % 4 {
			case 0:
				row["nullable_val"] = nil
			case 1:
				row["nullable_val"] = int64(0)
			default:
				row["nullable_val"] = int64(g + 1)
			}
			raw, err := json.Marshal(row)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			ids[i] = []byte(fmt.Sprintf("p%d_r%04d", p, i))
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	rootDir := d.ColumnAssetRootDir()
	ref0, _, lc0 := inspectPartLayoutChecksumsAt(t, col, d, 0)
	ref1, _, lc1 := inspectPartLayoutChecksumsAt(t, col, d, 1)
	if lc0.Version != typedcolumn.ColumnPartLayoutContractVersionV4 || !lc0.HasColumnStats {
		t.Fatalf("expected v4 layout contract with HasColumnStats=true, got ver=%d hasStats=%v", lc0.Version, lc0.HasColumnStats)
	}

	// 1. Cold metadata aggregate: exact ZeroCount parity + ZERO part_descriptor verification!
	resetAllColdColumnCachesForRoot(rootDir)
	fullBefore := columnAssetFullChecksumBytes.Load()
	secBefore := columnAssetSectionChecksumBytes.Load()

	res, err := col.QueryColumnMetadataAggregates(ctx, specs)
	if err != nil {
		t.Fatalf("cold QueryColumnMetadataAggregates: %v", err)
	}
	fullDelta := columnAssetFullChecksumBytes.Load() - fullBefore
	secDelta := columnAssetSectionChecksumBytes.Load() - secBefore
	if fullDelta != 0 {
		t.Fatalf("expected 0 full-part CRC bytes on cold v4 metadata agg, got %d", fullDelta)
	}
	wantStatsBytes := int64(lc0.ColumnStats.Length + lc1.ColumnStats.Length)
	if secDelta != wantStatsBytes {
		t.Fatalf("cold metadata agg checksummed %d bytes, want exact column_stats sum %d (descriptor len=%d+%d must NOT be hashed)",
			secDelta, wantStatsBytes, lc0.Descriptor.Length, lc1.Descriptor.Length)
	}
	if sectionCacheStateForRef(t, col, rootDir, ref0, lc0.Descriptor) || sectionCacheStateForRef(t, col, rootDir, ref1, lc1.Descriptor) {
		t.Fatalf("part_descriptor MUST NOT be verified during v4 metadata aggregate")
	}
	if !sectionCacheStateForRef(t, col, rootDir, ref0, lc0.ColumnStats) || !sectionCacheStateForRef(t, col, rootDir, ref1, lc1.ColumnStats) {
		t.Fatalf("column_stats MUST be verified and cached during v4 metadata aggregate")
	}

	wantVals := []int64{
		wantTotal,
		0,
		wantTotal,
		wantTotal,
		0,
		wantMixedNZ,
		wantMixedZero,
		wantNarrowNZ,
		wantNarrowZero,
		wantMixedSum,
	}
	for i, want := range wantVals {
		if !res.Values[i].HasValue || res.Values[i].Int64 != want {
			t.Fatalf("spec[%d]=%+v want %d", i, res.Values[i], want)
		}
	}

	// 1b. Nullable int64 (EncodingNullableInt64 omits Int64ColumnStats) MUST fail closed
	// with ErrColumnQueryPlanUnsupported so the query planner falls back cleanly.
	for _, op := range []ColumnMetadataAggOp{ColumnMetadataAggCountNonZero, ColumnMetadataAggCountZero} {
		if _, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{{Op: op, Column: "nullable_val"}}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
			t.Fatalf("nullable_val op=%v err=%v want ErrColumnQueryPlanUnsupported", op, err)
		}
	}

	// 2. Corrupting part_descriptor MUST NOT break v4 metadata agg, while
	// ScanProjectedColumnsParallel MUST fail closed against lc0.Descriptor!
	restoreDesc := flipSegmentByteAt(t, rootDir, ref0, lc0.Descriptor.Offset+lc0.Descriptor.Length/2)
	resetAllColdColumnCachesForRoot(rootDir)
	if _, err := col.QueryColumnMetadataAggregates(ctx, specs); err != nil {
		restoreDesc()
		t.Fatalf("v4 metadata agg should not read part_descriptor, got err=%v", err)
	}
	if _, err := col.ScanProjectedColumnsParallel(ctx, []string{"mixed_signed"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, _ *ProjectedColumnBatch) error { return nil }); err == nil || !strings.Contains(err.Error(), "checksum") {
		restoreDesc()
		t.Fatalf("projected scan with corrupt part_descriptor err=%v want checksum failure", err)
	}
	restoreDesc()

	// 3. Corrupting column_stats MUST fail closed against lc0.ColumnStats.Checksum!
	restoreStats := flipSegmentByteAt(t, rootDir, ref0, lc0.ColumnStats.Offset+lc0.ColumnStats.Length/2)
	resetAllColdColumnCachesForRoot(rootDir)
	if _, err := col.QueryColumnMetadataAggregates(ctx, specs); err == nil || !strings.Contains(err.Error(), "checksum") {
		restoreStats()
		t.Fatalf("corrupt column_stats err=%v want checksum failure", err)
	}
	restoreStats()

	// 4. Deleting a document (mutation part) MUST return ErrColumnQueryPlanUnsupported.
	if err := col.Delete([]byte("p0_r0000")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	resetAllColdColumnCachesForRoot(rootDir)
	if _, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{{Op: ColumnMetadataAggCountNonZero, Column: "mixed_signed"}}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("after Delete, expected ErrColumnQueryPlanUnsupported, got %v", err)
	}
}

func TestColdV4StatsBeforeDescriptorIntegerZonePruning(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap view requires unix platform")
	}
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "key_id", Path: "key_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "metric", Path: "metric", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "label", Path: "label", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	col, d, cleanup := openColdV4TestCollection(t, "v4_stats_before_desc", cols, []ColumnSortKey{{Column: "key_id"}}, ColumnRetainedPayloadNone)
	defer cleanup()

	// Part 0: key_id in [100..499], Part 1: key_id in [5000..5399].
	partRanges := [2]int64{100, 5000}
	for p, base := range partRanges {
		const n = 400
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			row := map[string]any{
				"key_id": base + int64(i),
				"metric": int64(i * 10),
				"label":  fmt.Sprintf("item_%04d", p*1000+i),
			}
			raw, err := json.Marshal(row)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			ids[i] = []byte(fmt.Sprintf("p%d_r%04d", p, i))
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	rootDir := d.ColumnAssetRootDir()
	ref0, _, lc0 := inspectPartLayoutChecksumsAt(t, col, d, 0)
	ref1, _, lc1 := inspectPartLayoutChecksumsAt(t, col, d, 1)

	resetAllColdColumnCachesForRoot(rootDir)
	var matched int64
	stats, err := col.ScanProjectedColumnsParallel(ctx, []string{"key_id", "metric"}, ColumnarBatchScanOptions{
		Workers:          1,
		ZeroCopyGranules: true,
		ZonePredicates: []ColumnZonePredicate{
			{Column: "key_id", Op: ColumnZoneOpEq, IntVal: 5123},
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		for i, v := range batch.Columns[0].Int64s {
			if v == 5123 {
				matched++
				if batch.Columns[1].Int64s[i] != 1230 {
					return fmt.Errorf("unexpected metric=%d want 1230", batch.Columns[1].Int64s[i])
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel: %v", err)
	}
	if matched != 1 || stats.PartsPruned != 1 || stats.PartsScanned != 1 {
		t.Fatalf("matched=%d stats=%+v want matched=1 PartsPruned=1 PartsScanned=1", matched, stats)
	}
	// Pruned Part 0 verified column_stats ONLY and NEVER verified part_descriptor!
	if !sectionCacheStateForRef(t, col, rootDir, ref0, lc0.ColumnStats) {
		t.Fatalf("expected pruned part 0 column_stats to be verified")
	}
	if sectionCacheStateForRef(t, col, rootDir, ref0, lc0.Descriptor) {
		t.Fatalf("pruned part 0 part_descriptor MUST NOT be verified")
	}
	// Surviving Part 1 verified BOTH column_stats AND part_descriptor!
	if !sectionCacheStateForRef(t, col, rootDir, ref1, lc1.ColumnStats) || !sectionCacheStateForRef(t, col, rootDir, ref1, lc1.Descriptor) {
		t.Fatalf("surviving part 1 must verify both column_stats and part_descriptor")
	}

	// Corrupting column_stats on pruned Part 0 MUST fail closed before pruning!
	restoreStats := flipSegmentByteAt(t, rootDir, ref0, lc0.ColumnStats.Offset+lc0.ColumnStats.Length/2)
	resetAllColdColumnCachesForRoot(rootDir)
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"key_id", "metric"}, ColumnarBatchScanOptions{
		Workers:          1,
		ZeroCopyGranules: true,
		ZonePredicates: []ColumnZonePredicate{
			{Column: "key_id", Op: ColumnZoneOpEq, IntVal: 5123},
		},
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	restoreStats()
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("corrupt pruned-part column_stats err=%v want checksum failure", err)
	}
}

func TestColdV4SelectivePerBlockPayloadCRC32(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap view requires unix platform")
	}
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "grp_id", Path: "grp_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "payload_a", Path: "payload_a", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "payload_b", Path: "payload_b", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}
	col, d, cleanup := openColdV4TestCollection(t, "v4_block_crc", cols, []ColumnSortKey{{Column: "grp_id"}}, ColumnRetainedPayloadNone)
	defer cleanup()

	// Build a single 16-granule part (16 * 8192 = 131,072 rows) where granule g
	// has grp_id == g and high-entropy payload_a/payload_b so every block has a
	// substantial compressed payload.
	const numGranules = 16
	const rowsPerGranule = typedcolumn.DefaultRowsPerGranule
	const totalRows = numGranules * rowsPerGranule
	ids := make([][]byte, totalRows)
	docs := make([][]byte, totalRows)
	for g := 0; g < numGranules; g++ {
		for r := 0; r < rowsPerGranule; r++ {
			idx := g*rowsPerGranule + r
			x := (uint64(idx+1) * 0x9e3779b97f4a7c15) ^ (uint64(g+17) * 0xbf58476d1ce4e5b9)
			y := (uint64(idx+101) * 0x94d049bb133111eb) ^ (x >> 23)
			ids[idx] = []byte(fmt.Sprintf("r%06d", idx))
			docs[idx] = []byte(fmt.Sprintf(`{"grp_id":%d,"payload_a":%d,"payload_b":%d}`, g, int64(x^(x>>31)), int64(y^(y>>29))))
		}
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	rootDir := d.ColumnAssetRootDir()
	ref, _, lc := inspectPartLayoutChecksumsAt(t, col, d, 0)
	colA := lc.Columns["payload_a"]
	colB := lc.Columns["payload_b"]
	if !colA.HasBlockCRC32() || colA.BlockCount != numGranules {
		t.Fatalf("payload_a HasBlockCRC32=%v blocks=%d want (true, %d)", colA.HasBlockCRC32(), colA.BlockCount, numGranules)
	}
	if !colB.HasBlockCRC32() || colB.BlockCount != numGranules {
		t.Fatalf("payload_b HasBlockCRC32=%v blocks=%d want (true, %d)", colB.HasBlockCRC32(), colB.BlockCount, numGranules)
	}

	const targetBlock = 5
	const otherBlock = 11
	brA5, ok := lc.ColumnBlockRange("payload_a", targetBlock)
	if !ok || brA5.Length == 0 {
		t.Fatalf("missing payload_a block %d range", targetBlock)
	}
	brB5, ok := lc.ColumnBlockRange("payload_b", targetBlock)
	if !ok || brB5.Length == 0 {
		t.Fatalf("missing payload_b block %d range", targetBlock)
	}
	brA11, ok := lc.ColumnBlockRange("payload_a", otherBlock)
	if !ok || brA11.Length == 0 {
		t.Fatalf("missing payload_a block %d range", otherBlock)
	}

	// 1. PreFilterGranule selects ONLY block 5 -> verifies ONLY block 5 of payload_a & payload_b!
	cache := newColumnBlockCache(64 << 20)
	restoreCache := setGlobalColumnBlockCacheForTest(cache)
	defer restoreCache()
	resetAllColdColumnCachesForRoot(rootDir)

	secBefore := columnAssetSectionChecksumBytes.Load()
	var gotRows int64
	_, err := col.ScanProjectedColumnsParallel(ctx, []string{"grp_id", "payload_a", "payload_b"}, ColumnarBatchScanOptions{
		Workers:          1,
		ZeroCopyGranules: true,
		PreFilterColumns: []string{"grp_id"},
		PreFilterGranule: func(_ int, batch *ProjectedColumnBatch) (bool, error) {
			return len(batch.Columns[0].Int64s) > 0 && batch.Columns[0].Int64s[0] == targetBlock, nil
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		gotRows += int64(batch.Rows)
		return nil
	})
	if err != nil {
		t.Fatalf("PreFilterGranule scan: %v", err)
	}
	if gotRows != rowsPerGranule {
		t.Fatalf("gotRows=%d want %d", gotRows, rowsPerGranule)
	}
	secDelta := columnAssetSectionChecksumBytes.Load() - secBefore
	fullPayloadBytes := int64(colA.Section.Length + colB.Section.Length)
	selectedPayloadBytes := int64(brA5.Length + brB5.Length)
	expectedTotal := int64(lc.Descriptor.Length+lc.Columns["grp_id"].Section.Length) + selectedPayloadBytes
	if secDelta != expectedTotal {
		t.Fatalf("selective PreFilterGranule checksum bytes=%d want %d (full payload alone=%d, selected block5=%d)",
			secDelta, expectedTotal, fullPayloadBytes, selectedPayloadBytes)
	}
	if selectedPayloadBytes*4 >= fullPayloadBytes {
		t.Fatalf("expected selected block5 bytes (%d) << full payload bytes (%d)", selectedPayloadBytes, fullPayloadBytes)
	}
	// Whole payload_a and payload_b sections MUST NOT be cached as verified!
	if sectionCacheStateForRef(t, col, rootDir, ref, colA.Section) || sectionCacheStateForRef(t, col, rootDir, ref, colB.Section) {
		t.Fatalf("partially verified payload columns MUST NOT be marked whole-section verified in cache")
	}

	// 2. Corrupting the SURVIVING block (block 5) MUST fail closed with PayloadCRC32 error!
	restoreBlk5 := flipSegmentByteAt(t, rootDir, ref, int(brA5.Offset)+int(brA5.Length)/2)
	resetAllColdColumnCachesForRoot(rootDir)
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"grp_id", "payload_a", "payload_b"}, ColumnarBatchScanOptions{
		Workers:          1,
		ZeroCopyGranules: true,
		PreFilterColumns: []string{"grp_id"},
		PreFilterGranule: func(_ int, batch *ProjectedColumnBatch) (bool, error) {
			return len(batch.Columns[0].Int64s) > 0 && batch.Columns[0].Int64s[0] == targetBlock, nil
		},
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	restoreBlk5()
	if err == nil || !strings.Contains(err.Error(), "payload_crc32") {
		t.Fatalf("corrupt surviving block 5 err=%v want payload_crc32 failure", err)
	}

	// 3. Corrupting a PRUNED block (block 11) MUST NOT fail a query selecting only block 5,
	// AND a subsequent query selecting block 11 MUST fail closed with PayloadCRC32 error!
	restoreBlk11 := flipSegmentByteAt(t, rootDir, ref, int(brA11.Offset)+int(brA11.Length)/2)
	defer restoreBlk11()
	resetAllColdColumnCachesForRoot(rootDir)

	var block5Rows int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"grp_id", "payload_a", "payload_b"}, ColumnarBatchScanOptions{
		Workers:          1,
		ZeroCopyGranules: true,
		PreFilterColumns: []string{"grp_id"},
		PreFilterGranule: func(_ int, batch *ProjectedColumnBatch) (bool, error) {
			return len(batch.Columns[0].Int64s) > 0 && batch.Columns[0].Int64s[0] == targetBlock, nil
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		block5Rows += int64(batch.Rows)
		return nil
	})
	if err != nil || block5Rows != rowsPerGranule {
		t.Fatalf("query selecting clean block 5 failed when pruned block 11 was corrupt: rows=%d err=%v", block5Rows, err)
	}
	// Now query block 11 WITHOUT resetting caches — MUST STILL fail closed!
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"grp_id", "payload_a", "payload_b"}, ColumnarBatchScanOptions{
		Workers:          1,
		ZeroCopyGranules: true,
		PreFilterColumns: []string{"grp_id"},
		PreFilterGranule: func(_ int, batch *ProjectedColumnBatch) (bool, error) {
			return len(batch.Columns[0].Int64s) > 0 && batch.Columns[0].Int64s[0] == otherBlock, nil
		},
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "payload_crc32") {
		t.Fatalf("subsequent query selecting corrupt block 11 err=%v want payload_crc32 failure", err)
	}

	// 4. Also test batch ZonePredicates selective block CRC32 (non-PREWHERE path) with block 11 still corrupt!
	resetAllColdColumnCachesForRoot(rootDir)
	var zoneRows int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"grp_id", "payload_a"}, ColumnarBatchScanOptions{
		Workers:          1,
		ZeroCopyGranules: true,
		ZonePredicates: []ColumnZonePredicate{
			{Column: "grp_id", Op: ColumnZoneOpEq, IntVal: targetBlock},
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		zoneRows += int64(batch.Rows)
		return nil
	})
	if err != nil || zoneRows != rowsPerGranule {
		t.Fatalf("zone-pruned query selecting clean block 5 failed: rows=%d err=%v", zoneRows, err)
	}
}

func TestColdV4SelectivePerBlockPayloadCRC32_FallbackWholeSectionVerify(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap view requires unix platform")
	}
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "grp_id", Path: "grp_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "payload_a", Path: "payload_a", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "raw_str", Path: "raw_str", ValueType: ColumnStoreValueString, Dictionary: false, Owner: TypedStorageOwnerColumnPart},
		{Name: "narrow_i32", Path: "narrow_i32", ValueType: ColumnStoreValueInt32, Owner: TypedStorageOwnerColumnPart},
	}
	col, d, cleanup := openColdV4TestCollection(t, "v4_blockcrc_fallback", cols, []ColumnSortKey{{Column: "grp_id"}}, ColumnRetainedPayloadNone)
	defer cleanup()

	// Build a single part with 16 granules (16 * 8192 = 131072 rows) where
	// payload_a is > 64 KiB so selective per-block CRC32 would trigger if the
	// projection were block-pruning eligible, while raw_str (non-dictionary
	// string) and narrow_i32 (int32) force full-part batch decode fallback.
	const (
		numGranules    = 16
		rowsPerGranule = 8192
		totalRows      = numGranules * rowsPerGranule
	)
	ids := make([][]byte, totalRows)
	docs := make([][]byte, totalRows)
	var rng uint64 = 0x517cc1b727220a95
	nextRand := func() int64 {
		rng ^= rng << 13
		rng ^= rng >> 7
		rng ^= rng << 17
		return int64(rng & 0x7fffffffffffffff)
	}
	for g := 0; g < numGranules; g++ {
		for r := 0; r < rowsPerGranule; r++ {
			idx := g*rowsPerGranule + r
			pa := nextRand()
			ids[idx] = []byte(fmt.Sprintf("k%06d", idx))
			docs[idx] = []byte(fmt.Sprintf(`{"grp_id":%d,"payload_a":%d,"raw_str":"s%d","narrow_i32":%d}`, g, pa, g, r))
		}
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	rootDir := d.ColumnAssetRootDir()
	ref, _, lc := inspectPartLayoutChecksumsAt(t, col, d, 0)
	colA, ok := lc.Columns["payload_a"]
	if !ok || !colA.HasBlockCRC32() || colA.BlockCount != numGranules || colA.Section.Length < 64<<10 {
		t.Fatalf("payload_a layout mismatch: ok=%v hasCRC=%v blocks=%d len=%d", ok, colA.HasBlockCRC32(), colA.BlockCount, colA.Section.Length)
	}

	const (
		targetBlock = 5
		otherBlock  = 11
	)
	brA11, ok := lc.ColumnBlockRange("payload_a", otherBlock)
	if !ok || brA11.Length == 0 {
		t.Fatalf("missing block range for payload_a block %d", otherBlock)
	}

	// Corrupt non-matching block 11 of payload_a. Because projecting raw_str
	// (non-dict string) or narrow_i32 disables block-pruned decode and falls
	// back to decoding all blocks of payload_a, the scan MUST verify the whole
	// section and fail closed with a checksum error on BOTH ZeroCopyGranules=false and true.
	restoreBlk11 := flipSegmentByteAt(t, rootDir, ref, int(brA11.Offset)+int(brA11.Length)/2)
	for _, proj := range [][]string{
		{"grp_id", "payload_a", "raw_str"},
		{"grp_id", "payload_a", "narrow_i32"},
	} {
		for _, zc := range []bool{false, true} {
			resetAllColdColumnCachesForRoot(rootDir)
			_, err := col.ScanProjectedColumnsParallel(ctx, proj, ColumnarBatchScanOptions{
				Workers:          1,
				ZeroCopyGranules: zc,
				ZonePredicates: []ColumnZonePredicate{
					{Column: "grp_id", Op: ColumnZoneOpEq, IntVal: targetBlock},
				},
			}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
			if err == nil || !strings.Contains(err.Error(), "checksum") {
				restoreBlk11()
				t.Fatalf("proj=%v ZeroCopyGranules=%v: expected whole-section checksum failure for corrupt non-matching block 11, got err=%v", proj, zc, err)
			}
		}
	}
	restoreBlk11()

	// After restoring block 11, both modes succeed and verify/cache the full payload_a section.
	for _, zc := range []bool{false, true} {
		resetAllColdColumnCachesForRoot(rootDir)
		var scannedRows int64
		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"grp_id", "payload_a", "raw_str"}, ColumnarBatchScanOptions{
			Workers:          1,
			ZeroCopyGranules: zc,
			ZonePredicates: []ColumnZonePredicate{
				{Column: "grp_id", Op: ColumnZoneOpEq, IntVal: targetBlock},
			},
		}, func(_ int, batch *ProjectedColumnBatch) error {
			scannedRows += int64(batch.Rows)
			if len(batch.Columns) != 3 || len(batch.Columns[2].Strings) != batch.Rows {
				return fmt.Errorf("unexpected raw_str column len=%d rows=%d", len(batch.Columns[2].Strings), batch.Rows)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("ZeroCopyGranules=%v clean scan err=%v", zc, err)
		}
		if scannedRows != totalRows {
			t.Fatalf("ZeroCopyGranules=%v clean fallback scan rows=%d want %d", zc, scannedRows, totalRows)
		}
		if !sectionCacheStateForRef(t, col, rootDir, ref, colA.Section) {
			t.Fatalf("ZeroCopyGranules=%v: expected whole payload_a section to be verified and cached on fallback scan", zc)
		}
	}
}

func TestColdV4DLEN_EmptyOnlyLengthsOnlyCacheAndFailClosed(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap view requires unix platform")
	}
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "id_num", Path: "id_num", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "phrase_with_empty", Path: "phrase_with_empty", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "title_non_empty", Path: "title_non_empty", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "utf8_url", Path: "utf8_url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	col, d, cleanup := openColdV4TestCollection(t, "v4_dlen", cols, nil, ColumnRetainedPayloadNone)
	defer cleanup()

	utf8Samples := []string{
		"",
		"ascii-short",
		"https://example.invalid/path/Привет-мир",
		"日本語テスト🚀🎉",
		"café-résumé-naïve",
		"plain_ascii_token_0123456789",
	}

	const nRows = 1200
	ids := make([][]byte, nRows)
	docs := make([][]byte, nRows)
	wantEmptyPhraseRows := int64(0)
	wantNonEmptyPhraseRows := int64(0)
	wantTotalRuneLen := int64(0)
	wantTotalByteLen := int64(0)
	for i := 0; i < nRows; i++ {
		var phrase string
		if i%3 == 0 {
			phrase = ""
			wantEmptyPhraseRows++
		} else {
			phrase = fmt.Sprintf("query_term_%04d_payload_%s", i%400, strings.Repeat("x", 40+(i%20)))
			wantNonEmptyPhraseRows++
		}
		title := fmt.Sprintf("doc_title_%04d_%s", i%350, strings.Repeat("t", 30+(i%15)))
		u := utf8Samples[i%len(utf8Samples)]
		if i >= len(utf8Samples) && i%len(utf8Samples) != 0 {
			u = fmt.Sprintf("%s_%04d", u, i%250)
		}
		wantTotalRuneLen += int64(utf8.RuneCountInString(u))
		wantTotalByteLen += int64(len(u))

		row := map[string]any{
			"id_num":            int64(i),
			"phrase_with_empty": phrase,
			"title_non_empty":   title,
			"utf8_url":          u,
		}
		raw, err := json.Marshal(row)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		ids[i] = []byte(fmt.Sprintf("r%05d", i))
		docs[i] = raw
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	rootDir := d.ColumnAssetRootDir()
	ref, img, lc := inspectPartLayoutChecksumsAt(t, col, d, 0)
	if !lc.HasDictLengths {
		t.Fatalf("expected v4 layout contract HasDictLengths=true")
	}
	dlenSec, hasDLEN, err := img.DictLengthsSection()
	if err != nil || !hasDLEN {
		t.Fatalf("DictLengthsSection: has=%v err=%v", hasDLEN, err)
	}
	dlenIdx, err := typedcolumn.ParseDictLengthsIndexFull(img.Bytes[dlenSec.Offset : dlenSec.Offset+dlenSec.Length])
	if err != nil {
		t.Fatalf("ParseDictLengthsIndexFull: %v", err)
	}
	urlMeta, ok := dlenIdx.Column("utf8_url")
	if !ok || urlMeta.PayloadLen == 0 {
		t.Fatalf("expected non-empty DLEN payload for utf8_url, got ok=%v meta=%+v", ok, urlMeta)
	}

	cache := newColumnBlockCache(64 << 20)
	restoreCache := setGlobalColumnBlockCacheForTest(cache)
	defer restoreCache()

	// 1. ProjectedDictEmptyOnly: exact DictEmptyCode for present ("") and absent (-1),
	// ZERO bytes of part_dictionaries AND ZERO bytes of DLEN payloads read/verified!
	resetAllColdColumnCachesForRoot(rootDir)
	secBefore := columnAssetSectionChecksumBytes.Load()
	var gotEmpty, gotNonEmpty, gotTitleNonEmpty int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"phrase_with_empty", "title_non_empty"}, ColumnarBatchScanOptions{
		Workers:            1,
		ZeroCopyGranules:   true,
		AcceptDictCodesU32: true,
		DictRequirements: map[string]ProjectedDictRequirement{
			"phrase_with_empty": ProjectedDictEmptyOnly,
			"title_non_empty":   ProjectedDictEmptyOnly,
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		c0 := batch.Columns[0]
		c1 := batch.Columns[1]
		if !c0.HasDictEmptyCode || c0.DictEmptyCode < 0 {
			return fmt.Errorf("phrase_with_empty expected HasDictEmptyCode=true DictEmptyCode>=0, got (%v,%d)", c0.HasDictEmptyCode, c0.DictEmptyCode)
		}
		if !c1.HasDictEmptyCode || c1.DictEmptyCode != -1 {
			return fmt.Errorf("title_non_empty expected HasDictEmptyCode=true DictEmptyCode=-1, got (%v,%d)", c1.HasDictEmptyCode, c1.DictEmptyCode)
		}
		if len(c0.DictArena) != 0 || len(c0.Dict) != 0 || len(c1.DictArena) != 0 || len(c1.Dict) != 0 {
			return fmt.Errorf("EmptyOnly must not materialize full string dicts")
		}
		for r := 0; r < batch.Rows; r++ {
			code0, _ := projectedColumnDictCodeAt(&c0, r)
			if int32(code0) == c0.DictEmptyCode {
				gotEmpty++
			} else {
				gotNonEmpty++
			}
			code1, _ := projectedColumnDictCodeAt(&c1, r)
			if int32(code1) != c1.DictEmptyCode {
				gotTitleNonEmpty++
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("EmptyOnly scan: %v", err)
	}
	if gotEmpty != wantEmptyPhraseRows || gotNonEmpty != wantNonEmptyPhraseRows || gotTitleNonEmpty != nRows {
		t.Fatalf("EmptyOnly counts=(%d,%d,%d) want (%d,%d,%d)", gotEmpty, gotNonEmpty, gotTitleNonEmpty, wantEmptyPhraseRows, wantNonEmptyPhraseRows, nRows)
	}
	secDelta := columnAssetSectionChecksumBytes.Load() - secBefore
	wantEmptyCRC := int64(lc.Descriptor.Length + lc.DictLengthsIndex.Length + lc.Columns["phrase_with_empty"].Section.Length + lc.Columns["title_non_empty"].Section.Length)
	if secDelta != wantEmptyCRC {
		t.Fatalf("EmptyOnly checksum bytes=%d want %d (must exclude part_dictionaries and DLEN payloads)", secDelta, wantEmptyCRC)
	}
	if sectionCacheStateForRef(t, col, rootDir, ref, lc.DictionaryIndexHeader) ||
		sectionCacheStateForRef(t, col, rootDir, ref, lc.Columns["phrase_with_empty"].Dictionary) ||
		sectionCacheStateForRef(t, col, rootDir, ref, lc.Columns["title_non_empty"].Dictionary) {
		t.Fatalf("EmptyOnly MUST NOT verify part_dictionaries index or column dict blocks")
	}
	if !sectionCacheStateForRef(t, col, rootDir, ref, lc.DictLengthsIndex) {
		t.Fatalf("EmptyOnly must verify lc.DictLengthsIndex")
	}

	// 2. ProjectedDictLengthsOnly: exact UTF-8 RuneLens + ByteLens + EmptyCode,
	// ZERO bytes of part_dictionaries, AND columnBlockCacheKindDictLengths hit on 2nd scan!
	resetAllColdColumnCachesForRoot(rootDir)
	statsBefore := cache.Stats()
	secBefore = columnAssetSectionChecksumBytes.Load()
	var gotRuneSum, gotByteSum int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"utf8_url"}, ColumnarBatchScanOptions{
		Workers:            1,
		ZeroCopyGranules:   true,
		AcceptDictCodesU32: true,
		DictRequirements: map[string]ProjectedDictRequirement{
			"utf8_url": ProjectedDictLengthsOnly,
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		c := batch.Columns[0]
		if !c.HasDictEmptyCode || c.DictEmptyCode < 0 {
			return fmt.Errorf("utf8_url expected empty code >= 0, got (%v,%d)", c.HasDictEmptyCode, c.DictEmptyCode)
		}
		if len(c.DictRuneLens) == 0 || len(c.DictByteLens) != len(c.DictRuneLens) {
			return fmt.Errorf("utf8_url missing RuneLens/ByteLens: (%d,%d)", len(c.DictRuneLens), len(c.DictByteLens))
		}
		if len(c.DictArena) != 0 || len(c.Dict) != 0 {
			return fmt.Errorf("LengthsOnly must not materialize full string dicts")
		}
		for r := 0; r < batch.Rows; r++ {
			code, ok := projectedColumnDictCodeAt(&c, r)
			if !ok {
				return fmt.Errorf("missing dict code at row %d", r)
			}
			gotRuneSum += int64(c.DictRuneLens[code])
			gotByteSum += int64(c.DictByteLens[code])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("LengthsOnly cold scan: %v", err)
	}
	if gotRuneSum != wantTotalRuneLen || gotByteSum != wantTotalByteLen {
		t.Fatalf("LengthsOnly sums=(rune:%d,byte:%d) want (rune:%d,byte:%d)", gotRuneSum, gotByteSum, wantTotalRuneLen, wantTotalByteLen)
	}
	secDelta = columnAssetSectionChecksumBytes.Load() - secBefore
	wantLenCRC := int64(lc.Descriptor.Length + lc.DictLengthsIndex.Length + int(urlMeta.PayloadLen) + lc.Columns["utf8_url"].Section.Length)
	if secDelta != wantLenCRC {
		t.Fatalf("LengthsOnly cold checksum bytes=%d want %d (must exclude part_dictionaries)", secDelta, wantLenCRC)
	}
	if sectionCacheStateForRef(t, col, rootDir, ref, lc.DictionaryIndexHeader) ||
		sectionCacheStateForRef(t, col, rootDir, ref, lc.Columns["utf8_url"].Dictionary) {
		t.Fatalf("LengthsOnly MUST NOT verify part_dictionaries")
	}
	statsAfter1 := cache.Stats()
	if statsAfter1.DictLengthsMisses <= statsBefore.DictLengthsMisses {
		t.Fatalf("expected DictLengthsMisses to increment on cold scan: before=%+v after=%+v", statsBefore, statsAfter1)
	}

	// 2nd scan MUST hit columnBlockCacheKindDictLengths with 0 additional CRC bytes!
	secBefore2 := columnAssetSectionChecksumBytes.Load()
	var gotRuneSum2 int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"utf8_url"}, ColumnarBatchScanOptions{
		Workers:          1,
		ZeroCopyGranules: true,
		DictRequirements: map[string]ProjectedDictRequirement{
			"utf8_url": ProjectedDictLengthsOnly,
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		c := batch.Columns[0]
		for r := 0; r < batch.Rows; r++ {
			code, _ := projectedColumnDictCodeAt(&c, r)
			gotRuneSum2 += int64(c.DictRuneLens[code])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("LengthsOnly warm scan: %v", err)
	}
	if gotRuneSum2 != wantTotalRuneLen {
		t.Fatalf("warm rune sum=%d want %d", gotRuneSum2, wantTotalRuneLen)
	}
	statsAfter2 := cache.Stats()
	if statsAfter2.DictLengthsHits <= statsAfter1.DictLengthsHits {
		t.Fatalf("expected DictLengthsHits to increment on warm scan: before=%+v after=%+v", statsAfter1, statsAfter2)
	}
	if columnAssetSectionChecksumBytes.Load()-secBefore2 != 0 {
		t.Fatalf("expected 0 CRC bytes on warm LengthsOnly scan, got %d", columnAssetSectionChecksumBytes.Load()-secBefore2)
	}

	// 3. PreFilterGranule using EmptyOnly on PreFilterColumn + LengthsOnly on deferred payload column!
	resetAllColdColumnCachesForRoot(rootDir)
	var preNonEmptyCount, preRuneSum atomic.Int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"phrase_with_empty", "utf8_url"}, ColumnarBatchScanOptions{
		Workers:          1,
		ZeroCopyGranules: true,
		PreFilterColumns: []string{"phrase_with_empty"},
		PreFilterGranule: func(_ int, batch *ProjectedColumnBatch) (bool, error) {
			c := batch.Columns[0]
			if !c.HasDictEmptyCode {
				return false, fmt.Errorf("PreFilterGranule missing HasDictEmptyCode")
			}
			for r := 0; r < batch.Rows; r++ {
				code, _ := projectedColumnDictCodeAt(&c, r)
				if int32(code) != c.DictEmptyCode {
					return true, nil
				}
			}
			return false, nil
		},
		DictRequirements: map[string]ProjectedDictRequirement{
			"phrase_with_empty": ProjectedDictEmptyOnly,
			"utf8_url":          ProjectedDictLengthsOnly,
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		c0, c1 := batch.Columns[0], batch.Columns[1]
		for r := 0; r < batch.Rows; r++ {
			code0, _ := projectedColumnDictCodeAt(&c0, r)
			if int32(code0) != c0.DictEmptyCode {
				preNonEmptyCount.Add(1)
			}
			code1, _ := projectedColumnDictCodeAt(&c1, r)
			preRuneSum.Add(int64(c1.DictRuneLens[code1]))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("PreFilterGranule DLEN scan: %v", err)
	}
	if preNonEmptyCount.Load() != wantNonEmptyPhraseRows || preRuneSum.Load() != wantTotalRuneLen {
		t.Fatalf("PreFilterGranule DLEN counts=(%d,%d) want (%d,%d)", preNonEmptyCount.Load(), preRuneSum.Load(), wantNonEmptyPhraseRows, wantTotalRuneLen)
	}
	if sectionCacheStateForRef(t, col, rootDir, ref, lc.DictionaryIndexHeader) {
		t.Fatalf("PreFilterGranule DLEN scan MUST NOT verify part_dictionaries")
	}

	// 4. Promotion fallback: PopulateDictHashes=true promotes LengthsOnly to Full while STILL populating RuneLens/ByteLens/EmptyCode!
	resetAllColdColumnCachesForRoot(rootDir)
	var promoRuneSum, promoByteSum int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"utf8_url"}, ColumnarBatchScanOptions{
		Workers:            1,
		ZeroCopyGranules:   true,
		PopulateDictHashes: true,
		DictRequirements: map[string]ProjectedDictRequirement{
			"utf8_url": ProjectedDictLengthsOnly,
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		c := batch.Columns[0]
		if !c.HasDictEmptyCode || c.DictEmptyCode < 0 || len(c.DictHashes) == 0 || len(c.DictRuneLens) == 0 || len(c.DictByteLens) == 0 {
			return fmt.Errorf("promoted scan missing fields: hasEmpty=%v empty=%d hashes=%d rune=%d byte=%d",
				c.HasDictEmptyCode, c.DictEmptyCode, len(c.DictHashes), len(c.DictRuneLens), len(c.DictByteLens))
		}
		for r := 0; r < batch.Rows; r++ {
			code, _ := projectedColumnDictCodeAt(&c, r)
			promoRuneSum += int64(c.DictRuneLens[code])
			promoByteSum += int64(c.DictByteLens[code])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("promoted PopulateDictHashes scan: %v", err)
	}
	if promoRuneSum != wantTotalRuneLen || promoByteSum != wantTotalByteLen {
		t.Fatalf("promoted sums=(%d,%d) want (%d,%d)", promoRuneSum, promoByteSum, wantTotalRuneLen, wantTotalByteLen)
	}

	// 5. Corrupt DLEN index prefix MUST fail closed against lc.DictLengthsIndex.Checksum!
	restoreIdx := flipSegmentByteAt(t, rootDir, ref, lc.DictLengthsIndex.Offset+lc.DictLengthsIndex.Length-1)
	resetAllColdColumnCachesForRoot(rootDir)
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"phrase_with_empty"}, ColumnarBatchScanOptions{
		Workers:          1,
		ZeroCopyGranules: true,
		DictRequirements: map[string]ProjectedDictRequirement{
			"phrase_with_empty": ProjectedDictEmptyOnly,
		},
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	restoreIdx()
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("corrupt DLEN index err=%v want checksum failure", err)
	}

	// 6. Corrupt DLEN column payload MUST fail closed against meta.PayloadCRC32!
	urlPayloadOff := dlenSec.Offset + int(urlMeta.SectionPayloadOffset(dlenIdx.TableBytes))
	restorePayload := flipSegmentByteAt(t, rootDir, ref, urlPayloadOff+int(urlMeta.PayloadLen)/2)
	resetAllColdColumnCachesForRoot(rootDir)
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"utf8_url"}, ColumnarBatchScanOptions{
		Workers:          1,
		ZeroCopyGranules: true,
		DictRequirements: map[string]ProjectedDictRequirement{
			"utf8_url": ProjectedDictLengthsOnly,
		},
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	restorePayload()
	if err == nil || !strings.Contains(err.Error(), "crc32") {
		t.Fatalf("corrupt DLEN column payload err=%v want crc32 failure", err)
	}
}

func TestColdV4DLEN_LegacyPartWithoutDLENFallbackParity(t *testing.T) {
	// Verify that when a legacy part lacks DLEN (e.g., DisableLayoutContractV4 +
	// no part_dict_lengths), applyProjectedColumnDictLightMeta computes exact
	// DictEmptyCode, DictRuneLens, and DictByteLens from the decoded full dict.
	fields := []TypedStorageField{
		{Name: "s_utf8", Path: "s_utf8", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueString, Dictionary: true},
		{Name: "s_ascii", Path: "s_ascii", Owner: TypedStorageOwnerColumnPart, ValueType: ColumnStoreValueString, Dictionary: true},
	}
	part := &typedColumnAdapterPart{
		Columns: []typedColumnAdapterColumn{
			{
				Field:                  fields[0],
				Definition:             typedcolumn.ColumnDefinition{Name: "s_utf8", Type: typedcolumn.ColumnTypeLowCardinalityCode},
				DictionaryValuesByCode: []string{"alpha", "", "Привет", "🚀"},
				dictReq:                ProjectedDictLengthsOnly,
			},
			{
				Field:                  fields[1],
				Definition:             typedcolumn.ColumnDefinition{Name: "s_ascii", Type: typedcolumn.ColumnTypeLowCardinalityCode},
				DictionaryValuesByCode: []string{"a", "bb", "ccc"},
				dictReq:                ProjectedDictLengthsOnly,
			},
		},
	}
	// 1. UTF-8 with empty string at code 1.
	var dst0 ProjectedColumnSlice
	dict, dictBytes, dictArena, dictOffsets, allASCII, validUTF8, imm, sorted, rLens, hashes, ok := populateProjectedDictSlicesWithOptions(part.Columns[0], dst0, false, false, false, false)
	if !ok {
		t.Fatal("populateProjectedDictSlicesWithOptions(s_utf8) failed")
	}
	dst0.Dict, dst0.DictBytes, dst0.DictArena, dst0.DictOffsets = dict, dictBytes, dictArena, dictOffsets
	dst0.DictAllASCII, dst0.DictValidUTF8, dst0.DictImmutable, dst0.DictSorted = allASCII, validUTF8, imm, sorted
	dst0.DictRuneLens, dst0.DictHashes = rLens, hashes
	var rScratch, bScratch []uint32
	if !applyProjectedColumnDictLightMeta(&dst0, &part.Columns[0], &rScratch, &bScratch) {
		t.Fatal("applyProjectedColumnDictLightMeta(s_utf8) returned false")
	}
	if !dst0.HasDictEmptyCode || dst0.DictEmptyCode != 1 {
		t.Fatalf("s_utf8 empty code=(%v,%d) want (true,1)", dst0.HasDictEmptyCode, dst0.DictEmptyCode)
	}
	wantRunes0 := []uint32{5, 0, 6, 1}
	wantBytes0 := []uint32{5, 0, 12, 4}
	if !bytes.Equal(u32SliceBytes(dst0.DictRuneLens), u32SliceBytes(wantRunes0)) || !bytes.Equal(u32SliceBytes(dst0.DictByteLens), u32SliceBytes(wantBytes0)) {
		t.Fatalf("s_utf8 lens=(runes:%v,bytes:%v) want (runes:%v,bytes:%v)", dst0.DictRuneLens, dst0.DictByteLens, wantRunes0, wantBytes0)
	}

	// 2. Pure-ASCII without empty string (DictEmptyCode == -1, ByteLens aliases RuneLens).
	var dst1 ProjectedColumnSlice
	dict, dictBytes, dictArena, dictOffsets, allASCII, validUTF8, imm, sorted, rLens, hashes, ok = populateProjectedDictSlicesWithOptions(part.Columns[1], dst1, false, false, false, false)
	if !ok {
		t.Fatal("populateProjectedDictSlicesWithOptions(s_ascii) failed")
	}
	dst1.Dict, dst1.DictBytes, dst1.DictArena, dst1.DictOffsets = dict, dictBytes, dictArena, dictOffsets
	dst1.DictAllASCII, dst1.DictValidUTF8, dst1.DictImmutable, dst1.DictSorted = allASCII, validUTF8, imm, sorted
	dst1.DictRuneLens, dst1.DictHashes = rLens, hashes
	if !applyProjectedColumnDictLightMeta(&dst1, &part.Columns[1], &rScratch, &bScratch) {
		t.Fatal("applyProjectedColumnDictLightMeta(s_ascii) returned false")
	}
	if !dst1.HasDictEmptyCode || dst1.DictEmptyCode != -1 {
		t.Fatalf("s_ascii empty code=(%v,%d) want (true,-1)", dst1.HasDictEmptyCode, dst1.DictEmptyCode)
	}
	wantRunes1 := []uint32{1, 2, 3}
	if !bytes.Equal(u32SliceBytes(dst1.DictRuneLens), u32SliceBytes(wantRunes1)) || !bytes.Equal(u32SliceBytes(dst1.DictByteLens), u32SliceBytes(wantRunes1)) {
		t.Fatalf("s_ascii lens=(runes:%v,bytes:%v) want %v", dst1.DictRuneLens, dst1.DictByteLens, wantRunes1)
	}
	if &dst1.DictRuneLens[0] != &dst1.DictByteLens[0] {
		t.Fatalf("expected pure-ASCII DictByteLens to alias DictRuneLens")
	}
}

func u32SliceBytes(xs []uint32) []byte {
	out := make([]byte, len(xs)*4)
	for i, v := range xs {
		out[i*4] = byte(v)
		out[i*4+1] = byte(v >> 8)
		out[i*4+2] = byte(v >> 16)
		out[i*4+3] = byte(v >> 24)
	}
	return out
}

func TestColdV4DLEN_VerifyAndParseLegacyV3ReturnsFalse(t *testing.T) {
	// A part written with DisableLayoutContractV4=true (legacy v3) has no v4
	// DictLengthsIndex checksum in its layout contract, so
	// verifyAndParseColumnPartDictLengthsIndex must return ok=false (triggering
	// safe full-dict fallback) rather than trusting an unverified DLEN section.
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
	part, err := typedcolumn.BuildColumnPart(77, opts, typedcolumn.Batch{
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
		PerColumnDictionaryBlocks: true,
		DisableLayoutContractV4:   true,
		Dictionaries: map[string]map[string]int64{
			"tag": {"": 0, "hello": 1},
		},
		LayoutLogicalTypes: map[string]string{
			"id":  "int64",
			"tag": "string",
		},
	})
	if err != nil {
		t.Fatalf("BuildColumnPartImage(v3): %v", err)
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
		t.Fatalf("parseColumnPartLayoutChecksumsFast(v3): %v", err)
	}
	if lc.Version != typedcolumn.ColumnPartLayoutContractVersion || lc.HasDictLengths || lc.HasColumnStats {
		t.Fatalf("expected legacy v3 contract without v4 fields, got ver=%d hasDLEN=%v hasStats=%v", lc.Version, lc.HasDictLengths, lc.HasColumnStats)
	}
	rootDir := t.TempDir()
	rc := columnPhysicalAssetReadCache{rootDir: rootDir}
	ref := ColumnAssetRef{FileID: 77, Offset: 0, Length: int64(len(img.Bytes))}
	pview := columnPhysicalAssetProjectedView{raw: img.Bytes, sectionScoped: true}
	_, idx, ok, err := verifyAndParseColumnPartDictLengthsIndex(&rc, ref, pview, img, img.Bytes, lc)
	if err != nil || ok || idx != nil {
		t.Fatalf("expected (ok=false, err=nil) on legacy v3 sectionScoped view, got ok=%v idx=%v err=%v", ok, idx, err)
	}
	// Ensure clean path handling on temp root.
	_ = filepath.Clean(rootDir)
}

func TestColdV4StatsPruning_MismatchedBlockBoundariesNotFalsePruned(t *testing.T) {
	// Column a has block boundaries [0..5) and [5..10); column b has [0..6) and [6..10).
	// Row 5 (a=100, b=200) is in a.Blocks[1] and b.Blocks[0], so combining by block index
	// would falsely prune the part even though row 5 satisfies a==100 AND b==200.
	stats := typedcolumn.ColumnPartStats{
		Rows: 10,
		Int64: map[string]typedcolumn.Int64ColumnStats{
			"a": {
				Count: 10, ValueCount: 10, HasMinMax: true, Min: 1, Max: 100,
				Blocks: []typedcolumn.Int64BlockStats{
					{FirstRow: 0, RowCount: 5, ValueCount: 5, HasMinMax: true, Min: 1, Max: 5},
					{FirstRow: 5, RowCount: 5, ValueCount: 5, HasMinMax: true, Min: 100, Max: 100},
				},
			},
			"b": {
				Count: 10, ValueCount: 10, HasMinMax: true, Min: 10, Max: 200,
				Blocks: []typedcolumn.Int64BlockStats{
					{FirstRow: 0, RowCount: 6, ValueCount: 6, HasMinMax: true, Min: 200, Max: 200},
					{FirstRow: 6, RowCount: 4, ValueCount: 4, HasMinMax: true, Min: 10, Max: 20},
				},
			},
		},
	}
	fieldByName := map[string]TypedStorageField{
		"a": {Name: "a", ValueType: ColumnStoreValueInt64},
		"b": {Name: "b", ValueType: ColumnStoreValueInt64},
	}
	preds := []ColumnZonePredicate{
		{Column: "a", Op: ColumnZoneOpEq, IntVal: 100},
		{Column: "b", Op: ColumnZoneOpEq, IntVal: 200},
	}
	if !columnPartStatsMatchesNonStringZone(stats, 10, fieldByName, preds, nil, false, true, false) {
		t.Fatalf("mismatched block boundaries falsely pruned a matching part")
	}

	// Aligned blocks [0..5) and [5..10) with disjoint ranges MUST still prune!
	stats.Int64["b"] = typedcolumn.Int64ColumnStats{
		Count: 10, ValueCount: 10, HasMinMax: true, Min: 10, Max: 200,
		Blocks: []typedcolumn.Int64BlockStats{
			{FirstRow: 0, RowCount: 5, ValueCount: 5, HasMinMax: true, Min: 200, Max: 200},
			{FirstRow: 5, RowCount: 5, ValueCount: 5, HasMinMax: true, Min: 10, Max: 20},
		},
	}
	if columnPartStatsMatchesNonStringZone(stats, 10, fieldByName, preds, nil, false, true, false) {
		t.Fatalf("aligned blocks with disjoint predicate ranges should have pruned the part")
	}
}

func TestColdV4BatchPreFilter_NullableDLENPayloadRowAligned(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap view requires unix platform")
	}
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "grp_id", Path: "grp_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_tag", Path: "opt_tag", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}
	col, d, cleanup := openColdV4TestCollection(t, "v4_prewhere_nullable_dlen", cols, []ColumnSortKey{{Column: "grp_id"}}, ColumnRetainedPayloadNone)
	defer cleanup()

	// 4 granules of 8192 rows: granule 0..2 have opt_tag="", granule 3 has opt_tag="match_3" (or NULL).
	const (
		numGranules    = 4
		rowsPerGranule = 8192
		totalRows      = numGranules * rowsPerGranule
	)
	ids := make([][]byte, totalRows)
	docs := make([][]byte, totalRows)
	wantNonEmpty := int64(0)
	wantNull := int64(0)
	for g := 0; g < numGranules; g++ {
		for r := 0; r < rowsPerGranule; r++ {
			idx := g*rowsPerGranule + r
			ids[idx] = []byte(fmt.Sprintf("k%06d", idx))
			if g == 3 {
				if r%4 == 0 {
					docs[idx] = []byte(fmt.Sprintf(`{"grp_id":%d,"opt_tag":null}`, g))
					wantNull++
				} else {
					docs[idx] = []byte(fmt.Sprintf(`{"grp_id":%d,"opt_tag":"match_3"}`, g))
					wantNonEmpty++
				}
			} else {
				docs[idx] = []byte(fmt.Sprintf(`{"grp_id":%d,"opt_tag":""}`, g))
			}
		}
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	rootDir := d.ColumnAssetRootDir()
	cache := newColumnBlockCache(64 << 20)
	restoreCache := setGlobalColumnBlockCacheForTest(cache)
	defer restoreCache()
	resetAllColdColumnCachesForRoot(rootDir)

	var gotRows, gotNonEmpty, gotNull int64
	_, err := col.ScanProjectedColumnsParallel(ctx, []string{"grp_id", "opt_tag"}, ColumnarBatchScanOptions{
		Workers:          1,
		ZeroCopyGranules: false,
		DictRequirements: map[string]ProjectedDictRequirement{
			"opt_tag": ProjectedDictEmptyOnly,
		},
		PreFilterColumns: []string{"grp_id"},
		PreFilter: func(_ int, batch *ProjectedColumnBatch, keepGranules []bool) (bool, error) {
			any := false
			for g := range keepGranules {
				s := batch.GranuleRowOffsets[g]
				keep := batch.Columns[0].Int64s[s] == 3
				keepGranules[g] = keep
				if keep {
					any = true
				}
			}
			return any, nil
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		if len(batch.Columns) != 2 {
			return fmt.Errorf("unexpected columns=%d", len(batch.Columns))
		}
		tagCol := batch.Columns[1]
		if !tagCol.HasDictEmptyCode {
			return fmt.Errorf("expected HasDictEmptyCode=true on nullable DLEN column")
		}
		nCodes := len(tagCol.DictCodes)
		if nCodes == 0 {
			nCodes = len(tagCol.DictCodesU32)
		}
		if batch.Rows != rowsPerGranule || nCodes != batch.Rows {
			return fmt.Errorf("misaligned payload rows: batch.Rows=%d codes=%d want=%d", batch.Rows, nCodes, rowsPerGranule)
		}
		gotRows += int64(batch.Rows)
		for i := 0; i < batch.Rows; i++ {
			if len(tagCol.Valid) > i && !tagCol.Valid[i] {
				gotNull++
				continue
			}
			var code int32
			if len(tagCol.DictCodesU32) > i {
				code = int32(tagCol.DictCodesU32[i])
			} else {
				code = int32(tagCol.DictCodes[i])
			}
			if code != tagCol.DictEmptyCode {
				gotNonEmpty++
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("batch PREWHERE nullable DLEN scan err=%v", err)
	}
	if gotRows != rowsPerGranule || gotNonEmpty != wantNonEmpty || gotNull != wantNull {
		t.Fatalf("got rows=%d nonEmpty=%d null=%d want rows=%d nonEmpty=%d null=%d",
			gotRows, gotNonEmpty, gotNull, rowsPerGranule, wantNonEmpty, wantNull)
	}
}

func TestColdV4StatsVerificationProvenance_TopKAndWarmCacheFailClosed(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap view requires unix platform")
	}
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "score", Path: "score", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "val", Path: "val", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}
	col, d, cleanup := openColdV4TestCollection(t, "v4_stats_provenance", cols, []ColumnSortKey{{Column: "score"}}, ColumnRetainedPayloadNone)
	defer cleanup()

	for p := 0; p < 2; p++ {
		const n = 200
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			ids[i] = []byte(fmt.Sprintf("p%d_%04d", p, i))
			docs[i] = []byte(fmt.Sprintf(`{"score":%d,"val":%d}`, p*1000+i, i))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	rootDir := d.ColumnAssetRootDir()
	ref0, _, lc0 := inspectPartLayoutChecksumsAt(t, col, d, 0)
	if !lc0.HasColumnStats {
		t.Fatalf("expected v4 HasColumnStats=true")
	}

	// 1. Corrupting column_stats MUST fail closed during Top-K zone ordering
	// (populateAndOrderProjectedPartTasksByZone) BEFORE any part pruning occurs!
	restoreStats := flipSegmentByteAt(t, rootDir, ref0, lc0.ColumnStats.Offset+lc0.ColumnStats.Length/2)
	resetAllColdColumnCachesForRoot(rootDir)
	_, err := col.ScanProjectedColumnsParallel(ctx, []string{"score", "val"}, ColumnarBatchScanOptions{
		Workers:           1,
		OrderByZoneColumn: "score",
		OrderByZoneDesc:   true,
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	restoreStats()
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("Top-K zone ordering with corrupt column_stats err=%v want checksum failure", err)
	}

	// 2. Poisoning globalColumnPartHeaderCache with an unverified stats entry
	// MUST NOT be reused by QueryColumnMetadataAggregates even when part_descriptor
	// metadata is warm — it must re-verify and reparse the real stats!
	resetAllColdColumnCachesForRoot(rootDir)
	hk0, ok := columnPartHeaderCacheKeyForRef(rootDir, ref0)
	if !ok {
		t.Fatalf("expected cacheable header key")
	}
	bogusStats := typedcolumn.ColumnPartStats{
		PartID: ref0.PartID,
		Rows:   200,
		Int64: map[string]typedcolumn.Int64ColumnStats{
			"score": {Count: 200, ValueCount: 200, SumValid: true, Sum: 999999999, HasMinMax: true, Min: 0, Max: 199, HasZeroCount: true, ZeroCount: 199},
		},
	}
	bogusMeta := map[string]typedColumnAdapterInt64MetaStat{
		"score": {ValueCount: 200, SumValid: true, Sum: 999999999, HasMinMax: true, Min: 0, Max: 199, HasZeroCount: true, ZeroCount: 199},
	}
	globalColumnPartHeaderCache.putHeaderAndStats(hk0, typedcolumn.ColumnPartImage{PartID: ref0.PartID, Rows: 200}, true, bogusStats, bogusMeta)

	res, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountZero, Column: "score"},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates: %v", err)
	}
	// True score==0 count across both parts is exactly 1 (p=0, i=0), NOT 199!
	if !res.Values[0].HasValue || res.Values[0].Int64 != 1 {
		t.Fatalf("QueryColumnMetadataAggregates reused unverified cached stats: got %+v want 1", res.Values[0])
	}
}

func TestScanColumnMetaDictIndexedV2_DefensiveBounds(t *testing.T) {
	// 1. Reject column count > 65536 before preallocating index tables.
	hdr := make([]byte, 12+65537*columnMetaDictIndexedMinEntryBytes)
	binary.LittleEndian.PutUint32(hdr[0:4], columnMetaDictDenseMagic)
	binary.LittleEndian.PutUint16(hdr[4:6], columnMetaDictIndexedVersion)
	binary.LittleEndian.PutUint32(hdr[8:12], 65537)
	out := make([]columnMetaStringMinMax, 1)
	if err := scanColumnMetaDictIndexedV2(hdr, map[string]int{"c": 0}, out, nil); err == nil || !strings.Contains(err.Error(), "exceeds max") {
		t.Fatalf("expected column count max error, got %v", err)
	}

	buildSingleBlock := func(flags uint16, block []byte) []byte {
		name := "c"
		headerLen := 12 + 4 + len(name) + 32
		buf := make([]byte, headerLen+len(block))
		binary.LittleEndian.PutUint32(buf[0:4], columnMetaDictDenseMagic)
		binary.LittleEndian.PutUint16(buf[4:6], columnMetaDictIndexedVersion)
		binary.LittleEndian.PutUint32(buf[8:12], 1)
		off := 12
		binary.LittleEndian.PutUint32(buf[off:off+4], uint32(len(name)))
		off += 4
		copy(buf[off:], name)
		off += len(name)
		binary.LittleEndian.PutUint32(buf[off:off+4], 1) // entryCount
		binary.LittleEndian.PutUint16(buf[off+4:off+6], flags)
		binary.LittleEndian.PutUint16(buf[off+6:off+8], uint16(typedcolumn.CompressionNone))
		binary.LittleEndian.PutUint64(buf[off+8:off+16], uint64(headerLen))
		binary.LittleEndian.PutUint64(buf[off+16:off+24], uint64(len(block)))
		binary.LittleEndian.PutUint64(buf[off+24:off+32], uint64(len(block)))
		copy(buf[headerLen:], block)
		return buf
	}

	// 2. Reject dense entry string > 1 MiB.
	const over1MiB = columnMetaMaxDictStringBytes + 1
	denseBlock := make([]byte, 4+over1MiB)
	binary.LittleEndian.PutUint32(denseBlock[0:4], over1MiB)
	var ws columnMetaWorkerScratch
	if err := scanColumnMetaDictIndexedV2(buildSingleBlock(columnMetaDictIndexedFlagDense, denseBlock), map[string]int{"c": 0}, out, &ws); err == nil || !strings.Contains(err.Error(), "string length") {
		t.Fatalf("expected dense string length limit error, got %v", err)
	}

	// 3. Reject sparse entry string > 1 MiB.
	sparseBlock := make([]byte, 12+over1MiB)
	binary.LittleEndian.PutUint64(sparseBlock[0:8], 0)
	binary.LittleEndian.PutUint32(sparseBlock[8:12], over1MiB)
	if err := scanColumnMetaDictIndexedV2(buildSingleBlock(0, sparseBlock), map[string]int{"c": 0}, out, &ws); err == nil || !strings.Contains(err.Error(), "string length") {
		t.Fatalf("expected sparse string length limit error, got %v", err)
	}
}
