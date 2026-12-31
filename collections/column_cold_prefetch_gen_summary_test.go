package collections

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/remotecolumn"
	"treedb.dev/internal/typedcolumn"
)

func resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir string) {
	resetAllColdColumnCachesForRoot(rootDir)
	globalColumnGenerationSummaryCache.invalidateRoot(rootDir)
}

func TestCoalesceColumnAssetMadviseRanges(t *testing.T) {
	if columnAssetMadviseCoalesceGapBytes != 8<<10 {
		t.Fatalf("columnAssetMadviseCoalesceGapBytes=%d want 8KiB", columnAssetMadviseCoalesceGapBytes)
	}
	if columnLookaheadMetaPrefixBytes != 128<<10 {
		t.Fatalf("columnLookaheadMetaPrefixBytes=%d want 128KiB", columnLookaheadMetaPrefixBytes)
	}
	if columnLookaheadMetaTailBytes != 32<<10 {
		t.Fatalf("columnLookaheadMetaTailBytes=%d want 32KiB", columnLookaheadMetaTailBytes)
	}

	t.Run("CoalesceSmallGapsAndKeepNeighboringColumnsSeparate", func(t *testing.T) {
		in := []columnAssetByteRange{
			{off: 300 << 10, length: 40 << 10}, // [300K, 340K)
			{off: 10 << 10, length: 50 << 10},  // [10K, 60K)
			{off: 68 << 10, length: 32 << 10},  // [68K, 100K) gap=8K <= 8K -> merges with [10K, 60K)
			{off: 100 << 10, length: 20 << 10}, // [100K, 120K) adjacent -> merges
			{off: 132 << 10, length: 20 << 10}, // [132K, 152K) gap=12K > 8K -> stays separate (no bridging)
			{off: 20 << 10, length: 10 << 10},  // duplicate/contained -> absorbed
			{off: -5, length: 100},             // invalid -> dropped
			{off: 500, length: 0},              // empty -> dropped
		}
		got := coalesceColumnAssetMadviseRanges(
			in,
			columnAssetMadviseCoalesceGapBytes,
			columnAssetMadviseCoalesceMaxRunBytes,
			columnAssetBatchMadviseMaxBytes,
			nil,
		)
		// [10K, 120K), [132K, 152K), and [300K, 340K) -> 3 separate runs.
		if len(got) != 3 {
			t.Fatalf("got %d runs (%+v), want 3", len(got), got)
		}
		if got[0].off != 10<<10 || got[0].length != 110<<10 {
			t.Fatalf("run[0]=%+v want off=%d len=%d", got[0], 10<<10, 110<<10)
		}
		if got[1].off != 132<<10 || got[1].length != 20<<10 {
			t.Fatalf("run[1]=%+v want off=%d len=%d", got[1], 132<<10, 20<<10)
		}
		if got[2].off != 300<<10 || got[2].length != 40<<10 {
			t.Fatalf("run[2]=%+v want off=%d len=%d", got[2], 300<<10, 40<<10)
		}
	})

	t.Run("SplitLargeRunsAt2MiBAndRespectStrictBudget", func(t *testing.T) {
		in := []columnAssetByteRange{
			{off: 0, length: 5 << 20},                 // 5 MiB contiguous
			{off: (5 << 20) + 8<<10, length: 1 << 20}, // merges across 8 KiB gap -> 6 MiB + 8 KiB
		}
		got := coalesceColumnAssetMadviseRanges(
			in,
			columnAssetMadviseCoalesceGapBytes,
			columnAssetMadviseCoalesceMaxRunBytes,
			5<<20, // strict 5 MiB total cap
			nil,
		)
		if len(got) != 3 {
			t.Fatalf("got %d runs (%+v), want 3 (2 MiB + 2 MiB + 1 MiB)", len(got), got)
		}
		var total int64
		for i, r := range got {
			if r.length <= 0 || r.length > columnAssetMadviseCoalesceMaxRunBytes {
				t.Fatalf("run[%d]=%+v violates maxRun=%d", i, r, columnAssetMadviseCoalesceMaxRunBytes)
			}
			total += r.length
		}
		if total != 5<<20 {
			t.Fatalf("total advised bytes=%d want strict budget %d", total, 5<<20)
		}
	})
}

func TestColumnLookaheadPrefetchBudgetScalingAndSlidingWindow(t *testing.T) {
	t.Run("BudgetScalesWithHostAndBlockCacheMemory", func(t *testing.T) {
		// 2 GiB small host (e.g. t3a.small): tight window & <= 8 MiB in-flight.
		small := resolveColumnLookaheadPrefetchBudget(2<<30, 0, 16, 64)
		if small.windowParts != 2 || small.maxInFlightBytes != 8<<20 {
			t.Fatalf("2 GiB budget=%+v want windowParts=2 maxInFlight=8MiB", small)
		}
		// 4 GiB medium host (e.g. c6a.large): <= 4 parts & <= 16 MiB in-flight.
		med := resolveColumnLookaheadPrefetchBudget(4<<30, 0, 16, 64)
		if med.windowParts != 4 || med.maxInFlightBytes != 16<<20 {
			t.Fatalf("4 GiB budget=%+v want windowParts=4 maxInFlight=16MiB", med)
		}
		// 16 GiB host: <= 6 parts & <= 32 MiB in-flight.
		mid := resolveColumnLookaheadPrefetchBudget(16<<30, 0, 16, 64)
		if mid.windowParts != 6 || mid.maxInFlightBytes != 32<<20 {
			t.Fatalf("16 GiB budget=%+v want windowParts=6 maxInFlight=32MiB", mid)
		}
		// 192 GiB large host: <= 8 parts & <= 64 MiB in-flight.
		big := resolveColumnLookaheadPrefetchBudget(192<<30, 0, 48, 64)
		if big.windowParts != 8 || big.maxInFlightBytes != 64<<20 {
			t.Fatalf("192 GiB budget=%+v want windowParts=8 maxInFlight=64MiB", big)
		}
		// Explicit tight block-cache budget (12 MiB) caps maxInFlight to 6 MiB.
		capped := resolveColumnLookaheadPrefetchBudget(192<<30, 12<<20, 48, 64)
		if capped.maxInFlightBytes != 6<<20 {
			t.Fatalf("block-cache-capped budget=%+v want maxInFlight=6MiB", capped)
		}
	})

	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap lookahead requires unix platform")
	}

	ctx := context.Background()
	col, d, cleanup := buildColdRangeIOWideCollection(t, 6, 1024, 9)
	defer cleanup()
	rootDir := d.ColumnAssetRootDir()

	// Exercise both small-RAM (2 GiB) and large-RAM (64 GiB) tiers end-to-end.
	for _, tc := range []struct {
		name    string
		mem     int64
		workers int
	}{
		{name: "small_2GiB_1w", mem: 2 << 30, workers: 1},
		{name: "large_64GiB_4w", mem: 64 << 30, workers: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prevOverride := columnLookaheadHostMemOverride.Swap(tc.mem)
			defer columnLookaheadHostMemOverride.Store(prevOverride)

			resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)

			var mu sync.Mutex
			var madviseCount int
			var maxSingleRun int64
			fn := func(_ []byte, _ int64, length int64) {
				mu.Lock()
				madviseCount++
				if length > maxSingleRun {
					maxSingleRun = length
				}
				mu.Unlock()
			}
			columnAssetMadviseWillNeedHook.Store(&fn)
			defer columnAssetMadviseWillNeedHook.Store(nil)

			var rowSum int64
			var sumMu sync.Mutex
			stats, err := col.ScanProjectedColumnsParallel(ctx, []string{"event_time", "wide_000", "wide_003"}, ColumnarBatchScanOptions{
				Workers:          tc.workers,
				ZeroCopyGranules: true,
			}, func(_ int, batch *ProjectedColumnBatch) error {
				var local int64
				for _, v := range batch.Columns[0].Int64s {
					local += v
				}
				sumMu.Lock()
				rowSum += local
				sumMu.Unlock()
				return nil
			})
			if err != nil {
				t.Fatalf("ScanProjectedColumnsParallel: %v", err)
			}
			if stats.RowsScanned != 6*1024 || stats.PartsScanned != 6 {
				t.Fatalf("unexpected stats=%+v", stats)
			}
			if madviseCount == 0 {
				t.Fatalf("expected lookahead + coalesced MADV_WILLNEED calls > 0")
			}
			if maxSingleRun > columnAssetMadviseCoalesceMaxRunBytes {
				t.Fatalf("madvise run=%d exceeded 2 MiB coalescing cap", maxSingleRun)
			}

			// Verify cold QueryColumnMetadataAggregates fallback also works cleanly with lookahead.
			resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
			agg, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
				{Op: ColumnMetadataAggCountStar},
				{Op: ColumnMetadataAggSum, Column: "event_time"},
			})
			if err != nil {
				t.Fatalf("QueryColumnMetadataAggregates: %v", err)
			}
			if !agg.Values[0].HasValue || agg.Values[0].Int64 != 6*1024 {
				t.Fatalf("COUNT(*)=%+v want %d", agg.Values[0], 6*1024)
			}
			if !agg.Values[1].HasValue || agg.Values[1].Int64 != rowSum {
				t.Fatalf("SUM(event_time)=%+v want %d", agg.Values[1], rowSum)
			}
		})
	}

	// Verify lookahead NEVER weakens fail-closed corruption detection on a later part.
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	targetRef := view.TypedColumnPartRefs[len(view.TypedColumnPartRefs)-1].Ref
	closeView()

	rawPart, err := readColumnPhysicalAssetFromManagerIntoWithIntegrity(rootDir, targetRef, nil, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("read target part: %v", err)
	}
	img, err := typedcolumn.ParseColumnPartImage(rawPart)
	if err != nil {
		t.Fatalf("ParseColumnPartImage: %v", err)
	}
	colSec, ok := findColumnPartImageColumnSection(img, typedcolumn.ColumnPartImageSectionColumnData, "wide_000")
	if !ok || colSec.Length == 0 {
		t.Fatalf("missing wide_000 section")
	}
	restoreCorrupt := flipSegmentByteAt(t, rootDir, targetRef, colSec.Offset+colSec.Length/2)
	defer restoreCorrupt()

	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"event_time", "wide_000"}, ColumnarBatchScanOptions{
		Workers:          2,
		ZeroCopyGranules: true,
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("expected fail-closed checksum error on corrupt later part under lookahead, got err=%v", err)
	}
}

func TestColumnGenerationSummary_RoundTripAndFailClosedCorruption(t *testing.T) {
	orig := &ColumnGenerationSummary{
		ManifestGeneration:     42,
		ActiveManifestChecksum: 0xdeadbeefcafebabe,
		SchemaHash:             0x123456789abcdef0,
		ColNames:               []string{"a_metric", "b_signed", "c_huge"},
		Parts: []ColumnGenerationPartSummary{
			{
				Ref: ColumnAssetRef{
					Generation: 10,
					PartID:     2,
					FileID:     7,
					Offset:     4096,
					Length:     123456,
					Checksum:   0xaabbccdd,
				},
				Rows:             1000,
				Granules:         2,
				HasIntStats:      true,
				HasSortKeyBounds: true,
				SortKeyMin:       -500,
				SortKeyMax:       999999,
				intColIndices:    []uint32{0, 1, 2},
				intColStats: []ColumnGenerationInt64ColumnStats{
					{
						Count:        1000,
						ValueCount:   1000,
						HasMinMax:    true,
						Min:          0,
						Max:          500,
						SumValid:     true,
						Sum:          250000,
						HasZeroCount: true,
						ZeroCount:    123,
					},
					{
						Count:        1000,
						NullCount:    50,
						DefaultCount: 10,
						ValueCount:   940,
						HasMinMax:    true,
						Min:          -9999,
						Max:          8888,
						SumValid:     true,
						Sum:          -42,
						HasZeroCount: true,
						ZeroCount:    7,
					},
					{
						Count:      1000,
						ValueCount: 1000,
						HasMinMax:  true,
						Min:        math.MaxInt64 - 10,
						Max:        math.MaxInt64,
						SumValid:   false,
						HasSum128:  true,
						Sum128Lo:   0x1122334455667788,
						Sum128Hi:   17,
					},
				},
			},
			{
				Ref: ColumnAssetRef{
					Generation: 11,
					PartID:     2,
					FileID:     8,
					Offset:     0,
					Length:     65536,
					Checksum:   0x11223344,
				},
				Rows:        250,
				Granules:    1,
				HasIntStats: false,
			},
		},
	}
	orig.PartsDigest = columnGenerationSummaryPartsDigestFromSummary(orig.Parts)
	orig.buildIndexes()

	encoded, err := encodeColumnGenerationSummary(orig)
	if err != nil {
		t.Fatalf("encodeColumnGenerationSummary: %v", err)
	}
	decoded, err := decodeColumnGenerationSummary(encoded)
	if err != nil {
		t.Fatalf("decodeColumnGenerationSummary: %v", err)
	}
	if decoded.ManifestGeneration != orig.ManifestGeneration ||
		decoded.ActiveManifestChecksum != orig.ActiveManifestChecksum ||
		decoded.SchemaHash != orig.SchemaHash ||
		decoded.PartsDigest != orig.PartsDigest ||
		len(decoded.Parts) != len(orig.Parts) ||
		len(decoded.ColNames) != len(orig.ColNames) {
		t.Fatalf("header mismatch: got %+v want %+v", decoded, orig)
	}
	p0, ok := decoded.partByRef(orig.Parts[0].Ref)
	if !ok {
		t.Fatalf("missing part 0 after round-trip")
	}
	if !p0.HasSortKeyBounds || p0.SortKeyMin != -500 || p0.SortKeyMax != 999999 || p0.Granules != 2 {
		t.Fatalf("part 0 sort-key/granule mismatch: %+v", p0)
	}
	st0, ok := decoded.int64Column(p0, "a_metric")
	if !ok || st0 != orig.Parts[0].intColStats[0] {
		t.Fatalf("a_metric stats mismatch: got %+v want %+v", st0, orig.Parts[0].intColStats[0])
	}
	st1, ok := decoded.int64Column(p0, "b_signed")
	if !ok || st1 != orig.Parts[0].intColStats[1] {
		t.Fatalf("b_signed stats mismatch: got %+v want %+v", st1, orig.Parts[0].intColStats[1])
	}
	st2, ok := decoded.int64Column(p0, "c_huge")
	if !ok || st2 != orig.Parts[0].intColStats[2] {
		t.Fatalf("c_huge stats mismatch: got %+v want %+v", st2, orig.Parts[0].intColStats[2])
	}

	// Corruption cases MUST fail closed.
	t.Run("TruncatedHeader", func(t *testing.T) {
		if _, err := decodeColumnGenerationSummary(encoded[:columnGenerationSummaryHeaderBytes-1]); err == nil {
			t.Fatalf("expected error on truncated header")
		}
	})
	t.Run("BadMagic", func(t *testing.T) {
		bad := append([]byte(nil), encoded...)
		bad[0] ^= 0xff
		if _, err := decodeColumnGenerationSummary(bad); err == nil {
			t.Fatalf("expected error on bad magic")
		}
	})
	t.Run("FlippedHeaderByte", func(t *testing.T) {
		bad := append([]byte(nil), encoded...)
		bad[12] ^= 0x01
		if _, err := decodeColumnGenerationSummary(bad); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("expected header checksum error, got %v", err)
		}
	})
	t.Run("FlippedPayloadByte", func(t *testing.T) {
		bad := append([]byte(nil), encoded...)
		bad[columnGenerationSummaryHeaderBytes+len(bad[columnGenerationSummaryHeaderBytes:])/2] ^= 0x80
		if _, err := decodeColumnGenerationSummary(bad); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("expected payload checksum error, got %v", err)
		}
	})
	t.Run("TrailingBytes", func(t *testing.T) {
		bad := append(append([]byte(nil), encoded...), 0x00)
		if _, err := decodeColumnGenerationSummary(bad); err == nil {
			t.Fatalf("expected error on trailing bytes")
		}
	})
}

func TestColumnGenerationSummary_ColdMetadataAggregatesZeroPartOpens(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	cols := []ColumnStoreColumn{
		{Name: "user_id", Path: "user_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "event_time", Path: "event_time", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "adv_engine_id", Path: "adv_engine_id", ValueType: ColumnStoreValueInt16, Owner: TypedStorageOwnerColumnPart},
		{Name: "metric", Path: "metric", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "nullable_val", Path: "nullable_val", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "tenant", Path: "tenant", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}

	openCol := func() (*Collection, func()) {
		d, cleanupErr, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		mgr := NewCollectionManager(d)
		col, err := mgr.OpenCollection("gen_summary_meta")
		if err != nil {
			_ = cleanupErr()
			t.Fatalf("OpenCollection: %v", err)
		}
		return col, func() {
			resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
			_ = cleanupErr()
		}
	}

	// 1. Create collection, insert 6 batches, and compact (auto-persists gen_summary_v1.tcs).
	var wantCount, wantNZ, wantZero, wantMetricSum int64
	wantMinTime := int64(math.MaxInt64)
	wantMaxTime := int64(math.MinInt64)
	var rootDir, assetNamespace string
	{
		d, cleanupErr, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
		}
		mgr := NewCollectionManager(d)
		colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
			DocumentFormat:      DocumentFormatJSON,
			Columns:             cols,
			SortKey:             []ColumnSortKey{{Column: "user_id"}},
			RetainedPayload:     ColumnRetainedPayloadNone,
			ProfileSupport:      ColumnStoreProfileBenchmarkRelaxed,
			OmitPrimaryKeyIndex: true,
		})
		if err != nil {
			_ = cleanupErr()
			t.Fatalf("NewColumnCollectionOptions: %v", err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "gen_summary_meta", Options: colOpts}); err != nil {
			_ = cleanupErr()
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("gen_summary_meta")
		if err != nil {
			_ = cleanupErr()
			t.Fatalf("OpenCollection: %v", err)
		}
		for p := 0; p < 6; p++ {
			const n = 300
			ids := make([][]byte, n)
			docs := make([][]byte, n)
			for i := 0; i < n; i++ {
				uid := int64(p*10000 + i)
				et := int64(1_700_000_000 + p*100_000 + i*7)
				adv := int16(0)
				if i%4 == 0 {
					adv = int16((p + i) % 19)
				}
				if adv == 0 {
					wantZero++
				} else {
					wantNZ++
				}
				m := int64(p*100 - i)
				wantCount++
				wantMetricSum += m
				if et < wantMinTime {
					wantMinTime = et
				}
				if et > wantMaxTime {
					wantMaxTime = et
				}
				row := map[string]any{
					"user_id":       uid,
					"event_time":    et,
					"adv_engine_id": adv,
					"metric":        m,
					"tenant":        fmt.Sprintf("t%d", p%2),
				}
				if i%3 != 0 {
					row["nullable_val"] = int64(i)
				}
				raw, err := json.Marshal(row)
				if err != nil {
					t.Fatalf("json.Marshal: %v", err)
				}
				ids[i] = []byte(fmt.Sprintf("p%d_r%04d", p, i))
				docs[i] = raw
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch %d: %v", p, err)
			}
		}
		if _, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			TargetMergedPartRows: 450,
		}); err != nil {
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
		view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
		if err != nil {
			t.Fatalf("prepare view: %v", err)
		}
		rootDir = view.ColumnAssetRootDir
		assetNamespace = view.AssetNamespace
		closeView()

		resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
		if err := cleanupErr(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}

	// Verify gen_summary_v1.tcs was automatically persisted by ColumnStoreCompact and is compact (< 100 KB).
	summaryPath, ns, err := columnGenerationSummaryFilePath(rootDir, assetNamespace)
	if err != nil {
		t.Fatalf("columnGenerationSummaryFilePath: %v", err)
	}
	summaryInfo, err := os.Stat(summaryPath)
	if err != nil {
		t.Fatalf("expected gen_summary_v1.tcs after ColumnStoreCompact: %v", err)
	}
	if summaryInfo.Size() <= 0 || summaryInfo.Size() >= 100<<10 {
		t.Fatalf("unexpected gen_summary_v1.tcs size=%d", summaryInfo.Size())
	}

	specs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggCount, Column: "metric"},
		{Op: ColumnMetadataAggCountNonZero, Column: "adv_engine_id"},
		{Op: ColumnMetadataAggCountZero, Column: "adv_engine_id"},
		{Op: ColumnMetadataAggSum, Column: "metric"},
		{Op: ColumnMetadataAggSumAddConst, Column: "metric", Const: 10},
		{Op: ColumnMetadataAggSumSubConst, Column: "metric", Const: 5},
		{Op: ColumnMetadataAggSumMulConst, Column: "metric", Const: 3},
		{Op: ColumnMetadataAggAvg, Column: "metric"},
		{Op: ColumnMetadataAggMin, Column: "event_time"},
		{Op: ColumnMetadataAggMax, Column: "event_time"},
	}

	// 2. Reopen COLD and temporarily move ALL .tca segment files out of segments/
	// to physically prove QueryColumnMetadataAggregates performs 0 .tca opens/reads!
	col, cleanupReopen := openCol()
	defer cleanupReopen()

	hiddenDir := filepath.Join(t.TempDir(), "hidden_segments")
	if err := os.MkdirAll(hiddenDir, 0o700); err != nil {
		t.Fatalf("MkdirAll hiddenDir: %v", err)
	}
	segEntries, err := os.ReadDir(ns.SegmentDir)
	if err != nil {
		t.Fatalf("ReadDir segments: %v", err)
	}
	var movedFiles []string
	restoreSegments := func() {
		for _, name := range movedFiles {
			_ = os.Rename(filepath.Join(hiddenDir, name), filepath.Join(ns.SegmentDir, name))
		}
		movedFiles = nil
	}
	defer restoreSegments()
	for _, e := range segEntries {
		if strings.HasSuffix(e.Name(), ".tca") {
			if err := os.Rename(filepath.Join(ns.SegmentDir, e.Name()), filepath.Join(hiddenDir, e.Name())); err != nil {
				t.Fatalf("hide segment %s: %v", e.Name(), err)
			}
			movedFiles = append(movedFiles, e.Name())
		}
	}
	if len(movedFiles) == 0 {
		t.Fatalf("expected at least one .tca segment file")
	}

	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	fullBefore := columnAssetFullChecksumBytes.Load()
	secBefore := columnAssetSectionChecksumBytes.Load()

	resGen, err := col.QueryColumnMetadataAggregates(ctx, specs)
	if err != nil {
		t.Fatalf("cold QueryColumnMetadataAggregates via generation summary failed with hidden .tca files: %v", err)
	}
	if columnAssetFullChecksumBytes.Load() != fullBefore || columnAssetSectionChecksumBytes.Load() != secBefore {
		t.Fatalf("expected 0 .tca CRC bytes via generation summary")
	}
	if resGen.RowsExamined != wantCount {
		t.Fatalf("RowsExamined=%d want %d", resGen.RowsExamined, wantCount)
	}

	// Verify exact values.
	wantIntVals := map[int]int64{
		0:  wantCount,
		1:  wantCount,
		2:  wantNZ,
		3:  wantZero,
		4:  wantMetricSum,
		5:  wantMetricSum + wantCount*10,
		6:  wantMetricSum - wantCount*5,
		7:  wantMetricSum * 3,
		9:  wantMinTime,
		10: wantMaxTime,
	}
	for idx, want := range wantIntVals {
		if !resGen.Values[idx].HasValue || resGen.Values[idx].Int64 != want {
			t.Fatalf("spec[%d]=%+v want %d", idx, resGen.Values[idx], want)
		}
	}
	wantAvg := float64(wantMetricSum) / float64(wantCount)
	if !resGen.Values[8].HasValue || !resGen.Values[8].IsFloat || math.Abs(resGen.Values[8].Float64-wantAvg) > 1e-9 {
		t.Fatalf("AVG=%+v want %v", resGen.Values[8], wantAvg)
	}

	// Nullable int64 column (omits Int64ColumnStats) MUST still return ErrColumnQueryPlanUnsupported.
	if _, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{{Op: ColumnMetadataAggCountNonZero, Column: "nullable_val"}}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("nullable_val err=%v want ErrColumnQueryPlanUnsupported", err)
	}

	// 3. Restore .tca files, tamper with gen_summary_v1.tcs -> MUST fail closed!
	restoreSegments()
	origSummaryBytes, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatalf("ReadFile summary: %v", err)
	}
	tampered := append([]byte(nil), origSummaryBytes...)
	tampered[len(tampered)-1] ^= 0xff
	if err := os.WriteFile(summaryPath, tampered, 0o600); err != nil {
		t.Fatalf("WriteFile tampered summary: %v", err)
	}
	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	if _, err := col.QueryColumnMetadataAggregates(ctx, specs); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("expected fail-closed checksum error on tampered gen_summary_v1.tcs, got %v", err)
	}

	// 4. Remove gen_summary_v1.tcs (simulating legacy generation) -> MUST fall back cleanly with exact parity!
	if err := os.Remove(summaryPath); err != nil {
		t.Fatalf("Remove summary: %v", err)
	}
	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	resFallback, err := col.QueryColumnMetadataAggregates(ctx, specs)
	if err != nil {
		t.Fatalf("legacy fallback QueryColumnMetadataAggregates: %v", err)
	}
	if resFallback.RowsExamined != resGen.RowsExamined || len(resFallback.Values) != len(resGen.Values) {
		t.Fatalf("fallback/summary mismatch: fallback=%+v summary=%+v", resFallback, resGen)
	}
	for i := range resGen.Values {
		if resFallback.Values[i] != resGen.Values[i] {
			t.Fatalf("spec[%d] mismatch: fallback=%+v summary=%+v", i, resFallback.Values[i], resGen.Values[i])
		}
	}
}

func TestColumnGenerationSummary_ColdProjectedScanIntegerZonePruningZeroPrunedPartOpens(t *testing.T) {
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "user_id", Path: "user_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "event_time", Path: "event_time", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "payload", Path: "payload", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}
	col, _, cleanup := openColdV4TestCollection(t, "gen_summary_zone_prune", cols, []ColumnSortKey{{Column: "user_id"}}, ColumnRetainedPayloadNone)
	defer cleanup()

	// Insert 8 parts with strictly disjoint user_id ranges [p*10000 .. p*10000+299].
	const numParts = 8
	const rowsPerPart = 300
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			uid := int64(p*10000 + i)
			row := map[string]any{
				"user_id":    uid,
				"event_time": int64(1_700_000_000 + p*10_000 + i),
				"payload":    uid * 11,
			}
			raw, err := json.Marshal(row)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			ids[i] = []byte(fmt.Sprintf("p%d_r%04d", p, i))
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", p, err)
		}
	}

	// Build generation summary explicitly for the 8-part insert-only generation.
	built, err := col.BuildColumnGenerationSummary(ctx)
	if err != nil || !built {
		t.Fatalf("BuildColumnGenerationSummary: built=%v err=%v", built, err)
	}

	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	rootDir := view.ColumnAssetRootDir
	assetNamespace := view.AssetNamespace
	if len(view.TypedColumnPartRefs) != numParts {
		closeView()
		t.Fatalf("expected %d parts, got %d", numParts, len(view.TypedColumnPartRefs))
	}
	partRefs := make([]ColumnAssetRef, numParts)
	for i := range view.TypedColumnPartRefs {
		partRefs[i] = view.TypedColumnPartRefs[i].Ref
	}
	closeView()

	summaryPath, ns, err := columnGenerationSummaryFilePath(rootDir, assetNamespace)
	if err != nil {
		t.Fatalf("columnGenerationSummaryFilePath: %v", err)
	}

	// Target row in Part 5: user_id == 50123.
	const targetPart = 5
	const targetUID = int64(targetPart*10000 + 123)
	targetFileID := partRefs[targetPart].FileID

	// Hide every segment file that is NOT targetFileID so any attempt to open,
	// stat, or mmap a pruned part's segment would immediately fail!
	hiddenDir := filepath.Join(t.TempDir(), "hidden_pruned_segments")
	if err := os.MkdirAll(hiddenDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	var moved []string
	restoreMoved := func() {
		for _, name := range moved {
			_ = os.Rename(filepath.Join(hiddenDir, name), filepath.Join(ns.SegmentDir, name))
		}
		moved = nil
	}
	defer restoreMoved()
	seenFile := map[uint32]bool{targetFileID: true}
	for _, ref := range partRefs {
		if seenFile[ref.FileID] {
			continue
		}
		seenFile[ref.FileID] = true
		name := columnAssetSegmentFileName(ref.FileID)
		if err := os.Rename(filepath.Join(ns.SegmentDir, name), filepath.Join(hiddenDir, name)); err != nil {
			t.Fatalf("hide pruned segment %s: %v", name, err)
		}
		moved = append(moved, name)
	}

	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	var matched int64
	var gotPayload int64
	stats, err := col.ScanProjectedColumnsParallel(ctx, []string{"user_id", "event_time", "payload"}, ColumnarBatchScanOptions{
		Workers:           4,
		ZeroCopyGranules:  true,
		OrderByZoneColumn: "event_time",
		ZonePredicates: []ColumnZonePredicate{
			{Column: "user_id", Op: ColumnZoneOpEq, IntVal: targetUID},
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		for i, u := range batch.Columns[0].Int64s {
			if u == targetUID {
				matched++
				gotPayload = batch.Columns[2].Int64s[i]
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ScanProjectedColumnsParallel with gen summary failed: %v", err)
	}
	if matched != 1 || gotPayload != targetUID*11 {
		t.Fatalf("matched=%d payload=%d want matched=1 payload=%d", matched, gotPayload, targetUID*11)
	}
	if stats.PartsTotal != numParts || stats.PartsPruned != numParts-1 || stats.PartsScanned != 1 {
		t.Fatalf("unexpected stats=%+v want PartsTotal=%d PartsPruned=%d PartsScanned=1", stats, numParts, numParts-1)
	}

	// Verify 100%-pruned query (user_id == 999999999) opens 0 parts even when ALL .tca files are hidden!
	targetSegName := columnAssetSegmentFileName(targetFileID)
	if err := os.Rename(filepath.Join(ns.SegmentDir, targetSegName), filepath.Join(hiddenDir, targetSegName)); err != nil {
		t.Fatalf("hide target segment: %v", err)
	}
	moved = append(moved, targetSegName)

	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	emptyStats, err := col.ScanProjectedColumnsParallel(ctx, []string{"user_id"}, ColumnarBatchScanOptions{
		Workers:          4,
		ZeroCopyGranules: true,
		ZonePredicates: []ColumnZonePredicate{
			{Column: "user_id", Op: ColumnZoneOpEq, IntVal: 999999999},
		},
	}, func(_ int, _ *ProjectedColumnBatch) error {
		t.Fatalf("callback must not be invoked when all parts pruned")
		return nil
	})
	if err != nil {
		t.Fatalf("all-pruned ScanProjectedColumnsParallel: %v", err)
	}
	if emptyStats.PartsTotal != numParts || emptyStats.PartsPruned != numParts || emptyStats.PartsScanned != 0 {
		t.Fatalf("all-pruned stats=%+v want PartsTotal=%d PartsPruned=%d PartsScanned=0", emptyStats, numParts, numParts)
	}

	// Restore segments and verify surviving-part corruption STILL fails closed!
	restoreMoved()
	if i2MmapPoolPlatformSupportsMmap() {
		rawSurviving, err := readColumnPhysicalAssetFromManagerIntoWithIntegrity(rootDir, partRefs[targetPart], nil, ColumnAssetReadIntegrityVerify)
		if err != nil {
			t.Fatalf("read surviving part: %v", err)
		}
		imgSurviving, err := typedcolumn.ParseColumnPartImage(rawSurviving)
		if err != nil {
			t.Fatalf("ParseColumnPartImage: %v", err)
		}
		paySec, ok := findColumnPartImageColumnSection(imgSurviving, typedcolumn.ColumnPartImageSectionColumnData, "payload")
		if !ok || paySec.Length == 0 {
			t.Fatalf("missing payload section")
		}
		restoreCorrupt := flipSegmentByteAt(t, rootDir, partRefs[targetPart], paySec.Offset+paySec.Length/2)
		resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
		_, corruptErr := col.ScanProjectedColumnsParallel(ctx, []string{"user_id", "payload"}, ColumnarBatchScanOptions{
			Workers:          2,
			ZeroCopyGranules: true,
			ZonePredicates: []ColumnZonePredicate{
				{Column: "user_id", Op: ColumnZoneOpEq, IntVal: targetUID},
			},
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		restoreCorrupt()
		if corruptErr == nil || !strings.Contains(corruptErr.Error(), "checksum") {
			t.Fatalf("surviving-part corruption err=%v want checksum failure", corruptErr)
		}
	}

	// Verify tampered gen_summary_v1.tcs fails closed in ScanProjectedColumnsParallel!
	origBytes, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatalf("ReadFile summary: %v", err)
	}
	tampered := append([]byte(nil), origBytes...)
	tampered[columnGenerationSummaryHeaderBytes] ^= 0xff
	if err := os.WriteFile(summaryPath, tampered, 0o600); err != nil {
		t.Fatalf("WriteFile tampered: %v", err)
	}
	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"user_id"}, ColumnarBatchScanOptions{
		Workers:          2,
		ZeroCopyGranules: true,
		ZonePredicates: []ColumnZonePredicate{
			{Column: "user_id", Op: ColumnZoneOpEq, IntVal: targetUID},
		},
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("tampered summary in ScanProjectedColumnsParallel err=%v want checksum failure", err)
	}

	// Restore valid summary; verify ReadIntegrityVerify bypasses summary and checks all parts cleanly.
	if err := os.WriteFile(summaryPath, origBytes, 0o600); err != nil {
		t.Fatalf("restore summary: %v", err)
	}
	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	var verifyMatched int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"user_id"}, ColumnarBatchScanOptions{
		Workers:       2,
		ReadIntegrity: ColumnAssetReadIntegrityVerify,
		ZonePredicates: []ColumnZonePredicate{
			{Column: "user_id", Op: ColumnZoneOpEq, IntVal: targetUID},
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		for _, u := range batch.Columns[0].Int64s {
			if u == targetUID {
				verifyMatched++
			}
		}
		return nil
	})
	if err != nil || verifyMatched != 1 {
		t.Fatalf("Verify mode scan: matched=%d err=%v", verifyMatched, err)
	}
}

func TestColumnGenerationSummary_MutationsRLSLegacyFallbackParity(t *testing.T) {
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "user_id", Path: "user_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "val", Path: "val", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "tenant", Path: "tenant", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	col, d, cleanup := openColdV4TestCollection(t, "gen_summary_mut_rls", cols, nil, ColumnRetainedPayloadNonColumn)
	defer cleanup()

	// Insert 3 parts (tenant "a" in parts 0,2; tenant "b" in part 1).
	for p := 0; p < 3; p++ {
		const n = 100
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		tenant := "a"
		if p == 1 {
			tenant = "b"
		}
		for i := 0; i < n; i++ {
			uid := int64(p*1000 + i)
			raw, err := json.Marshal(map[string]any{
				"user_id": uid,
				"val":     int64(p*10 + 1),
				"tenant":  tenant,
			})
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			ids[i] = []byte(fmt.Sprintf("p%d_r%03d", p, i))
			docs[i] = raw
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", p, err)
		}
	}
	built, err := col.BuildColumnGenerationSummary(ctx)
	if err != nil || !built {
		t.Fatalf("BuildColumnGenerationSummary: built=%v err=%v", built, err)
	}

	// 1. RLS enabled: QueryColumnMetadataAggregates MUST enforce RLS (NOT bypass via global summary)!
	col.SetRLSPolicy(RLSPolicy{
		Enabled:     true,
		TenantField: "tenant",
	})
	ctxTenantA := WithPrincipal(ctx, Principal{TenantID: "a"})
	resA, err := col.QueryColumnMetadataAggregates(ctxTenantA, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "val"},
	})
	if err != nil {
		t.Fatalf("RLS QueryColumnMetadataAggregates tenant a: %v", err)
	}
	// Part 0: 100 rows * val=1 = 100; Part 2: 100 rows * val=21 = 2100 -> count=200, sum=2200.
	if !resA.Values[0].HasValue || resA.Values[0].Int64 != 200 || !resA.Values[1].HasValue || resA.Values[1].Int64 != 2200 {
		t.Fatalf("RLS tenant a got %+v want count=200 sum=2200", resA.Values)
	}

	// ScanProjectedColumnsParallel with EnforceRLS must also return only tenant a rows!
	var rlsRows atomic.Int64
	_, err = col.ScanProjectedColumnsParallel(ctxTenantA, []string{"user_id"}, ColumnarBatchScanOptions{
		Workers:          2,
		ZeroCopyGranules: true,
		EnforceRLS:       true,
		ZonePredicates: []ColumnZonePredicate{
			{Column: "user_id", Op: ColumnZoneOpGte, IntVal: 0},
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		if batch.Visible == nil {
			rlsRows.Add(int64(batch.Rows))
		} else {
			var local int64
			for _, v := range batch.Visible {
				if v {
					local++
				}
			}
			rlsRows.Add(local)
		}
		return nil
	})
	if err != nil || rlsRows.Load() != 200 {
		t.Fatalf("RLS projected scan rows=%d err=%v want 200", rlsRows.Load(), err)
	}

	// Clear RLS, then delete a row (creating a mutation part).
	col.SetRLSPolicy(RLSPolicy{})
	if err := col.Delete([]byte("p0_r000")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())

	// After Delete, QueryColumnMetadataAggregates MUST return ErrColumnQueryPlanUnsupported!
	if _, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{{Op: ColumnMetadataAggCountStar}}); !errors.Is(err, ErrColumnQueryPlanUnsupported) {
		t.Fatalf("after Delete, QueryColumnMetadataAggregates err=%v want ErrColumnQueryPlanUnsupported", err)
	}
	// ScanProjectedColumnsParallel MUST fall back cleanly and return exact 299 visible rows!
	var postDelRows int64
	var postDelMu sync.Mutex
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"user_id"}, ColumnarBatchScanOptions{
		Workers: 2,
		ZonePredicates: []ColumnZonePredicate{
			{Column: "user_id", Op: ColumnZoneOpGte, IntVal: 0},
		},
	}, func(_ int, batch *ProjectedColumnBatch) error {
		var local int64
		if batch.Visible == nil {
			local = int64(batch.Rows)
		} else {
			for _, v := range batch.Visible {
				if v {
					local++
				}
			}
		}
		postDelMu.Lock()
		postDelRows += local
		postDelMu.Unlock()
		return nil
	})
	if err != nil || postDelRows != 299 {
		t.Fatalf("post-delete projected scan rows=%d err=%v want 299", postDelRows, err)
	}
}

func TestColumnGenerationSummary_EncryptedRootProtectsSidecar(t *testing.T) {
	ctx := context.Background()
	cols := []ColumnStoreColumn{
		{Name: "secret_account_id", Path: "secret_account_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "secret_balance_cents", Path: "secret_balance_cents", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}
	col, d, cleanup := openColdV4TestCollection(t, "gen_summary_encrypted", cols, []ColumnSortKey{{Column: "secret_account_id"}}, ColumnRetainedPayloadNone)
	defer cleanup()

	rootDir := d.ColumnAssetRootDir()
	fc := testTCAFrameCipher(t, 1, 0x42)
	RegisterColumnAssetCipher(rootDir, fc)
	defer UnregisterColumnAssetCipher(rootDir)

	ids := [][]byte{[]byte("r1"), []byte("r2")}
	docs := [][]byte{
		[]byte(`{"secret_account_id":1001,"secret_balance_cents":987654321}`),
		[]byte(`{"secret_account_id":1002,"secret_balance_cents":123456789}`),
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	built, err := col.BuildColumnGenerationSummary(ctx)
	if err != nil || !built {
		t.Fatalf("BuildColumnGenerationSummary: built=%v err=%v", built, err)
	}

	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	nsName := view.AssetNamespace
	closeView()

	summaryPath, ns, err := columnGenerationSummaryFilePath(rootDir, nsName)
	if err != nil {
		t.Fatalf("columnGenerationSummaryFilePath: %v", err)
	}
	onDisk, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatalf("ReadFile summary: %v", err)
	}
	if !hasColumnGenerationSummaryEncryptedMagic(onDisk) {
		t.Fatalf("encrypted root summary must carry TCGE\\x01 envelope, got prefix=%q", onDisk[:min(len(onDisk), 8)])
	}
	if bytes.Contains(onDisk, []byte("secret_account_id")) || bytes.Contains(onDisk, []byte("secret_balance_cents")) || bytes.Contains(onDisk, []byte("TCGS")) {
		t.Fatalf("encrypted summary leaked plaintext column names or TCGS magic on disk")
	}

	// Hide .tca files to prove cold QueryColumnMetadataAggregates uses encrypted summary with 0 .tca opens.
	hiddenDir := filepath.Join(t.TempDir(), "hidden_enc_segs")
	if err := os.MkdirAll(hiddenDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	entries, err := os.ReadDir(ns.SegmentDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	var moved []string
	restore := func() {
		for _, name := range moved {
			_ = os.Rename(filepath.Join(hiddenDir, name), filepath.Join(ns.SegmentDir, name))
		}
		moved = nil
	}
	defer restore()
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tca") {
			if err := os.Rename(filepath.Join(ns.SegmentDir, e.Name()), filepath.Join(hiddenDir, e.Name())); err != nil {
				t.Fatalf("hide %s: %v", e.Name(), err)
			}
			moved = append(moved, e.Name())
		}
	}

	specs := []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggSum, Column: "secret_balance_cents"},
		{Op: ColumnMetadataAggMin, Column: "secret_account_id"},
		{Op: ColumnMetadataAggMax, Column: "secret_account_id"},
	}
	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	res, err := col.QueryColumnMetadataAggregates(ctx, specs)
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates with encrypted summary: %v", err)
	}
	if res.Values[0].Int64 != 2 || res.Values[1].Int64 != 1111111110 || res.Values[2].Int64 != 1001 || res.Values[3].Int64 != 1002 {
		t.Fatalf("unexpected encrypted summary agg values: %+v", res.Values)
	}

	// Unregister cipher -> MUST fail closed with crypto.ErrMissingKeyRing (never serve cached or plaintext!).
	UnregisterColumnAssetCipher(rootDir)
	if _, err := col.QueryColumnMetadataAggregates(ctx, specs); !errors.Is(err, crypto.ErrMissingKeyRing) {
		t.Fatalf("missing key err=%v want ErrMissingKeyRing", err)
	}

	// Wrong cipher key -> MUST fail closed!
	wrongFC := testTCAFrameCipher(t, 2, 0x99)
	RegisterColumnAssetCipher(rootDir, wrongFC)
	if _, err := col.QueryColumnMetadataAggregates(ctx, specs); err == nil {
		t.Fatalf("wrong key must fail closed")
	}
	// Pop wrongFC before re-registering fc so the single deferred unregister leaves
	// explicitColumnAssetCiphers empty after this test finishes.
	UnregisterColumnAssetCipher(rootDir)

	// Correct key with tampered ciphertext (even byte 0 of envelope!) -> MUST fail closed!
	RegisterColumnAssetCipher(rootDir, fc)
	tampered := append([]byte(nil), onDisk...)
	tampered[0] ^= 0xff
	if err := os.WriteFile(summaryPath, tampered, 0o600); err != nil {
		t.Fatalf("write tampered: %v", err)
	}
	resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
	if _, err := col.QueryColumnMetadataAggregates(ctx, specs); err == nil {
		t.Fatalf("tampered encrypted summary byte 0 must fail closed")
	}
}

func TestColumnGenerationSummary_HardeningRegressions(t *testing.T) {
	ctx := context.Background()

	t.Run("OversizedSidecarRejectedBeforeDecode", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), columnGenerationSummaryFileName)
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatalf("OpenFile: %v", err)
		}
		if err := f.Truncate(columnGenerationSummaryMaxFileBytes + 1); err != nil {
			_ = f.Close()
			t.Fatalf("Truncate: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if _, _, err := statColumnGenerationSummaryFile(path); err == nil || !strings.Contains(err.Error(), "exceeds max") {
			t.Fatalf("statColumnGenerationSummaryFile oversized err=%v want exceeds max", err)
		}
		if _, err := readColumnGenerationSummaryFileBounded(path); err == nil || !strings.Contains(err.Error(), "exceeds max") {
			t.Fatalf("readColumnGenerationSummaryFileBounded oversized err=%v want exceeds max", err)
		}
	})

	t.Run("NonFirstRemoteSegmentBypassesLocalSidecar", func(t *testing.T) {
		cols := []ColumnStoreColumn{
			{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		}
		col, d, cleanup := openColdV4TestCollection(t, "gen_summary_nonfirst_remote", cols, nil, ColumnRetainedPayloadNone)
		defer cleanup()

		// Insert 2 parts into 2 distinct segments (or ensure second part has its own segment check).
		for p := 0; p < 2; p++ {
			ids := [][]byte{[]byte(fmt.Sprintf("p%d_0", p))}
			docs := [][]byte{[]byte(fmt.Sprintf(`{"k":%d}`, p+10))}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch %d: %v", p, err)
			}
		}
		if built, err := col.BuildColumnGenerationSummary(ctx); err != nil || !built {
			t.Fatalf("BuildColumnGenerationSummary: built=%v err=%v", built, err)
		}

		view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
		if err != nil {
			t.Fatalf("prepare view: %v", err)
		}
		defer closeView()
		if len(view.TypedColumnPartRefs) < 2 {
			t.Fatalf("expected >=2 parts, got %d", len(view.TypedColumnPartRefs))
		}
		// Force a distinct second FileID on a copy of the view to simulate multi-segment remote backing on non-first ref.
		testView := view
		testView.TypedColumnPartRefs = append([]columnManifestAssetRefForScan(nil), view.TypedColumnPartRefs...)
		nonFirstFileID := view.TypedColumnPartRefs[0].Ref.FileID + 77
		testView.TypedColumnPartRefs[1].Ref.FileID = nonFirstFileID

		_, ns, err := columnGenerationSummaryFilePath(d.ColumnAssetRootDir(), view.AssetNamespace)
		if err != nil {
			t.Fatalf("columnGenerationSummaryFilePath: %v", err)
		}
		nonFirstSegPath := filepath.Join(ns.SegmentDir, columnAssetSegmentFileName(nonFirstFileID))
		unreg := remotecolumn.Register(nonFirstSegPath, 4096, bytes.NewReader(make([]byte, 4096)), nil)
		defer unreg()

		resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
		summary, ok, err := loadColumnGenerationSummaryForView(testView)
		if err != nil || ok || summary != nil {
			t.Fatalf("expected remote non-first segment to bypass local sidecar, got summary=%v ok=%v err=%v", summary, ok, err)
		}
	})

	t.Run("ReadOnlyHandleRejectsSummaryBuild", func(t *testing.T) {
		dir := t.TempDir()
		cols := []ColumnStoreColumn{
			{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		}
		var summaryPath string
		{
			d, cleanupErr, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			mgr := NewCollectionManager(d)
			colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
				DocumentFormat:      DocumentFormatJSON,
				Columns:             cols,
				RetainedPayload:     ColumnRetainedPayloadNone,
				ProfileSupport:      ColumnStoreProfileBenchmarkRelaxed,
				OmitPrimaryKeyIndex: true,
			})
			if err != nil {
				_ = cleanupErr()
				t.Fatalf("NewColumnCollectionOptions: %v", err)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "ro_gen_sum", Options: colOpts}); err != nil {
				_ = cleanupErr()
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("ro_gen_sum")
			if err != nil {
				_ = cleanupErr()
				t.Fatalf("OpenCollection: %v", err)
			}
			if _, err := col.InsertBatch([][]byte{[]byte("r1")}, [][]byte{[]byte(`{"k":7}`)}); err != nil {
				_ = cleanupErr()
				t.Fatalf("InsertBatch: %v", err)
			}
			view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
			if err != nil {
				_ = cleanupErr()
				t.Fatalf("prepare view: %v", err)
			}
			summaryPath, _, err = columnGenerationSummaryFilePath(view.ColumnAssetRootDir, view.AssetNamespace)
			closeView()
			if err != nil {
				_ = cleanupErr()
				t.Fatalf("summaryPath: %v", err)
			}
			if err := cleanupErr(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}

		roDB, roCleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir, ReadOnly: true})
		if err != nil {
			t.Fatalf("Open ReadOnly: %v", err)
		}
		defer func() { _ = roCleanup() }()
		roMgr := NewCollectionManager(roDB)
		roCol, err := roMgr.OpenCollection("ro_gen_sum")
		if err != nil {
			t.Fatalf("OpenCollection ReadOnly: %v", err)
		}
		if built, err := roCol.BuildColumnGenerationSummary(ctx); !errors.Is(err, backenddb.ErrReadOnly) || built {
			t.Fatalf("BuildColumnGenerationSummary on read-only DB: built=%v err=%v want ErrReadOnly", built, err)
		}
		if _, statErr := os.Stat(summaryPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("read-only BuildColumnGenerationSummary must not create sidecar, stat err=%v", statErr)
		}
	})

	t.Run("OlderBuildDoesNotOverwriteNewerSummary", func(t *testing.T) {
		cols := []ColumnStoreColumn{
			{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		}
		col, d, cleanup := openColdV4TestCollection(t, "gen_summary_stale_race", cols, nil, ColumnRetainedPayloadNone)
		defer cleanup()

		if _, err := col.InsertBatch([][]byte{[]byte("r1")}, [][]byte{[]byte(`{"k":10}`)}); err != nil {
			t.Fatalf("InsertBatch gen1: %v", err)
		}

		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		hook := func() {
			once.Do(func() {
				close(entered)
				<-release
			})
		}
		columnGenSummaryBeforePublishHook.Store(&hook)
		defer columnGenSummaryBeforePublishHook.Store(nil)

		olderDone := make(chan struct {
			built bool
			err   error
		}, 1)
		go func() {
			b, err := col.BuildColumnGenerationSummary(ctx)
			olderDone <- struct {
				built bool
				err   error
			}{built: b, err: err}
		}()

		<-entered
		// Remove hook so the newer generation build runs unblocked.
		columnGenSummaryBeforePublishHook.Store(nil)

		// Advance generation and build the newer summary through a SECOND distinct
		// Collection handle on the same DB so col1's cached currentMeta() stays stale!
		mgr2 := NewCollectionManager(d)
		col2, err := mgr2.OpenCollection("gen_summary_stale_race")
		if err != nil {
			close(release)
			t.Fatalf("OpenCollection second handle: %v", err)
		}
		if _, err := col2.InsertBatch([][]byte{[]byte("r2")}, [][]byte{[]byte(`{"k":20}`)}); err != nil {
			close(release)
			t.Fatalf("InsertBatch gen2 via col2: %v", err)
		}
		if built, err := col2.BuildColumnGenerationSummary(ctx); err != nil || !built {
			close(release)
			t.Fatalf("newer BuildColumnGenerationSummary via col2: built=%v err=%v", built, err)
		}

		// Resume the older build on col1: it MUST detect it was superseded across
		// handles and return (false, nil) without overwriting!
		close(release)
		res := <-olderDone
		if res.err != nil || res.built {
			t.Fatalf("older build on col1 should abort cleanly as (false, nil), got built=%v err=%v", res.built, res.err)
		}

		// Verify the sidecar on disk STILL matches the newer generation (2 parts)!
		resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
		view, closeView, err := col2.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
		if err != nil {
			t.Fatalf("prepare view: %v", err)
		}
		defer closeView()
		summary, ok, err := loadColumnGenerationSummaryForView(view)
		if err != nil || !ok || summary == nil || len(summary.Parts) != 2 {
			t.Fatalf("newer summary must remain intact on disk: summary=%v ok=%v err=%v", summary, ok, err)
		}
	})

	t.Run("LookaheadBudgetReservationsSynchronizedRaceFree", func(t *testing.T) {
		refs := make([]ColumnAssetRef, 32)
		for i := range refs {
			refs[i] = ColumnAssetRef{Generation: uint64(i + 1), PartID: 2, FileID: uint32(i + 1), Length: 1 << 20}
		}
		p := newColumnPartLookaheadPrefetcher(refs, 8, nil, false, false, "", false)
		if p == nil {
			t.Fatalf("expected non-nil prefetcher")
		}
		var wg sync.WaitGroup
		for slot := 0; slot < len(refs); slot++ {
			s := slot
			wg.Add(2)
			go func() {
				defer wg.Done()
				granted := p.reserveBytes(s, 2<<20)
				if granted > 0 {
					if cur := p.currentInFlightBytes(); cur > p.budget.maxInFlightBytes || cur < 0 {
						t.Errorf("inFlightBytes=%d out of [0, %d]", cur, p.budget.maxInFlightBytes)
					}
					p.unreserveUnused(s, granted/3)
				}
			}()
			go func() {
				defer wg.Done()
				p.releasePart(s)
			}()
		}
		wg.Wait()
		if got := p.currentInFlightBytes(); got != 0 {
			t.Fatalf("inFlightBytes after all parts released = %d, want 0", got)
		}
		// Late reservation after release MUST return 0!
		if got := p.reserveBytes(0, 1<<20); got != 0 {
			t.Fatalf("late reservation after release returned %d, want 0", got)
		}
	})

	t.Run("CompactWithPositiveMutationLockTimeoutRefreshesSummary", func(t *testing.T) {
		dir := t.TempDir()
		cols := []ColumnStoreColumn{
			{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		}
		openCol := func() (*Collection, func() error) {
			d, cleanupErr, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
			if err != nil {
				t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
			}
			mgr := NewCollectionManager(d)
			col, err := mgr.OpenCollection("timeout_compact_summary")
			if err != nil {
				_ = cleanupErr()
				t.Fatalf("OpenCollection: %v", err)
			}
			return col, cleanupErr
		}

		// Create collection and insert 4 batches.
		var wantCount, wantSum int64
		var rootDir, assetNamespace string
		{
			d, cleanupErr, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
			if err != nil {
				t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
			}
			mgr := NewCollectionManager(d)
			colOpts, err := NewColumnCollectionOptions(EnginePresetConfig{
				DocumentFormat:      DocumentFormatJSON,
				Columns:             cols,
				SortKey:             []ColumnSortKey{{Column: "k"}},
				RetainedPayload:     ColumnRetainedPayloadNone,
				ProfileSupport:      ColumnStoreProfileBenchmarkRelaxed,
				OmitPrimaryKeyIndex: true,
			})
			if err != nil {
				_ = cleanupErr()
				t.Fatalf("NewColumnCollectionOptions: %v", err)
			}
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "timeout_compact_summary", Options: colOpts}); err != nil {
				_ = cleanupErr()
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("timeout_compact_summary")
			if err != nil {
				_ = cleanupErr()
				t.Fatalf("OpenCollection: %v", err)
			}
			for b := 0; b < 4; b++ {
				const n = 100
				ids := make([][]byte, n)
				docs := make([][]byte, n)
				for i := 0; i < n; i++ {
					v := int64(b*100 + i + 1)
					wantCount++
					wantSum += v
					ids[i] = []byte(fmt.Sprintf("b%d_r%03d", b, i))
					docs[i] = []byte(fmt.Sprintf(`{"k":%d}`, v))
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					_ = cleanupErr()
					t.Fatalf("InsertBatch %d: %v", b, err)
				}
			}

			// Compact with a POSITIVE mutationLockTimeout (exercises lockMutationWithOptionalTimeout).
			if _, err := col.columnStoreCompactWithLockTimeout(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				TargetMergedPartRows: 200,
			}, 5*time.Second); err != nil {
				_ = cleanupErr()
				t.Fatalf("columnStoreCompactWithLockTimeout(1): %v", err)
			}
			view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
			if err != nil {
				_ = cleanupErr()
				t.Fatalf("prepare view: %v", err)
			}
			rootDir = view.ColumnAssetRootDir
			assetNamespace = view.AssetNamespace
			closeView()

			resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
			if err := cleanupErr(); err != nil {
				t.Fatalf("close 1: %v", err)
			}
		}

		summaryPath, ns, err := columnGenerationSummaryFilePath(rootDir, assetNamespace)
		if err != nil {
			t.Fatalf("columnGenerationSummaryFilePath: %v", err)
		}
		if _, err := os.Stat(summaryPath); err != nil {
			t.Fatalf("expected gen_summary_v1.tcs after columnStoreCompactWithLockTimeout: %v", err)
		}

		verifyColdZeroPartOpens := func(expCount, expSum, expMin, expMax int64) {
			t.Helper()
			col, cleanup := openCol()
			defer func() { _ = cleanup() }()

			hiddenDir := filepath.Join(t.TempDir(), "hidden_segments")
			if err := os.MkdirAll(hiddenDir, 0o700); err != nil {
				t.Fatalf("MkdirAll hiddenDir: %v", err)
			}
			segEntries, err := os.ReadDir(ns.SegmentDir)
			if err != nil {
				t.Fatalf("ReadDir segments: %v", err)
			}
			var moved []string
			defer func() {
				for _, name := range moved {
					_ = os.Rename(filepath.Join(hiddenDir, name), filepath.Join(ns.SegmentDir, name))
				}
			}()
			for _, e := range segEntries {
				if strings.HasSuffix(e.Name(), ".tca") {
					if err := os.Rename(filepath.Join(ns.SegmentDir, e.Name()), filepath.Join(hiddenDir, e.Name())); err != nil {
						t.Fatalf("hide %s: %v", e.Name(), err)
					}
					moved = append(moved, e.Name())
				}
			}
			if len(moved) == 0 {
				t.Fatalf("expected at least one .tca file")
			}

			resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
			fullBefore := columnAssetFullChecksumBytes.Load()
			secBefore := columnAssetSectionChecksumBytes.Load()

			specs := []ColumnMetadataAggSpec{
				{Op: ColumnMetadataAggCountStar},
				{Op: ColumnMetadataAggSum, Column: "k"},
				{Op: ColumnMetadataAggMin, Column: "k"},
				{Op: ColumnMetadataAggMax, Column: "k"},
			}
			res, err := col.QueryColumnMetadataAggregates(ctx, specs)
			if err != nil {
				t.Fatalf("cold QueryColumnMetadataAggregates failed with hidden .tca files: %v", err)
			}
			if columnAssetFullChecksumBytes.Load() != fullBefore || columnAssetSectionChecksumBytes.Load() != secBefore {
				t.Fatalf("expected 0 .tca CRC bytes via generation summary")
			}
			if res.RowsExamined != expCount ||
				!res.Values[0].HasValue || res.Values[0].Int64 != expCount ||
				!res.Values[1].HasValue || res.Values[1].Int64 != expSum ||
				!res.Values[2].HasValue || res.Values[2].Int64 != expMin ||
				!res.Values[3].HasValue || res.Values[3].Int64 != expMax {
				t.Fatalf("unexpected agg results: rows=%d vals=%+v, want %d/%d/%d/%d",
					res.RowsExamined, res.Values, expCount, expSum, expMin, expMax)
			}
		}

		// Generation 1 must be answered cold with 0 .tca opens.
		verifyColdZeroPartOpens(wantCount, wantSum, 1, 400)

		// Append 2 more batches and compact again with a positive mutationLockTimeout;
		// gen_summary_v1.tcs must automatically refresh to the newer generation!
		{
			col, cleanup := openCol()
			for b := 4; b < 6; b++ {
				const n = 100
				ids := make([][]byte, n)
				docs := make([][]byte, n)
				for i := 0; i < n; i++ {
					v := int64(b*100 + i + 1)
					wantCount++
					wantSum += v
					ids[i] = []byte(fmt.Sprintf("b%d_r%03d", b, i))
					docs[i] = []byte(fmt.Sprintf(`{"k":%d}`, v))
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					_ = cleanup()
					t.Fatalf("InsertBatch %d: %v", b, err)
				}
			}
			if _, err := col.columnStoreCompactWithLockTimeout(ctx, ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				TargetMergedPartRows: 250,
			}, 5*time.Second); err != nil {
				_ = cleanup()
				t.Fatalf("columnStoreCompactWithLockTimeout(2): %v", err)
			}
			resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
			if err := cleanup(); err != nil {
				t.Fatalf("close 2: %v", err)
			}
		}

		// Generation 2 must also be answered cold with 0 .tca opens and updated stats.
		verifyColdZeroPartOpens(wantCount, wantSum, 1, 600)
	})

	t.Run("SameSizeSameMtimeReplacementInvalidatesCache", func(t *testing.T) {
		cols := []ColumnStoreColumn{
			{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		}
		col, _, cleanup := openColdV4TestCollection(t, "gen_summary_same_mtime", cols, nil, ColumnRetainedPayloadNone)
		defer cleanup()

		if _, err := col.InsertBatch([][]byte{[]byte("r1")}, [][]byte{[]byte(`{"k":42}`)}); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if built, err := col.BuildColumnGenerationSummary(ctx); err != nil || !built {
			t.Fatalf("BuildColumnGenerationSummary: built=%v err=%v", built, err)
		}
		view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
		if err != nil {
			t.Fatalf("prepare view: %v", err)
		}
		defer closeView()

		// Warm the in-memory summary cache.
		if summary, ok, err := loadColumnGenerationSummaryForView(view); err != nil || !ok || summary == nil {
			t.Fatalf("initial loadColumnGenerationSummaryForView: summary=%v ok=%v err=%v", summary, ok, err)
		}

		summaryPath, ns, err := columnGenerationSummaryFilePath(view.ColumnAssetRootDir, view.AssetNamespace)
		if err != nil {
			t.Fatalf("columnGenerationSummaryFilePath: %v", err)
		}
		origInfo, err := os.Stat(summaryPath)
		if err != nil {
			t.Fatalf("Stat orig: %v", err)
		}
		origBytes, err := os.ReadFile(summaryPath)
		if err != nil {
			t.Fatalf("ReadFile orig: %v", err)
		}

		// Atomically replace with a corrupted file of the EXACT SAME SIZE and EXACT SAME MTIME!
		badBytes := append([]byte(nil), origBytes...)
		badBytes[len(badBytes)-1] ^= 0xff
		tmpBad := filepath.Join(ns.TempDir, "same_size_same_mtime_bad.tcs")
		if err := os.WriteFile(tmpBad, badBytes, 0o600); err != nil {
			t.Fatalf("WriteFile bad: %v", err)
		}
		origMtime := origInfo.ModTime()
		if err := os.Chtimes(tmpBad, origMtime, origMtime); err != nil {
			t.Fatalf("Chtimes bad: %v", err)
		}
		if err := os.Rename(tmpBad, summaryPath); err != nil {
			t.Fatalf("Rename bad: %v", err)
		}

		// Without clearing cache, the next load MUST detect the inode/ctime change
		// and fail closed on the corrupted bytes instead of returning a cached hit!
		if _, _, err := loadColumnGenerationSummaryForView(view); err == nil {
			t.Fatalf("expected corruption error after same-size same-mtime replacement, got nil")
		}
	})

	t.Run("SummaryCacheBoundedByDecodedMemory", func(t *testing.T) {
		makeSummary := func(numParts int) *ColumnGenerationSummary {
			parts := make([]ColumnGenerationPartSummary, numParts)
			for i := range parts {
				parts[i] = ColumnGenerationPartSummary{
					Ref:           ColumnAssetRef{Generation: 1, PartID: uint64(i + 1), FileID: 1, Offset: int64(i * 100), Length: 100, Checksum: uint32(i + 1)},
					Rows:          10,
					HasIntStats:   true,
					intColIndices: []uint32{0, 1},
					intColStats:   []ColumnGenerationInt64ColumnStats{{Count: 10, ValueCount: 10}, {Count: 10, ValueCount: 10}},
				}
			}
			s := &ColumnGenerationSummary{
				ManifestGeneration: 1,
				ColNames:           []string{"a", "b"},
				Parts:              parts,
			}
			s.buildIndexes()
			return s
		}

		small := makeSummary(2)
		smallBytes := estimateColumnGenerationSummaryBytes(small)
		cache := &columnGenerationSummaryCache{
			maxEntries: 64,
			maxBytes:   smallBytes*2 + smallBytes/2, // fits at most 2 small entries
		}

		stamp := func(ino uint64) columnGenerationSummaryFileStamp {
			return columnGenerationSummaryFileStamp{dev: 1, ino: ino, size: 128, modTimeNano: 1, changeTimeNano: 1, valid: true}
		}
		k1 := columnGenerationSummaryCacheKey{cleanRootDir: "/r", namespace: "ns1"}
		k2 := columnGenerationSummaryCacheKey{cleanRootDir: "/r", namespace: "ns2"}
		k3 := columnGenerationSummaryCacheKey{cleanRootDir: "/r", namespace: "ns3"}
		kHuge := columnGenerationSummaryCacheKey{cleanRootDir: "/r", namespace: "huge"}

		cache.put(k1, stamp(1), small)
		cache.put(k2, stamp(2), small)
		cache.put(k3, stamp(3), small)
		if cache.totalBytes > cache.maxBytes || len(cache.entries) != 2 {
			t.Fatalf("expected 2 entries within byte budget: entries=%d totalBytes=%d maxBytes=%d", len(cache.entries), cache.totalBytes, cache.maxBytes)
		}
		if _, _, ok := cache.get(k1); ok {
			t.Fatalf("expected k1 evicted by decoded-memory budget")
		}
		if _, _, ok := cache.get(k2); !ok {
			t.Fatalf("expected k2 retained")
		}
		if _, _, ok := cache.get(k3); !ok {
			t.Fatalf("expected k3 retained")
		}

		// Oversized single entry must be skipped without evicting k2/k3.
		huge := makeSummary(100)
		cache.put(kHuge, stamp(4), huge)
		if _, _, ok := cache.get(kHuge); ok {
			t.Fatalf("oversized summary must not be cached")
		}
		if len(cache.entries) != 2 || cache.totalBytes > cache.maxBytes {
			t.Fatalf("oversized skip disturbed existing entries: entries=%d totalBytes=%d", len(cache.entries), cache.totalBytes)
		}
	})

	t.Run("MalformedHighCountSidecarRejectedPreAlloc", func(t *testing.T) {
		buildRawFrame := func(colCount, partCount uint32, payload []byte) []byte {
			var hdr [columnGenerationSummaryHeaderBytes]byte
			binary.LittleEndian.PutUint32(hdr[0:4], columnGenerationSummaryMagic)
			binary.LittleEndian.PutUint16(hdr[4:6], columnGenerationSummaryVersion)
			binary.LittleEndian.PutUint16(hdr[6:8], 0) // uncompressed raw payload
			binary.LittleEndian.PutUint64(hdr[8:16], 1)
			binary.LittleEndian.PutUint64(hdr[16:24], 1)
			binary.LittleEndian.PutUint64(hdr[24:32], 1)
			binary.LittleEndian.PutUint64(hdr[32:40], 1)
			binary.LittleEndian.PutUint32(hdr[40:44], partCount)
			binary.LittleEndian.PutUint32(hdr[44:48], colCount)
			binary.LittleEndian.PutUint32(hdr[48:52], uint32(len(payload)))
			binary.LittleEndian.PutUint32(hdr[52:56], uint32(len(payload)))
			binary.LittleEndian.PutUint32(hdr[56:60], crc.Checksum(payload))
			binary.LittleEndian.PutUint32(hdr[60:64], crc.Checksum(hdr[0:60]))
			out := make([]byte, 0, len(hdr)+len(payload))
			out = append(out, hdr[:]...)
			out = append(out, payload...)
			return out
		}

		// Valid CRC frame claiming 500,000 parts in a 32-byte payload -> must fail pre-alloc!
		badParts := buildRawFrame(0, 500_000, make([]byte, 32))
		if _, err := decodeColumnGenerationSummary(badParts); err == nil || !strings.Contains(err.Error(), "cannot fit in remaining") {
			t.Fatalf("expected pre-alloc rejection for huge part_count, got err=%v", err)
		}

		// Valid CRC frame claiming 50,000 columns in a 16-byte payload -> must fail pre-alloc!
		badCols := buildRawFrame(50_000, 0, make([]byte, 16))
		if _, err := decodeColumnGenerationSummary(badCols); err == nil || !strings.Contains(err.Error(), "cannot fit in remaining") {
			t.Fatalf("expected pre-alloc rejection for huge col_count, got err=%v", err)
		}
	})

	t.Run("SummaryExceedingDecodedBudgetSkipsPublicationAndFallsBack", func(t *testing.T) {
		cols := []ColumnStoreColumn{
			{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
			{Name: "v", Path: "v", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		}
		col, d, cleanup := openColdV4TestCollection(t, "gen_summary_decoded_budget", cols, nil, ColumnRetainedPayloadNone)
		defer cleanup()

		for p := 0; p < 4; p++ {
			ids := [][]byte{[]byte(fmt.Sprintf("p%d_r0", p)), []byte(fmt.Sprintf("p%d_r1", p))}
			docs := [][]byte{
				[]byte(fmt.Sprintf(`{"k":%d,"v":10}`, p*10+1)),
				[]byte(fmt.Sprintf(`{"k":%d,"v":20}`, p*10+2)),
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch %d: %v", p, err)
			}
		}

		// Force a tight decoded-memory budget (512 B) that a compact 4-part summary
		// fits well within wire limits (<< 32 MiB raw / 16 MiB stored) yet exceeds
		// in decoded Go struct/stat memory.
		columnGenerationSummaryMaxDecodedBytesOverride.Store(512)
		defer columnGenerationSummaryMaxDecodedBytesOverride.Store(0)

		built, err := col.BuildColumnGenerationSummary(ctx)
		if err != nil {
			t.Fatalf("BuildColumnGenerationSummary should skip cleanly on decoded budget overflow, got err=%v", err)
		}
		if built {
			t.Fatalf("BuildColumnGenerationSummary must return built=false when decoded budget exceeded")
		}

		view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
		if err != nil {
			t.Fatalf("prepare view: %v", err)
		}
		summaryPath, _, err := columnGenerationSummaryFilePath(view.ColumnAssetRootDir, view.AssetNamespace)
		closeView()
		if err != nil {
			t.Fatalf("columnGenerationSummaryFilePath: %v", err)
		}
		if _, statErr := os.Stat(summaryPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("oversized-decoded summary must not be published on disk, stat err=%v", statErr)
		}

		// Queries must still succeed cleanly via .tca fallback.
		resetAllColdColumnCachesIncludingGenSummaryForRoot(d.ColumnAssetRootDir())
		aggRes, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
			{Op: ColumnMetadataAggCountStar},
			{Op: ColumnMetadataAggSum, Column: "v"},
		})
		if err != nil {
			t.Fatalf("QueryColumnMetadataAggregates fallback failed: %v", err)
		}
		if aggRes.RowsExamined != 8 || aggRes.Values[1].Int64 != 120 {
			t.Fatalf("unexpected fallback agg result: rows=%d vals=%+v", aggRes.RowsExamined, aggRes.Values)
		}
	})

	t.Run("Stage1ClaimAndReadySplitLeavesUnreadyStage2Eligible", func(t *testing.T) {
		refs := make([]ColumnAssetRef, 4)
		for i := range refs {
			refs[i] = ColumnAssetRef{Generation: 1, PartID: uint64(i + 1), FileID: 1, Offset: int64(i * 4096), Length: 4096}
		}
		p := newColumnPartLookaheadPrefetcher(refs, 4, []string{"k"}, false, true, "", false)
		if p == nil {
			t.Fatalf("expected non-nil prefetcher")
		}
		// Simulate Stage 1 having claimed slot 1 without publishing stage1Ready yet.
		p.stage1Claimed[1].Store(true)
		if slot, ok := p.claimReadyStage2Slot(1, 2); ok {
			t.Fatalf("Stage 2 must not claim unready slot 1 (got slot=%d)", slot)
		}
		if got := p.stage2Frontier.Load(); got != 0 {
			t.Fatalf("stage2Frontier advanced to %d past unready slot 1", got)
		}
		// Once Stage 1 finishes and publishes stage1Ready, slot 1 MUST be eligible for retry.
		p.stage1Ready[1].Store(true)
		slot, ok := p.claimReadyStage2Slot(1, 2)
		if !ok || slot != 1 {
			t.Fatalf("Stage 2 should claim slot 1 after stage1Ready=true, got slot=%d ok=%v", slot, ok)
		}
	})

	t.Run("Stage2ColdHeaderSkipsWithoutAdvancingFrontier", func(t *testing.T) {
		root := t.TempDir()
		ref1 := ColumnAssetRef{Namespace: "ns", Kind: ColumnAssetKindTCS1TypedColumnPart, Generation: 1, PartID: 2, FileID: 1, Offset: 0, Length: 64, Checksum: 1}
		ref2 := ColumnAssetRef{Namespace: "ns", Kind: ColumnAssetKindTCS1TypedColumnPart, Generation: 2, PartID: 2, FileID: 1, Offset: 64, Length: 64, Checksum: 2}
		p := newColumnPartLookaheadPrefetcher([]ColumnAssetRef{ref1, ref2}, 1, []string{"a"}, false, true, root, true)
		p.stage1Ready[0].Store(true)
		p.stage1Ready[1].Store(true)

		hk1, ok := columnPartHeaderCacheKeyForCleanRoot(root, ref1)
		if !ok {
			t.Fatalf("expected header cache key for ref1")
		}
		hk2, ok := columnPartHeaderCacheKeyForCleanRoot(root, ref2)
		if !ok {
			t.Fatalf("expected header cache key for ref2")
		}
		// Only warm ref2 (slot 1); ref1 (slot 0) remains cold.
		globalColumnPartHeaderCache.putHeader(hk2, typedcolumn.ColumnPartImage{PartID: ref2.PartID, Rows: 10})
		t.Cleanup(func() {
			globalColumnPartHeaderCache.invalidateRoot(root)
		})

		slot, snap, claimed := p.claimReadyCachedStage2Slot(0, 1)
		if !claimed || slot != 1 || snap == nil {
			t.Fatalf("expected warm slot 1 claimed, got slot=%d snap=%v claimed=%v", slot, snap, claimed)
		}
		// Repeating lookup while slot 0 is still cold MUST NOT advance frontier past slot 0.
		if slot2, _, claimed2 := p.claimReadyCachedStage2Slot(0, 1); claimed2 {
			t.Fatalf("expected no claim while slot 0 cold and slot 1 done, got slot=%d", slot2)
		}
		if got := p.stage2Frontier.Load(); got != 0 {
			t.Fatalf("stage2Frontier=%d want 0 while slot 0 remains cold", got)
		}
		// Once slot 0 warms, it MUST still be claimable.
		globalColumnPartHeaderCache.putHeader(hk1, typedcolumn.ColumnPartImage{PartID: ref1.PartID, Rows: 10})
		slot3, snap3, claimed3 := p.claimReadyCachedStage2Slot(0, 1)
		if !claimed3 || slot3 != 0 || snap3 == nil {
			t.Fatalf("expected warmed slot 0 claimed, got slot=%d snap=%v claimed=%v", slot3, snap3, claimed3)
		}
	})

	t.Run("Stage2LookaheadSkipsVerifiedWholePayloadSections", func(t *testing.T) {
		if !i2MmapPoolPlatformSupportsMmap() {
			t.Skip("mmap-backed Stage 2 lookahead requires platform mmap support")
		}
		cols := []ColumnStoreColumn{
			{Name: "a", Path: "a", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
			{Name: "b", Path: "b", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		}
		col, d, cleanup := openColdV4TestCollection(t, "stage2_skip_verified", cols, nil, ColumnRetainedPayloadNone)
		defer cleanup()

		const n = 200
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			ids[i] = []byte(fmt.Sprintf("r%04d", i))
			docs[i] = []byte(fmt.Sprintf(`{"a":%d,"b":%d}`, i, i*3))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}

		view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
		if err != nil {
			t.Fatalf("prepare view: %v", err)
		}
		defer closeView()
		if len(view.TypedColumnPartRefs) == 0 {
			t.Fatalf("expected typed column part ref")
		}
		ref := view.TypedColumnPartRefs[0].Ref

		rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(view.ColumnAssetRootDir, view.AssetNamespace, ColumnAssetReadIntegrityCachedVerify)
		if err != nil {
			t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
		}
		defer func() { _ = rc.close() }()
		rc.returnViews = true

		pview, usedLazy, err := rc.acquireProjectedMappedView(ref)
		if err != nil || !usedLazy {
			t.Fatalf("acquireProjectedMappedView: usedLazy=%v err=%v", usedLazy, err)
		}
		img, err := typedcolumn.ParseColumnPartImage(pview.raw)
		if err != nil {
			t.Fatalf("ParseColumnPartImage: %v", err)
		}
		lc, err := verifyColumnPartMetadataSections(&rc, ref, pview, img, true, true)
		if err != nil || lc == nil {
			t.Fatalf("verifyColumnPartMetadataSections: lc=%v err=%v", lc, err)
		}
		// Mark ONLY column "a" whole section verified (leave "b" unverified).
		colA := lc.Columns["a"]
		colB := lc.Columns["b"]
		if err := verifyColumnPartSectionChecksum(&rc, ref, pview, "column a", colA.Section); err != nil {
			t.Fatalf("verify column a: %v", err)
		}

		cleanRoot := filepath.Clean(d.ColumnAssetRootDir())
		ranges := collectColumnPartStage2PrefetchRanges(&rc, ref, pview, []string{"a", "b"}, false, 8<<20, cleanRoot, true, nil)
		wantBOff := ref.Offset + int64(colB.Section.Offset)
		wantAOff := ref.Offset + int64(colA.Section.Offset)
		foundA := false
		foundB := false
		for _, r := range ranges {
			if r.off == wantAOff && r.length == int64(colA.Section.Length) {
				foundA = true
			}
			if r.off == wantBOff && r.length == int64(colB.Section.Length) {
				foundB = true
			}
		}
		if foundA {
			t.Fatalf("Stage 2 lookahead must omit already-verified whole section for column a (ranges=%+v)", ranges)
		}
		if !foundB {
			t.Fatalf("Stage 2 lookahead must still include unverified section for column b (ranges=%+v)", ranges)
		}
	})

	t.Run("CanceledContextHonoredInSummaryAggregatesAndAllPrunedScan", func(t *testing.T) {
		cols := []ColumnStoreColumn{
			{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		}
		col, _, cleanup := openColdV4TestCollection(t, "gen_summary_cancel", cols, nil, ColumnRetainedPayloadNone)
		defer cleanup()

		for p := 0; p < 3; p++ {
			ids := [][]byte{[]byte(fmt.Sprintf("p%d_r0", p))}
			docs := [][]byte{[]byte(fmt.Sprintf(`{"k":%d}`, p+1))}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch %d: %v", p, err)
			}
		}
		if built, err := col.BuildColumnGenerationSummary(ctx); err != nil || !built {
			t.Fatalf("BuildColumnGenerationSummary: built=%v err=%v", built, err)
		}

		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()

		// 1. Direct summary evaluator must honor ctx.Err().
		view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
		if err != nil {
			t.Fatalf("prepare view: %v", err)
		}
		summary, ok, err := loadColumnGenerationSummaryForView(view)
		if err != nil || !ok || summary == nil {
			closeView()
			t.Fatalf("loadColumnGenerationSummaryForView: summary=%v ok=%v err=%v", summary, ok, err)
		}
		refs := make([]ColumnAssetRef, len(view.TypedColumnPartRefs))
		for i := range view.TypedColumnPartRefs {
			refs[i] = view.TypedColumnPartRefs[i].Ref
		}
		closeView()

		if _, _, err := evaluateMetadataAggregatesFromGenerationSummary(canceledCtx, summary, refs, []ColumnMetadataAggSpec{{Op: ColumnMetadataAggCountStar}}, []string{""}, []bool{false}, []bool{false}); !errors.Is(err, context.Canceled) {
			t.Fatalf("evaluateMetadataAggregatesFromGenerationSummary with canceled ctx = %v, want context.Canceled", err)
		}

		// 2. Public QueryColumnMetadataAggregates with canceled ctx must return context.Canceled.
		if _, err := col.QueryColumnMetadataAggregates(canceledCtx, []ColumnMetadataAggSpec{{Op: ColumnMetadataAggCountStar}}); !errors.Is(err, context.Canceled) {
			t.Fatalf("QueryColumnMetadataAggregates with canceled ctx = %v, want context.Canceled", err)
		}

		// 3. All-pruned ScanProjectedColumnsParallel with canceled ctx must return context.Canceled.
		_, scanErr := col.ScanProjectedColumnsParallel(canceledCtx, []string{"k"}, ColumnarBatchScanOptions{
			ZonePredicates: []ColumnZonePredicate{
				{Column: "k", Op: ColumnZoneOpEq, IntVal: 999999},
			},
		}, func(_ int, _ *ProjectedColumnBatch) error {
			return nil
		})
		if !errors.Is(scanErr, context.Canceled) {
			t.Fatalf("ScanProjectedColumnsParallel (all-pruned) with canceled ctx = %v, want context.Canceled", scanErr)
		}

		// 4. All-pruned ScanProjectedColumnsParallel with invalid ReadIntegrity must return an error before pruning.
		_, badIntegrityErr := col.ScanProjectedColumnsParallel(ctx, []string{"k"}, ColumnarBatchScanOptions{
			ReadIntegrity: ColumnAssetReadIntegrity("bogus_integrity"),
			ZonePredicates: []ColumnZonePredicate{
				{Column: "k", Op: ColumnZoneOpEq, IntVal: 999999},
			},
		}, func(_ int, _ *ProjectedColumnBatch) error {
			return nil
		})
		if badIntegrityErr == nil || !strings.Contains(badIntegrityErr.Error(), "unsupported column asset read integrity") {
			t.Fatalf("ScanProjectedColumnsParallel (all-pruned, bogus ReadIntegrity) = %v, want unsupported integrity error", badIntegrityErr)
		}
	})
}

func TestColumnColdExactWillNeedAndStage2Scoping(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap MADV_WILLNEED tests require unix platform")
	}
	ctx := context.Background()

	t.Run("Stage1LookaheadPrefixUses128KiBNot256KiB", func(t *testing.T) {
		dir := t.TempDir()
		ns := "stage1_prefix_ns"
		const partLen int64 = 1 << 20 // 1 MiB (> 128K + 128K + 8K)
		ref0 := ColumnAssetRef{Namespace: ns, Kind: ColumnAssetKindTCS1TypedColumnPart, Generation: 1, PartID: 1, FileID: 1, Offset: 0, Length: partLen, Checksum: 11}
		ref1 := ColumnAssetRef{Namespace: ns, Kind: ColumnAssetKindTCS1TypedColumnPart, Generation: 1, PartID: 2, FileID: 1, Offset: partLen, Length: partLen, Checksum: 22}
		segPath, err := columnAssetSegmentPath(dir, ref0)
		if err != nil {
			t.Fatalf("columnAssetSegmentPath: %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(segPath), 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(segPath, make([]byte, partLen*2), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(dir, ns, ColumnAssetReadIntegrityCachedVerify)
		if err != nil {
			t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
		}
		defer func() { _ = rc.close() }()
		rc.returnViews = true

		var mu sync.Mutex
		var events []columnAssetByteRange
		fn := func(_ []byte, off, length int64) {
			mu.Lock()
			events = append(events, columnAssetByteRange{off: off, length: length})
			mu.Unlock()
		}
		columnAssetMadviseWillNeedHook.Store(&fn)
		defer columnAssetMadviseWillNeedHook.Store(nil)

		p := newColumnPartLookaheadPrefetcher([]ColumnAssetRef{ref0, ref1}, 2, []string{"c"}, false, false, filepath.Clean(dir), true)
		if p == nil {
			t.Fatalf("expected non-nil lookahead prefetcher")
		}
		p.advisePartStage1(0, &rc)

		if len(events) != 1 {
			t.Fatalf("expected 1 Stage-1 event (128 KiB prefix only, no obsolete EOF tail), got %d: %+v", len(events), events)
		}
		if events[0].off != 0 || events[0].length != columnLookaheadMetaPrefixBytes {
			t.Fatalf("Stage-1 prefix = %+v, want off=0 len=%d", events[0], columnLookaheadMetaPrefixBytes)
		}
	})

	cols := []ColumnStoreColumn{
		{Name: "filter_str", Path: "filter_str", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "other_str", Path: "other_str", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "payload_big", Path: "payload_big", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}
	col, d, cleanup := openColdV4TestCollection(t, "cold_exact_willneed_scoping", cols, nil, ColumnRetainedPayloadNone)
	defer cleanup()

	// Insert 3 parts (> 300 KiB each) with enough distinct strings & ints so
	// dictionaries, payload sections, and parts exceed Stage-1 prefix+tail thresholds.
	for p := 0; p < 3; p++ {
		const n = 4096
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			ids[i] = []byte(fmt.Sprintf("p%d_r%05d", p, i))
			mix := int64(uint64(p*1000000+i+1)*0x9e3779b97f4a7c15 ^ uint64(i*31+p*17))
			docs[i] = []byte(fmt.Sprintf(
				`{"filter_str":"f_%02d_%04d_pad_xxxxxxxxxxxxxxxx","other_str":"o_%02d_%04d_%016x_unrequested_dict_payload_zzzzzzzzzzzz","payload_big":%d}`,
				p, i%256, p, i, uint64(mix), mix,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", p, err)
		}
	}

	rootDir := d.ColumnAssetRootDir()
	cleanRoot := filepath.Clean(rootDir)
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	defer closeView()
	if len(view.TypedColumnPartRefs) < 3 {
		t.Fatalf("expected >= 3 parts, got %d", len(view.TypedColumnPartRefs))
	}

	t.Run("Stage2IndexedDictAdvisesOnlyRequestedColumnDict", func(t *testing.T) {
		resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
		ref := view.TypedColumnPartRefs[0].Ref
		rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(rootDir, view.AssetNamespace, ColumnAssetReadIntegrityCachedVerify)
		if err != nil {
			t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
		}
		defer func() { _ = rc.close() }()
		rc.returnViews = true

		pview, usedLazy, err := rc.acquireProjectedMappedView(ref)
		if err != nil || !usedLazy || !pview.sectionScoped {
			t.Fatalf("acquireProjectedMappedView: usedLazy=%v sectionScoped=%v err=%v", usedLazy, pview.sectionScoped, err)
		}
		img, err := typedcolumn.ParseColumnPartImage(pview.raw)
		if err != nil {
			t.Fatalf("ParseColumnPartImage: %v", err)
		}
		lc, err := verifyColumnPartMetadataSections(&rc, ref, pview, img, true, true)
		if err != nil || lc == nil || !lc.HasDictIndexHeader {
			t.Fatalf("expected v3/v4 indexed dict layout contract: lc=%+v err=%v", lc, err)
		}
		if hk, ok := columnPartHeaderCacheKeyForCleanRoot(cleanRoot, ref); ok {
			globalColumnPartHeaderCache.putHeader(hk, img)
		}

		dictSec, okDict := findColumnPartImageSection(img, typedcolumn.ColumnPartImageSectionDictionaries)
		if !okDict {
			t.Fatalf("missing dictionaries section")
		}
		filterDict := lc.Columns["filter_str"].Dictionary
		otherDict := lc.Columns["other_str"].Dictionary
		payloadCol := lc.Columns["payload_big"].Section

		ranges := collectColumnPartStage2PrefetchRanges(&rc, ref, pview, []string{"filter_str"}, true, 8<<20, cleanRoot, true, nil)

		wantFilterDictOff := ref.Offset + int64(filterDict.Offset)
		wantOtherDictOff := ref.Offset + int64(otherDict.Offset)
		wantWholeDictOff := ref.Offset + int64(dictSec.Offset)
		wantPayloadOff := ref.Offset + int64(payloadCol.Offset)

		sawFilterDict := false
		for _, r := range ranges {
			if r.off == wantWholeDictOff && r.length == int64(dictSec.Length) {
				t.Fatalf("Stage 2 must NOT advise monolithic part_dictionaries [%d:%d] when lc.HasDictIndexHeader is true", r.off, r.off+r.length)
			}
			if r.off == wantOtherDictOff && r.length == int64(otherDict.Length) {
				t.Fatalf("Stage 2 must NOT advise unrequested sibling dict other_str [%d:%d]", r.off, r.off+r.length)
			}
			if r.off == wantPayloadOff && r.length == int64(payloadCol.Length) {
				t.Fatalf("Stage 2 must NOT advise unprojected payload_big [%d:%d]", r.off, r.off+r.length)
			}
			if r.off == wantFilterDictOff && r.length == int64(filterDict.Length) {
				sawFilterDict = true
			}
		}
		if !sawFilterDict {
			t.Fatalf("Stage 2 must advise requested filter_str dict [%d:%d], got ranges=%+v", wantFilterDictOff, wantFilterDictOff+int64(filterDict.Length), ranges)
		}
	})

	t.Run("VerifyMetadataAdvisesLayoutContractExactRange", func(t *testing.T) {
		// Build a multi-block wide part whose layout contract exceeds 4 KiB
		// (incompressible per-block CRC32 descriptors) so exact-range
		// MADV_WILLNEED for writer_layout_contract is unconditionally asserted.
		const wideCols = 24
		const nRows = 1024
		fields := make([]TypedStorageField, 0, wideCols)
		for ci := 0; ci < wideCols; ci++ {
			name := fmt.Sprintf("w%02d", ci)
			fields = append(fields, TypedStorageField{
				Name:      name,
				Path:      name,
				ValueType: ColumnStoreValueInt64,
				Owner:     TypedStorageOwnerColumnPart,
			})
		}
		adapterOpts := typedColumnAdapterOptions{
			Fields:         fields,
			SchemaVersion:  1,
			RowsPerGranule: 64, // 16 blocks * 24 cols = 384 per-block CRC32 descriptors (> 4 KiB)
		}
		rowData := make([]typedColumnAdapterRow, nRows)
		for r := 0; r < nRows; r++ {
			vals := make(map[string]columnDeclaredValue, wideCols)
			for ci := 0; ci < wideCols; ci++ {
				v := int64(uint64(r*997+ci*31+1) * 0x9e3779b97f4a7c15)
				vals[fields[ci].Name] = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: v}
			}
			rowData[r] = typedColumnAdapterRow{PrimaryID: int64(r), Values: vals}
		}
		built, err := buildTypedColumnAdapterPart(adapterOpts, rowData)
		if err != nil {
			t.Fatalf("buildTypedColumnAdapterPart: %v", err)
		}
		img, err := typedcolumn.BuildColumnPartImage(built.Part, built.imageOptions())
		if err != nil {
			t.Fatalf("BuildColumnPartImage: %v", err)
		}
		contractSec, err := img.LayoutContractSection()
		if err != nil {
			t.Fatalf("LayoutContractSection: %v", err)
		}
		if int64(contractSec.Length) < columnAssetMadvisePrefetchMinBytes {
			t.Fatalf("expected layout contract len >= 4 KiB for assertion, got %d", contractSec.Length)
		}

		tmpRoot := t.TempDir()
		assetPath := filepath.Join(tmpRoot, "wide_contract.tca")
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

		ref := ColumnAssetRef{FileID: 91, Offset: 0, Length: int64(len(mapped))}
		rc := columnPhysicalAssetReadCache{rootDir: tmpRoot}
		pview := columnPhysicalAssetProjectedView{
			raw:           mapped,
			reader:        &columnPhysicalAssetSegmentReader{mmap: mapped},
			fileIdentity:  columnAssetVerifiedChecksumFileIdentityFromFile(f),
			sectionScoped: true,
		}
		resetAllColdColumnCachesForRoot(tmpRoot)

		var mu sync.Mutex
		var events []columnAssetByteRange
		fn := func(_ []byte, off, length int64) {
			mu.Lock()
			events = append(events, columnAssetByteRange{off: off, length: length})
			mu.Unlock()
		}
		columnAssetMadviseWillNeedHook.Store(&fn)
		defer columnAssetMadviseWillNeedHook.Store(nil)

		if _, err := verifyColumnPartMetadataSections(&rc, ref, pview, img, true, true); err != nil {
			t.Fatalf("verifyColumnPartMetadataSections: %v", err)
		}
		wantOff := ref.Offset + int64(contractSec.Offset)
		found := false
		for _, ev := range events {
			if ev.off == wantOff && ev.length == int64(contractSec.Length) {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected exact-range MADV_WILLNEED for layout contract [%d:%d], got events=%+v", wantOff, wantOff+int64(contractSec.Length), events)
		}
	})

	t.Run("PreFilterGranuleRejectionNeverAdvisesOrVerifiesPayloadColumn", func(t *testing.T) {
		resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)

		// Capture exact payload_big ranges across all parts and pre-warm ONLY
		// headers so Stage 2 lookahead is eligible to fire during the scan.
		payloadRanges := make([]columnAssetByteRange, 0, len(view.TypedColumnPartRefs))
		filterRanges := make([]columnAssetByteRange, 0, len(view.TypedColumnPartRefs))
		partImgs := make([]typedcolumn.ColumnPartImage, 0, len(view.TypedColumnPartRefs))
		{
			rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(rootDir, view.AssetNamespace, ColumnAssetReadIntegrityVerify)
			if err != nil {
				t.Fatalf("read cache: %v", err)
			}
			for _, pr := range view.TypedColumnPartRefs {
				raw, err := rc.read(pr.Ref, nil)
				if err != nil {
					_ = rc.close()
					t.Fatalf("read part: %v", err)
				}
				img, err := typedcolumn.ParseColumnPartImage(raw)
				if err != nil {
					_ = rc.close()
					t.Fatalf("parse part: %v", err)
				}
				sec, ok := findColumnPartImageColumnSection(img, typedcolumn.ColumnPartImageSectionColumnData, "payload_big")
				if !ok || sec.Length <= 0 {
					_ = rc.close()
					t.Fatalf("missing payload_big section")
				}
				fSec, fOk := findColumnPartImageColumnSection(img, typedcolumn.ColumnPartImageSectionColumnData, "filter_str")
				if !fOk || fSec.Length <= 0 {
					_ = rc.close()
					t.Fatalf("missing filter_str section")
				}
				partImgs = append(partImgs, img)
				payloadRanges = append(payloadRanges, columnAssetByteRange{
					off:    pr.Ref.Offset + int64(sec.Offset),
					length: int64(sec.Length),
				})
				filterRanges = append(filterRanges, columnAssetByteRange{
					off:    pr.Ref.Offset + int64(fSec.Offset),
					length: int64(fSec.Length),
				})
			}
			_ = rc.close()
		}
		resetAllColdColumnCachesIncludingGenSummaryForRoot(rootDir)
		for i, pr := range view.TypedColumnPartRefs {
			if hk, ok := columnPartHeaderCacheKeyForCleanRoot(cleanRoot, pr.Ref); ok {
				globalColumnPartHeaderCache.putHeader(hk, partImgs[i])
			}
		}

		var mu sync.Mutex
		var advised []columnAssetByteRange
		fn := func(_ []byte, off, length int64) {
			mu.Lock()
			advised = append(advised, columnAssetByteRange{off: off, length: length})
			mu.Unlock()
		}
		columnAssetMadviseWillNeedHook.Store(&fn)
		defer columnAssetMadviseWillNeedHook.Store(nil)

		stats, err := col.ScanProjectedColumnsParallel(ctx, []string{"filter_str", "payload_big"}, ColumnarBatchScanOptions{
			Workers:          2,
			ZeroCopyGranules: true,
			PreFilterColumns: []string{"filter_str"},
			PreFilterGranule: func(_ int, _ *ProjectedColumnBatch) (bool, error) {
				// Reject every granule -> payload_big must never be advised or verified.
				return false, nil
			},
		}, func(_ int, _ *ProjectedColumnBatch) error {
			t.Fatalf("callback must not fire when PreFilterGranule rejects all granules")
			return nil
		})
		if err != nil {
			t.Fatalf("ScanProjectedColumnsParallel: %v", err)
		}
		if stats.PartsPruned != int64(len(view.TypedColumnPartRefs)) {
			t.Fatalf("expected all %d parts pruned, got stats=%+v", len(view.TypedColumnPartRefs), stats)
		}
		// Reject any half-open overlap with payload_big (excluding Stage 1's
		// part-boundary prefix/tail hints), and verify filter_str was advised
		// deterministically by Stage 2 or demand read.
		isStage1Hint := func(ev columnAssetByteRange) bool {
			for _, pr := range view.TypedColumnPartRefs {
				if ev.off == pr.Ref.Offset && ev.length <= columnLookaheadMetaPrefixBytes+columnAssetMadviseCoalesceGapBytes+columnLookaheadMetaTailBytes {
					return true
				}
				if ev.off+ev.length == pr.Ref.Offset+pr.Ref.Length && ev.length <= columnLookaheadMetaTailBytes {
					return true
				}
			}
			return false
		}
		sawFilter := false
		for _, ev := range advised {
			if isStage1Hint(ev) {
				continue
			}
			for _, fr := range filterRanges {
				if ev.off < fr.off+fr.length && fr.off < ev.off+ev.length {
					sawFilter = true
				}
			}
			for _, pr := range payloadRanges {
				if ev.off < pr.off+pr.length && pr.off < ev.off+ev.length {
					t.Fatalf("PreFilterGranule scan must NOT advise overlapping payload_big range [%d:%d] (got event [%d:%d])", pr.off, pr.off+pr.length, ev.off, ev.off+ev.length)
				}
			}
		}
		if !sawFilter {
			t.Fatalf("expected at least one filter_str range advised outside Stage 1 hints, got events=%+v", advised)
		}
	})

	t.Run("Stage2ExcludesDLENCoveredLightDicts", func(t *testing.T) {
		if !i2MmapPoolPlatformSupportsMmap() {
			t.Skip("mmap-backed Stage 2 lookahead requires platform mmap support")
		}
		cols := []ColumnStoreColumn{
			{Name: "full_col", Path: "full_col", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
			{Name: "light_col", Path: "light_col", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		}
		col, d, cleanup := openColdV4TestCollection(t, "stage2_dlen_light_dict", cols, nil, ColumnRetainedPayloadNone)
		defer cleanup()

		const n = 200
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			ids[i] = []byte(fmt.Sprintf("r%04d", i))
			docs[i] = []byte(fmt.Sprintf(`{"full_col":"f%03d","light_col":"l%03d_%s"}`, i%40, i%40, strings.Repeat("x", 32)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
		if err != nil {
			t.Fatalf("prepare view: %v", err)
		}
		defer closeView()
		ref := view.TypedColumnPartRefs[0].Ref
		rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(view.ColumnAssetRootDir, view.AssetNamespace, ColumnAssetReadIntegrityCachedVerify)
		if err != nil {
			t.Fatalf("read cache: %v", err)
		}
		defer func() { _ = rc.close() }()
		rc.returnViews = true
		pview, usedLazy, err := rc.acquireProjectedMappedView(ref)
		if err != nil || !usedLazy {
			t.Fatalf("acquireProjectedMappedView: usedLazy=%v err=%v", usedLazy, err)
		}
		img, err := typedcolumn.ParseColumnPartImage(pview.raw)
		if err != nil {
			t.Fatalf("ParseColumnPartImage: %v", err)
		}
		lc, err := verifyColumnPartMetadataSections(&rc, ref, pview, img, true, true)
		if err != nil || lc == nil || !lc.HasDictIndexHeader || !lc.HasDictLengths {
			t.Fatalf("expected v4 indexed dict + DLEN metadata, lc=%v err=%v", lc, err)
		}
		fullDict := lc.Columns["full_col"].Dictionary
		lightDict := lc.Columns["light_col"].Dictionary
		cleanRoot := filepath.Clean(d.ColumnAssetRootDir())
		lightSet := map[string]struct{}{"light_col": {}}
		ranges := collectColumnPartStage2PrefetchRangesWithCachedHeader(
			&rc, ref, pview, []string{"full_col", "light_col"}, true, 8<<20, cleanRoot, true, nil, false, lightSet, nil,
		)
		foundFull, foundLight := false, false
		for _, r := range ranges {
			if r.off == ref.Offset+int64(fullDict.Offset) && r.length == int64(fullDict.Length) {
				foundFull = true
			}
			if r.off == ref.Offset+int64(lightDict.Offset) && r.length == int64(lightDict.Length) {
				foundLight = true
			}
		}
		if !foundFull {
			t.Fatalf("expected full_col dict block advised in Stage 2, ranges=%+v", ranges)
		}
		if foundLight {
			t.Fatalf("expected DLEN-covered light_col dict block excluded in Stage 2, ranges=%+v", ranges)
		}
	})
}
