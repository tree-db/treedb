package collections

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/typedcolumn"
)

func TestColdSelectivePrefetch_Stage1DropsEOFTailAndSeedsAllPartsInParallel(t *testing.T) {
	t.Run("BudgetScalesFairlyForLowPartCountsAndRespectsSmallRAM", func(t *testing.T) {
		// Large host (192 GiB): 2 surviving parts get 32 MiB/part (not capped at 16 MiB).
		big2 := resolveColumnLookaheadPrefetchBudget(192<<30, 0, 48, 2)
		if big2.windowParts != 2 || big2.maxInFlightBytes != 64<<20 || big2.perPartCapBytes != 32<<20 {
			t.Fatalf("192 GiB / 2 parts budget=%+v want window=2 maxInFlight=64MiB perPart=32MiB", big2)
		}
		// Large host (192 GiB): 1 surviving part gets non-zero budget with window=1, perPart=64MiB.
		big1 := resolveColumnLookaheadPrefetchBudget(192<<30, 0, 48, 1)
		if big1.windowParts != 1 || big1.maxInFlightBytes != 64<<20 || big1.perPartCapBytes != 64<<20 {
			t.Fatalf("192 GiB / 1 part budget=%+v want window=1 maxInFlight=64MiB perPart=64MiB", big1)
		}
		// Small host (2 GiB): 2 surviving parts stay strictly bounded at 4 MiB/part (8 MiB total).
		small2 := resolveColumnLookaheadPrefetchBudget(2<<30, 0, 16, 2)
		if small2.windowParts != 2 || small2.maxInFlightBytes != 8<<20 || small2.perPartCapBytes != 4<<20 {
			t.Fatalf("2 GiB / 2 parts budget=%+v want window=2 maxInFlight=8MiB perPart=4MiB", small2)
		}
		// Small host (2 GiB): 1 surviving part stays strictly <= 8 MiB.
		small1 := resolveColumnLookaheadPrefetchBudget(2<<30, 0, 16, 1)
		if small1.windowParts != 1 || small1.maxInFlightBytes != 8<<20 || small1.perPartCapBytes != 8<<20 {
			t.Fatalf("2 GiB / 1 part budget=%+v want window=1 maxInFlight=8MiB perPart=8MiB", small1)
		}
		// Many parts (64): still capped at 16 MiB/part.
		big64 := resolveColumnLookaheadPrefetchBudget(192<<30, 0, 48, 64)
		if big64.windowParts != 8 || big64.maxInFlightBytes != 64<<20 || big64.perPartCapBytes != 16<<20 {
			t.Fatalf("192 GiB / 64 parts budget=%+v want window=8 maxInFlight=64MiB perPart=16MiB", big64)
		}
	})

	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap MADV_WILLNEED tests require unix platform")
	}

	dir := t.TempDir()
	ns := "selective_stage1_ns"
	const partLen int64 = 1 << 20 // 1 MiB
	const numParts = 10           // > maxWin(8), <= columnLookaheadSelectiveAllPartsMax(16)
	refs := make([]ColumnAssetRef, numParts)
	for i := 0; i < numParts; i++ {
		refs[i] = ColumnAssetRef{
			Namespace:  ns,
			Kind:       ColumnAssetKindTCS1TypedColumnPart,
			Generation: uint64(i + 1),
			PartID:     uint64(i + 1),
			FileID:     1,
			Offset:     int64(i) * partLen,
			Length:     partLen,
			Checksum:   uint32(100 + i),
		}
	}
	segPath, err := columnAssetSegmentPath(dir, refs[0])
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(segPath), 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(segPath, make([]byte, partLen*numParts), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(dir, ns, ColumnAssetReadIntegrityCachedVerify)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
	}
	defer func() { _ = rc.close() }()
	rc.returnViews = true

	prevOverride := columnLookaheadHostMemOverride.Swap(64 << 30)
	defer columnLookaheadHostMemOverride.Store(prevOverride)

	t.Run("SinglePartPrefetcherAdvisesOnlyPrefixNoEOFTail", func(t *testing.T) {
		var mu sync.Mutex
		var events []columnAssetByteRange
		fn := func(_ []byte, off, length int64) {
			mu.Lock()
			events = append(events, columnAssetByteRange{off: off, length: length})
			mu.Unlock()
		}
		columnAssetMadviseWillNeedHook.Store(&fn)
		defer columnAssetMadviseWillNeedHook.Store(nil)

		p := newColumnPartLookaheadPrefetcher(refs[:1], 2, []string{"c"}, false, false, filepath.Clean(dir), true)
		if p == nil {
			t.Fatalf("expected non-nil lookahead prefetcher for 1 surviving part")
		}
		p.seedInitial(&rc)

		if len(events) != 1 {
			t.Fatalf("expected exactly 1 Stage-1 prefix event (no obsolete EOF tail), got %d: %+v", len(events), events)
		}
		if events[0].off != 0 || events[0].length != columnLookaheadMetaPrefixBytes {
			t.Fatalf("Stage-1 event = %+v, want off=0 len=%d", events[0], columnLookaheadMetaPrefixBytes)
		}
	})

	t.Run("Selective10PartsSeedAllInParallelWithNoEOFTails", func(t *testing.T) {
		var mu sync.Mutex
		var events []columnAssetByteRange
		fn := func(_ []byte, off, length int64) {
			mu.Lock()
			events = append(events, columnAssetByteRange{off: off, length: length})
			mu.Unlock()
		}
		columnAssetMadviseWillNeedHook.Store(&fn)
		defer columnAssetMadviseWillNeedHook.Store(nil)

		p := newColumnPartLookaheadPrefetcher(refs, 2, []string{"c"}, false, false, filepath.Clean(dir), true)
		if p == nil {
			t.Fatalf("expected non-nil lookahead prefetcher for 10 parts")
		}
		p.seedInitial(&rc)

		if len(events) != numParts {
			t.Fatalf("expected %d Stage-1 prefix events across all 10 selective parts, got %d: %+v", numParts, len(events), events)
		}
		seenOff := make(map[int64]bool, numParts)
		for _, ev := range events {
			if ev.length != columnLookaheadMetaPrefixBytes {
				t.Fatalf("unexpected Stage-1 event length %+v, want %d", ev, columnLookaheadMetaPrefixBytes)
			}
			if ev.off%partLen != 0 {
				t.Fatalf("Stage-1 advised non-prefix/EOF-tail offset %+v", ev)
			}
			seenOff[ev.off] = true
		}
		for i := 0; i < numParts; i++ {
			if !seenOff[int64(i)*partLen] {
				t.Fatalf("missing Stage-1 prefix advice for part %d (off=%d)", i, int64(i)*partLen)
			}
		}
	})
}

func TestColdSelectivePrefetch_UpfrontOverlapPreFilterAndFailClosed(t *testing.T) {
	if !i2MmapPoolPlatformSupportsMmap() {
		t.Skip("demand-paged mmap MADV_WILLNEED tests require unix platform")
	}
	ctx := context.Background()

	cols := []ColumnStoreColumn{
		{Name: "bucket_id", Path: "bucket_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "flag", Path: "flag", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "payload_str", Path: "payload_str", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "unused_str", Path: "unused_str", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "payload_int", Path: "payload_int", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}
	col, d, cleanup := openColdV4TestCollection(t, "cold_selective_prefetch", cols, []ColumnSortKey{{Column: "bucket_id"}}, ColumnRetainedPayloadNone)
	defer cleanup()

	// Insert 6 distinct parts (each with 2048 rows -> multiple blocks/granules
	// and non-trivial dictionaries), where bucket_id == 100 or 101 selects 2/6 parts.
	const totalParts = 6
	const rowsPerPart = 2048
	for p := 0; p < totalParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		bucket := int64(100 + p)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("p%d_r%05d", p, i))
			flag := int64(i % 2)
			mix := int64(uint64(p*100000+i+1)*0x9e3779b97f4a7c15 ^ uint64(i*17+p*31))
			docs[i] = []byte(fmt.Sprintf(
				`{"bucket_id":%d,"flag":%d,"payload_str":"ps_%02d_%04d_payload_xxxxxxxxxxxxxxxx","unused_str":"us_%02d_%04d_%016x_unrequested_zzzzzzzzzzzz","payload_int":%d}`,
				bucket, flag, p, i%512, p, i, uint64(mix), mix,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", p, err)
		}
	}
	if _, err := col.BuildColumnGenerationSummary(ctx); err != nil {
		t.Fatalf("BuildColumnGenerationSummary: %v", err)
	}

	rootDir := d.ColumnAssetRootDir()
	view, closeView, err := col.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if err != nil {
		t.Fatalf("prepare view: %v", err)
	}
	defer closeView()
	if len(view.TypedColumnPartRefs) < 4 {
		t.Fatalf("expected >= 4 parts, got %d", len(view.TypedColumnPartRefs))
	}

	// Capture exact byte spans of payload_str dict, payload_int column, and unused_str dict for each part.
	type partSpans struct {
		ref          ColumnAssetRef
		payloadDict  columnAssetByteRange
		unusedDict   columnAssetByteRange
		payloadInt   columnAssetByteRange
		payloadStr   columnAssetByteRange
		eofTailStart int64
	}
	spansByGen := make(map[uint64]partSpans, len(view.TypedColumnPartRefs))
	{
		rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(rootDir, view.AssetNamespace, ColumnAssetReadIntegrityCachedVerify)
		if err != nil {
			t.Fatalf("read cache: %v", err)
		}
		rc.returnViews = true
		for _, pr := range view.TypedColumnPartRefs {
			pview, usedLazy, err := rc.acquireProjectedMappedView(pr.Ref)
			if err != nil || !usedLazy || !pview.sectionScoped {
				_ = rc.close()
				t.Fatalf("acquireProjectedMappedView: usedLazy=%v sectionScoped=%v err=%v", usedLazy, pview.sectionScoped, err)
			}
			img, err := typedcolumn.ParseColumnPartImage(pview.raw)
			if err != nil {
				_ = rc.close()
				t.Fatalf("ParseColumnPartImage: %v", err)
			}
			lc, err := verifyColumnPartMetadataSections(&rc, pr.Ref, pview, img, true, true)
			if err != nil || lc == nil {
				_ = rc.close()
				t.Fatalf("verifyColumnPartMetadataSections: lc=%+v err=%v", lc, err)
			}
			ps := partSpans{
				ref:          pr.Ref,
				payloadDict:  columnAssetByteRange{off: pr.Ref.Offset + int64(lc.Columns["payload_str"].Dictionary.Offset), length: int64(lc.Columns["payload_str"].Dictionary.Length)},
				unusedDict:   columnAssetByteRange{off: pr.Ref.Offset + int64(lc.Columns["unused_str"].Dictionary.Offset), length: int64(lc.Columns["unused_str"].Dictionary.Length)},
				payloadInt:   columnAssetByteRange{off: pr.Ref.Offset + int64(lc.Columns["payload_int"].Section.Offset), length: int64(lc.Columns["payload_int"].Section.Length)},
				payloadStr:   columnAssetByteRange{off: pr.Ref.Offset + int64(lc.Columns["payload_str"].Section.Offset), length: int64(lc.Columns["payload_str"].Section.Length)},
				eofTailStart: pr.Ref.Offset + pr.Ref.Length - columnLookaheadMetaTailBytes,
			}
			spansByGen[pr.Ref.Generation] = ps
		}
		_ = rc.close()
	}

	zone2Parts := []ColumnZonePredicate{
		{Column: "bucket_id", Op: ColumnZoneOpGte, IntVal: 100},
		{Column: "bucket_id", Op: ColumnZoneOpLte, IntVal: 101},
	}

	overlaps := func(a, b columnAssetByteRange) bool {
		if a.length <= 0 || b.length <= 0 {
			return false
		}
		return a.off < b.off+b.length && b.off < a.off+a.length
	}

	t.Run("Cold2PartNonPreFilter_OverlapsDictAndColsAndMatchesVerify", func(t *testing.T) {
		var wantRows, wantFlagSum, wantIntSum, wantStrBytes atomic.Int64
		resetAllColdColumnCachesForRoot(rootDir)
		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"bucket_id", "flag", "payload_str", "payload_int"}, ColumnarBatchScanOptions{
			Workers:          2,
			ReadIntegrity:    ColumnAssetReadIntegrityVerify,
			ZeroCopyGranules: true,
			ZonePredicates:   zone2Parts,
		}, func(_ int, batch *ProjectedColumnBatch) error {
			for r := 0; r < batch.Rows; r++ {
				if batch.Visible != nil && !batch.Visible[r] {
					continue
				}
				wantRows.Add(1)
				wantFlagSum.Add(batch.Columns[1].Int64s[r])
				wantIntSum.Add(batch.Columns[3].Int64s[r])
				wantStrBytes.Add(int64(len(batch.Columns[2].Dict[batch.Columns[2].DictCodes[r]])))
			}
			return nil
		})
		if err != nil {
			t.Fatalf("Verify baseline scan: %v", err)
		}

		resetAllColdColumnCachesForRoot(rootDir)
		var mu sync.Mutex
		var advised []columnAssetByteRange
		fn := func(_ []byte, off, length int64) {
			mu.Lock()
			advised = append(advised, columnAssetByteRange{off: off, length: length})
			mu.Unlock()
		}
		columnAssetMadviseWillNeedHook.Store(&fn)
		defer columnAssetMadviseWillNeedHook.Store(nil)

		var gotRows, gotFlagSum, gotIntSum, gotStrBytes atomic.Int64
		stats, err := col.ScanProjectedColumnsParallel(ctx, []string{"bucket_id", "flag", "payload_str", "payload_int"}, ColumnarBatchScanOptions{
			Workers:          4,
			ReadIntegrity:    ColumnAssetReadIntegrityCachedVerify,
			ZeroCopyGranules: true,
			ZonePredicates:   zone2Parts,
		}, func(_ int, batch *ProjectedColumnBatch) error {
			for r := 0; r < batch.Rows; r++ {
				if batch.Visible != nil && !batch.Visible[r] {
					continue
				}
				gotRows.Add(1)
				gotFlagSum.Add(batch.Columns[1].Int64s[r])
				gotIntSum.Add(batch.Columns[3].Int64s[r])
				gotStrBytes.Add(int64(len(batch.Columns[2].Dict[batch.Columns[2].DictCodes[r]])))
			}
			return nil
		})
		if err != nil {
			t.Fatalf("CachedVerify cold 2-part scan: %v", err)
		}
		if stats.PartsScanned != 2 {
			t.Fatalf("expected 2 surviving parts scanned, got stats=%+v", stats)
		}
		if gotRows.Load() != wantRows.Load() || gotFlagSum.Load() != wantFlagSum.Load() ||
			gotIntSum.Load() != wantIntSum.Load() || gotStrBytes.Load() != wantStrBytes.Load() {
			t.Fatalf("parity mismatch: got=(%d,%d,%d,%d) want=(%d,%d,%d,%d)",
				gotRows.Load(), gotFlagSum.Load(), gotIntSum.Load(), gotStrBytes.Load(),
				wantRows.Load(), wantFlagSum.Load(), wantIntSum.Load(), wantStrBytes.Load())
		}
		if len(advised) == 0 {
			t.Fatalf("expected MADV_WILLNEED advice events on cold 2-part scan")
		}
		// Ensure unrequested unused_str dictionary was never advised.
		for _, sp := range spansByGen {
			if sp.unusedDict.length < columnAssetMadvisePrefetchMinBytes {
				continue
			}
			for _, ev := range advised {
				if ev.off == sp.unusedDict.off && ev.length == sp.unusedDict.length {
					t.Fatalf("unrequested unused_str dict [%d:%d] must NOT be advised", ev.off, ev.off+ev.length)
				}
			}
		}
	})

	t.Run("Cold2PartPreFilterGranule_MatchingParityAndAdaptivePayloadPrefetch", func(t *testing.T) {
		for _, workers := range []int{1, 4} {
			t.Run(fmt.Sprintf("workers_%d", workers), func(t *testing.T) {
				var wantRows, wantIntSum, wantStrBytes atomic.Int64
				resetAllColdColumnCachesForRoot(rootDir)
				_, err := col.ScanProjectedColumnsParallel(ctx, []string{"bucket_id", "flag", "payload_str", "payload_int"}, ColumnarBatchScanOptions{
					Workers:          workers,
					ReadIntegrity:    ColumnAssetReadIntegrityVerify,
					ZeroCopyGranules: true,
					ZonePredicates:   zone2Parts,
					PreFilterColumns: []string{"bucket_id", "flag"},
					PreFilterGranule: func(_ int, pre *ProjectedColumnBatch) (bool, error) {
						for _, f := range pre.Columns[1].Int64s {
							if f == 1 {
								return true, nil
							}
						}
						return false, nil
					},
				}, func(_ int, batch *ProjectedColumnBatch) error {
					for r := 0; r < batch.Rows; r++ {
						if batch.Columns[1].Int64s[r] != 1 {
							continue
						}
						wantRows.Add(1)
						wantIntSum.Add(batch.Columns[3].Int64s[r])
						wantStrBytes.Add(int64(len(batch.Columns[2].Dict[batch.Columns[2].DictCodes[r]])))
					}
					return nil
				})
				if err != nil {
					t.Fatalf("Verify PreFilterGranule baseline: %v", err)
				}

				resetAllColdColumnCachesForRoot(rootDir)
				var mu sync.Mutex
				var advised []columnAssetByteRange
				fn := func(_ []byte, off, length int64) {
					mu.Lock()
					advised = append(advised, columnAssetByteRange{off: off, length: length})
					mu.Unlock()
				}
				columnAssetMadviseWillNeedHook.Store(&fn)
				defer columnAssetMadviseWillNeedHook.Store(nil)

				var gotRows, gotIntSum, gotStrBytes atomic.Int64
				stats, err := col.ScanProjectedColumnsParallel(ctx, []string{"bucket_id", "flag", "payload_str", "payload_int"}, ColumnarBatchScanOptions{
					Workers:          workers,
					ReadIntegrity:    ColumnAssetReadIntegrityCachedVerify,
					ZeroCopyGranules: true,
					ZonePredicates:   zone2Parts,
					PreFilterColumns: []string{"bucket_id", "flag"},
					PreFilterGranule: func(_ int, pre *ProjectedColumnBatch) (bool, error) {
						for _, f := range pre.Columns[1].Int64s {
							if f == 1 {
								return true, nil
							}
						}
						return false, nil
					},
				}, func(_ int, batch *ProjectedColumnBatch) error {
					for r := 0; r < batch.Rows; r++ {
						if batch.Columns[1].Int64s[r] != 1 {
							continue
						}
						gotRows.Add(1)
						gotIntSum.Add(batch.Columns[3].Int64s[r])
						gotStrBytes.Add(int64(len(batch.Columns[2].Dict[batch.Columns[2].DictCodes[r]])))
					}
					return nil
				})
				if err != nil {
					t.Fatalf("CachedVerify PreFilterGranule scan: %v", err)
				}
				if stats.PartsScanned != 2 {
					t.Fatalf("expected 2 parts scanned, got stats=%+v", stats)
				}
				if gotRows.Load() != wantRows.Load() || gotIntSum.Load() != wantIntSum.Load() || gotStrBytes.Load() != wantStrBytes.Load() {
					t.Fatalf("PreFilterGranule parity mismatch (workers=%d): got=(%d,%d,%d) want=(%d,%d,%d)",
						workers, gotRows.Load(), gotIntSum.Load(), gotStrBytes.Load(),
						wantRows.Load(), wantIntSum.Load(), wantStrBytes.Load())
				}
				if len(advised) == 0 {
					t.Fatalf("expected MADV_WILLNEED advice events during PreFilterGranule scan")
				}
			})
		}
	})

	t.Run("Cold2PartPreFilterGranule_RejectAllNeverAdvisesPayload", func(t *testing.T) {
		resetAllColdColumnCachesForRoot(rootDir)
		var mu sync.Mutex
		var advised []columnAssetByteRange
		fn := func(_ []byte, off, length int64) {
			mu.Lock()
			advised = append(advised, columnAssetByteRange{off: off, length: length})
			mu.Unlock()
		}
		columnAssetMadviseWillNeedHook.Store(&fn)
		defer columnAssetMadviseWillNeedHook.Store(nil)

		stats, err := col.ScanProjectedColumnsParallel(ctx, []string{"bucket_id", "flag", "payload_str", "payload_int"}, ColumnarBatchScanOptions{
			Workers:          4,
			ReadIntegrity:    ColumnAssetReadIntegrityCachedVerify,
			ZeroCopyGranules: true,
			ZonePredicates:   zone2Parts,
			PreFilterColumns: []string{"bucket_id", "flag"},
			PreFilterGranule: func(_ int, _ *ProjectedColumnBatch) (bool, error) {
				return false, nil
			},
		}, func(_ int, _ *ProjectedColumnBatch) error {
			t.Fatalf("callback must not run when PreFilterGranule rejects all granules")
			return nil
		})
		if err != nil {
			t.Fatalf("PreFilterGranule reject-all scan: %v", err)
		}
		if stats.PartsScanned != 0 {
			t.Fatalf("expected 0 parts scanned when all granules rejected, got stats=%+v", stats)
		}
		for _, sp := range spansByGen {
			for _, ev := range advised {
				if ev.off == sp.ref.Offset && ev.length <= columnLookaheadMetaPrefixBytes {
					continue // Stage-1 prefix hint
				}
				if overlaps(ev, sp.payloadInt) {
					t.Fatalf("rejected PreFilterGranule scan must NOT advise payload_int [%d:%d], got ev=%+v", sp.payloadInt.off, sp.payloadInt.off+sp.payloadInt.length, ev)
				}
				if overlaps(ev, sp.payloadDict) {
					t.Fatalf("rejected PreFilterGranule scan must NOT advise payload_str dict [%d:%d], got ev=%+v", sp.payloadDict.off, sp.payloadDict.off+sp.payloadDict.length, ev)
				}
			}
		}
	})

	t.Run("Cold2PartPartLevelPreFilter_Parity", func(t *testing.T) {
		var wantRows, wantIntSum atomic.Int64
		resetAllColdColumnCachesForRoot(rootDir)
		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"bucket_id", "flag", "payload_str", "payload_int"}, ColumnarBatchScanOptions{
			Workers:          2,
			ReadIntegrity:    ColumnAssetReadIntegrityVerify,
			ZonePredicates:   zone2Parts,
			PreFilterColumns: []string{"bucket_id", "flag"},
			PreFilter: func(_ int, pre *ProjectedColumnBatch, _ []bool) (bool, error) {
				return pre.Rows > 0, nil
			},
		}, func(_ int, batch *ProjectedColumnBatch) error {
			for r := 0; r < batch.Rows; r++ {
				wantRows.Add(1)
				wantIntSum.Add(batch.Columns[3].Int64s[r])
			}
			return nil
		})
		if err != nil {
			t.Fatalf("Verify PreFilter baseline: %v", err)
		}

		resetAllColdColumnCachesForRoot(rootDir)
		var gotRows, gotIntSum atomic.Int64
		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"bucket_id", "flag", "payload_str", "payload_int"}, ColumnarBatchScanOptions{
			Workers:          2,
			ReadIntegrity:    ColumnAssetReadIntegrityCachedVerify,
			ZonePredicates:   zone2Parts,
			PreFilterColumns: []string{"bucket_id", "flag"},
			PreFilter: func(_ int, pre *ProjectedColumnBatch, _ []bool) (bool, error) {
				return pre.Rows > 0, nil
			},
		}, func(_ int, batch *ProjectedColumnBatch) error {
			for r := 0; r < batch.Rows; r++ {
				gotRows.Add(1)
				gotIntSum.Add(batch.Columns[3].Int64s[r])
			}
			return nil
		})
		if err != nil {
			t.Fatalf("CachedVerify PreFilter scan: %v", err)
		}
		if gotRows.Load() != wantRows.Load() || gotIntSum.Load() != wantIntSum.Load() {
			t.Fatalf("PreFilter parity mismatch: got=(%d,%d) want=(%d,%d)", gotRows.Load(), gotIntSum.Load(), wantRows.Load(), wantIntSum.Load())
		}
	})

	t.Run("SinglePartSelectiveScan_FailClosedCorruptionUnderIntraPartSplit", func(t *testing.T) {
		zone1Part := []ColumnZonePredicate{
			{Column: "bucket_id", Op: ColumnZoneOpEq, IntVal: 100},
		}
		// Find the part holding bucket_id == 100 (first part).
		targetRef := view.TypedColumnPartRefs[0].Ref
		sp, ok := spansByGen[targetRef.Generation]
		if !ok || sp.payloadInt.length <= 0 {
			t.Fatalf("missing span for generation %d", targetRef.Generation)
		}
		partRelMid := int(sp.payloadInt.off-targetRef.Offset) + int(sp.payloadInt.length)/2
		restore := flipSegmentByteAt(t, rootDir, targetRef, partRelMid)
		defer restore()

		resetAllColdColumnCachesForRoot(rootDir)
		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"bucket_id", "flag", "payload_int"}, ColumnarBatchScanOptions{
			Workers:          4,
			ReadIntegrity:    ColumnAssetReadIntegrityCachedVerify,
			ZeroCopyGranules: true,
			ZonePredicates:   zone1Part,
			PreFilterColumns: []string{"bucket_id", "flag"},
			PreFilterGranule: func(_ int, _ *ProjectedColumnBatch) (bool, error) {
				return true, nil
			},
		}, func(_ int, _ *ProjectedColumnBatch) error {
			return nil
		})
		if err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("expected fail-closed checksum error on corrupted single-part split scan, got err=%v", err)
		}
	})
}
