package collections

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
)

func makeAdaptiveSizingTestSchema(numCols, numStrCols int) []ColumnStoreColumn {
	cols := make([]ColumnStoreColumn, numCols)
	for i := 0; i < numCols; i++ {
		var vt ColumnStoreValueType
		switch {
		case i < numStrCols:
			vt = ColumnStoreValueString
		case i%4 == 0:
			vt = ColumnStoreValueInt64
		case i%4 == 1:
			vt = ColumnStoreValueInt32
		case i%4 == 2:
			vt = ColumnStoreValueInt16
		default:
			vt = ColumnStoreValueInt8
		}
		cols[i] = ColumnStoreColumn{
			Name:       fmt.Sprintf("c%03d", i),
			Path:       fmt.Sprintf("c%03d", i),
			ValueType:  vt,
			Dictionary: vt == ColumnStoreValueString,
			Owner:      TypedStorageOwnerColumnPart,
		}
	}
	return cols
}

func TestResolveAutoTargetMergedPartRows_MemoryAndSchemaScaling(t *testing.T) {
	wideCols := makeAdaptiveSizingTestSchema(105, 20)
	narrowCols := makeAdaptiveSizingTestSchema(8, 0)
	wideWorking := estimateGlobalSortAutoTargetRowWorkingBytes(wideCols)

	// Small tables (<= DefaultTargetMergedPartRows) always return DefaultTargetMergedPartRows.
	for _, rows := range []int{0, 1, 10_000, DefaultTargetMergedPartRows} {
		if got := resolveAutoTargetMergedPartRowsWithInputs(rows, wideCols, 0, 96<<30); got != DefaultTargetMergedPartRows {
			t.Fatalf("small table rows=%d got=%d want %d", rows, got, DefaultTargetMergedPartRows)
		}
	}

	// Fail-closed on zero/negative auto budget when no explicit budget is supplied.
	if got := resolveAutoTargetMergedPartRowsWithInputs(100_000_000, wideCols, 0, 0); got != DefaultTargetMergedPartRows {
		t.Fatalf("zero auto budget got=%d want %d", got, DefaultTargetMergedPartRows)
	}
	if got := resolveAutoTargetMergedPartRowsWithInputs(100_000_000, wideCols, 0, -1); got != DefaultTargetMergedPartRows {
		t.Fatalf("negative auto budget got=%d want %d", got, DefaultTargetMergedPartRows)
	}

	// Simulate host RAM tiers (rawAutoTotalBudget = hostRAM / 4) on a 100M-row wide table.
	const rows100M = 100_000_000
	ramTiers := []struct {
		name           string
		hostRAMBytes   int64
		minWideTarget  int
		maxWideTarget  int
		maxNarrowCap   int
		wantWideParts  [2]int // [minParts, maxParts]
		checkHighRAMW3 bool
	}{
		{
			name:          "2GiB_small_vm",
			hostRAMBytes:  2 << 30,
			minWideTarget: DefaultTargetMergedPartRows,
			maxWideTarget: 256_000,
			maxNarrowCap:  globalSortAutoTargetLowRAMMaxRows,
			wantWideParts: [2]int{390, 782},
		},
		{
			name:          "4GiB_small_vm",
			hostRAMBytes:  4 << 30,
			minWideTarget: DefaultTargetMergedPartRows,
			maxWideTarget: 512_000,
			maxNarrowCap:  globalSortAutoTargetLowRAMMaxRows,
			wantWideParts: [2]int{195, 782},
		},
		{
			name:          "8GiB_vm",
			hostRAMBytes:  8 << 30,
			minWideTarget: DefaultTargetMergedPartRows,
			maxWideTarget: 512_000,
			maxNarrowCap:  globalSortAutoTargetLowRAMMaxRows,
			wantWideParts: [2]int{195, 782},
		},
		{
			name:          "16GiB_vm",
			hostRAMBytes:  16 << 30,
			minWideTarget: DefaultTargetMergedPartRows,
			maxWideTarget: 512_000,
			maxNarrowCap:  globalSortAutoTargetMaxRows,
			wantWideParts: [2]int{195, 782},
		},
		{
			name:          "32GB_vm_30_7GiB_memtotal",
			hostRAMBytes:  (30 << 30) + (750 << 20),
			minWideTarget: 1_000_000,
			maxWideTarget: 2_000_000,
			maxNarrowCap:  globalSortAutoTargetMaxRows,
			wantWideParts: [2]int{50, 100},
		},
		{
			name:          "32GiB_host",
			hostRAMBytes:  32 << 30,
			minWideTarget: 1_000_000,
			maxWideTarget: 2_000_000,
			maxNarrowCap:  globalSortAutoTargetMaxRows,
			wantWideParts: [2]int{50, 100},
		},
		{
			name:           "64GiB_host",
			hostRAMBytes:   64 << 30,
			minWideTarget:  2_000_000,
			maxWideTarget:  4_096_000,
			maxNarrowCap:   globalSortAutoTargetMaxRows,
			wantWideParts:  [2]int{25, 50},
			checkHighRAMW3: true,
		},
		{
			name:           "128GiB_host",
			hostRAMBytes:   128 << 30,
			minWideTarget:  2_500_000,
			maxWideTarget:  4_096_000,
			maxNarrowCap:   globalSortAutoTargetMaxRows,
			wantWideParts:  [2]int{24, 48},
			checkHighRAMW3: true,
		},
		{
			name:           "384GiB_host",
			hostRAMBytes:   384 << 30,
			minWideTarget:  2_500_000,
			maxWideTarget:  4_096_000,
			maxNarrowCap:   globalSortAutoTargetMaxRows,
			wantWideParts:  [2]int{24, 48},
			checkHighRAMW3: true,
		},
	}

	prevWideTarget := 0
	for _, tc := range ramTiers {
		t.Run(tc.name, func(t *testing.T) {
			rawAuto := tc.hostRAMBytes / 4
			wideTarget := resolveAutoTargetMergedPartRowsWithInputs(rows100M, wideCols, 0, rawAuto)
			narrowTarget := resolveAutoTargetMergedPartRowsWithInputs(rows100M, narrowCols, 0, rawAuto)

			if wideTarget < tc.minWideTarget || wideTarget > tc.maxWideTarget {
				t.Fatalf("wideTarget=%d want in [%d, %d] (hostRAM=%d GiB, rawAuto=%d MiB, wideWorking=%d B/row)",
					wideTarget, tc.minWideTarget, tc.maxWideTarget, tc.hostRAMBytes>>30, rawAuto>>20, wideWorking)
			}
			if wideTarget < prevWideTarget {
				t.Fatalf("wideTarget regressed monotonically: %d < prev %d", wideTarget, prevWideTarget)
			}
			prevWideTarget = wideTarget

			if wideTarget > DefaultTargetMergedPartRows && wideTarget%globalSortAutoTargetGranuleAlignRows != 0 {
				t.Fatalf("wideTarget=%d not granule-aligned (multiple of %d)", wideTarget, globalSortAutoTargetGranuleAlignRows)
			}
			if narrowTarget > tc.maxNarrowCap {
				t.Fatalf("narrowTarget=%d exceeds cap %d", narrowTarget, tc.maxNarrowCap)
			}
			if narrowTarget < wideTarget {
				t.Fatalf("narrowTarget=%d < wideTarget=%d", narrowTarget, wideTarget)
			}
			estParts := (rows100M + wideTarget - 1) / wideTarget
			if estParts < tc.wantWideParts[0] || estParts > tc.wantWideParts[1] {
				t.Fatalf("estParts=%d want in [%d, %d] (wideTarget=%d)", estParts, tc.wantWideParts[0], tc.wantWideParts[1], wideTarget)
			}

			// Verify working set fits inside half the Phase-3 budget and the
			// per-worker ceiling so compaction does not OOM or prematurely split.
			phase3Budget := resolveGlobalSortPhase3AutoTotalBudgetBytes(rawAuto)
			maxPerWorker := resolveGlobalSortPhase3MaxPerWorkerBudgetBytes(phase3Budget)
			workingBytes := int64(wideTarget) * wideWorking
			if workingBytes > phase3Budget/2 || workingBytes > maxPerWorker {
				t.Fatalf("wideTarget=%d workingBytes=%d MiB exceeds budget (phase3/2=%d MiB, maxPerWorker=%d MiB)",
					wideTarget, workingBytes>>20, (phase3Budget/2)>>20, maxPerWorker>>20)
			}

			// On high-RAM hosts, verify Phase-3 worker sizing allocates enough
			// perWorkerBudget to hold a full consolidated wide bucket without
			// spurious external spill/splits.
			if tc.checkHighRAMW3 {
				workers, perWorker := resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
					0, estParts, 192, 0, rawAuto, wideCols, wideTarget,
				)
				if workers < 1 {
					t.Fatalf("high-RAM workers=%d want >= 1", workers)
				}
				if perWorker < workingBytes {
					t.Fatalf("high-RAM perWorker=%d MiB < workingBytes=%d MiB (workers=%d, target=%d)",
						perWorker>>20, workingBytes>>20, workers, wideTarget)
				}
				if int64(workers)*perWorker > phase3Budget {
					t.Fatalf("aggregate Phase-3 budget exceeded: %d * %d > %d", workers, perWorker, phase3Budget)
				}
			}
		})
	}

	// Verify smooth monotonicity across table sizes on a 384 GiB host.
	prevByRows := 0
	for _, rows := range []int{128_000, 500_000, 2_000_000, 10_000_000, 50_000_000, 99_997_497, 100_000_000, 500_000_000} {
		got := resolveAutoTargetMergedPartRowsWithInputs(rows, wideCols, 0, 96<<30)
		if got < prevByRows {
			t.Fatalf("target regressed with table size: rows=%d got=%d < prev=%d", rows, got, prevByRows)
		}
		if got > globalSortAutoTargetMaxRows {
			t.Fatalf("target=%d exceeds globalSortAutoTargetMaxRows=%d", got, globalSortAutoTargetMaxRows)
		}
		prevByRows = got
	}

	// Verify explicit memory budgets override host RAM strictly (fail-safe).
	if got := resolveAutoTargetMergedPartRowsWithInputs(rows100M, wideCols, 64<<10, 96<<30); got != DefaultTargetMergedPartRows {
		t.Fatalf("explicit 64KiB budget got=%d want %d", got, DefaultTargetMergedPartRows)
	}
	if got := resolveAutoTargetMergedPartRowsWithInputs(rows100M, wideCols, 256<<20, 96<<30); got != DefaultTargetMergedPartRows {
		t.Fatalf("explicit 256MiB budget got=%d want %d", got, DefaultTargetMergedPartRows)
	}
	if got := resolveAutoTargetMergedPartRowsWithInputs(rows100M, narrowCols, 2<<30, 96<<30); got > globalSortAutoTargetLowRAMMaxRows {
		t.Fatalf("explicit 2GiB budget narrow got=%d exceeds lowRAM cap %d", got, globalSortAutoTargetLowRAMMaxRows)
	}
	if got := resolveAutoTargetMergedPartRowsWithInputs(rows100M, wideCols, 16<<30, 512<<20); got < 2_500_000 {
		t.Fatalf("explicit 16GiB budget wide got=%d want >= 2.5M", got)
	}

	// Verify continuity and monotonicity of resolveGlobalSortPhase3MaxPerWorkerBudgetBytes.
	var prevCap int64
	for _, tb := range []int64{
		256 << 20, 512 << 20, 1 << 30, 2 << 30,
		maxGlobalSortPhase3AutoTotalBudgetBytes,
		3 << 30, (3 << 30) + (856 << 20), 4 << 30,
		6 << 30, 8 << 30, 12 << 30, 16 << 30, 32 << 30,
	} {
		got := resolveGlobalSortPhase3MaxPerWorkerBudgetBytes(tb)
		if got < prevCap {
			t.Fatalf("maxPerWorker regressed at totalBudget=%d: got=%d < prev=%d", tb, got, prevCap)
		}
		if got > maxGlobalSortPhase3VeryHighRAMPerWorkerBudgetBytes {
			t.Fatalf("maxPerWorker=%d exceeds veryHighRAM cap %d", got, maxGlobalSortPhase3VeryHighRAMPerWorkerBudgetBytes)
		}
		prevCap = got
	}
	if got := resolveGlobalSortPhase3MaxPerWorkerBudgetBytes(4 << 30); got != maxGlobalSortPhase3HighRAMPerWorkerBudgetBytes {
		t.Fatalf("maxPerWorker(4GiB)=%d want %d", got, maxGlobalSortPhase3HighRAMPerWorkerBudgetBytes)
	}
	if got := resolveGlobalSortPhase3MaxPerWorkerBudgetBytes(8 << 30); got != 4<<30 {
		t.Fatalf("maxPerWorker(8GiB)=%d want 4GiB", got)
	}
	if got := resolveGlobalSortPhase3MaxPerWorkerBudgetBytes(32 << 30); got != 8<<30 {
		t.Fatalf("maxPerWorker(32GiB)=%d want 8GiB", got)
	}

	// Overflow safety with huge totalRows.
	for _, huge := range []int{math.MaxInt / 2, math.MaxInt} {
		if got := resolveAutoTargetMergedPartRowsWithInputs(huge, wideCols, 0, 96<<30); got != globalSortAutoTargetMaxRows {
			t.Fatalf("huge totalRows=%d got=%d want %d", huge, got, globalSortAutoTargetMaxRows)
		}
	}
}

func TestGlobalSortMerge_AutoTargetPartSizingParityDeterminismAndSpill(t *testing.T) {
	ctx := context.Background()

	type rowTuple struct {
		counterID int64
		eventDate string
		userID    int64
		url       string
		note      string
	}

	const (
		numParts    = 12
		rowsPerPart = 512
		totalRows   = numParts * rowsPerPart
	)

	buildFixture := func(t *testing.T, name string, ordered bool) (*Collection, []rowTuple, func()) {
		t.Helper()
		dir := t.TempDir()
		d := openGlobalSortCompactTestDB(t, dir)
		mgr := NewCollectionManager(d)
		var sortKey []ColumnSortKey
		if ordered {
			sortKey = []ColumnSortKey{{Column: "CounterID"}, {Column: "EventDate"}, {Column: "UserID"}}
		}
		col := i6FastCompactBuildCollection(t, mgr, name, true, []i6FastCompactColSpec{
			{name: "CounterID", vt: string(ColumnStoreValueInt64)},
			{name: "EventDate", vt: string(ColumnStoreValueString), dict: true},
			{name: "UserID", vt: string(ColumnStoreValueInt64)},
			{name: "URL", vt: string(ColumnStoreValueString), dict: true},
			{name: "Note", vt: string(ColumnStoreValueString), dict: true, isNull: true},
		}, sortKey)

		want := make([]rowTuple, 0, totalRows)
		seq := 0
		for p := 0; p < numParts; p++ {
			ids := make([][]byte, rowsPerPart)
			docs := make([][]byte, rowsPerPart)
			for i := 0; i < rowsPerPart; i++ {
				seq++
				cid := int64(((seq * 37) + p*13) % 64)
				ed := fmt.Sprintf("2025-01-%02d", (seq%28)+1)
				uid := int64((seq * 97) % 10000)
				url := fmt.Sprintf("https://example.test/path/%03d/item?q=%02d", seq%120, seq%17)
				note := ""
				rec := map[string]any{
					"CounterID": cid,
					"EventDate": ed,
					"UserID":    uid,
					"URL":       url,
				}
				if seq%3 != 0 {
					note = fmt.Sprintf("note_%02d", seq%40)
					rec["Note"] = note
				} else {
					rec["Note"] = nil
				}
				raw, err := json.Marshal(rec)
				if err != nil {
					t.Fatalf("marshal: %v", err)
				}
				ids[i] = []byte(fmt.Sprintf("r-%06d", seq))
				docs[i] = raw
				want = append(want, rowTuple{
					counterID: cid,
					eventDate: ed,
					userID:    uid,
					url:       url,
					note:      note,
				})
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch(%d): %v", p, err)
			}
		}
		slices.SortFunc(want, func(a, b rowTuple) int {
			if a.counterID != b.counterID {
				if a.counterID < b.counterID {
					return -1
				}
				return 1
			}
			if a.eventDate != b.eventDate {
				if a.eventDate < b.eventDate {
					return -1
				}
				return 1
			}
			if a.userID != b.userID {
				if a.userID < b.userID {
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
			if a.note < b.note {
				return -1
			}
			if a.note > b.note {
				return 1
			}
			return 0
		})
		cleanup := func() {
			_ = mgr.Close()
			_ = d.Close()
		}
		return col, want, cleanup
	}

	projectedStringAt := func(col *ProjectedColumnSlice, r int) string {
		if col.Valid != nil && !col.Valid[r] {
			return ""
		}
		if len(col.Strings) > r {
			return col.Strings[r]
		}
		if len(col.DictCodes) > r {
			code := int(col.DictCodes[r])
			if code >= 0 && code < len(col.Dict) {
				return col.Dict[code]
			}
			if code >= 0 && code+1 < len(col.DictOffsets) {
				return string(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]])
			}
		}
		return ""
	}

	readAll := func(t *testing.T, col *Collection) []rowTuple {
		t.Helper()
		var (
			mu  sync.Mutex
			got []rowTuple
		)
		_, err := col.ScanProjectedColumnsParallel(
			ctx,
			[]string{"CounterID", "EventDate", "UserID", "URL", "Note"},
			ColumnarBatchScanOptions{Workers: 4},
			func(_ int, batch *ProjectedColumnBatch) error {
				cids := batch.Columns[0].Int64s
				eds := &batch.Columns[1]
				uids := batch.Columns[2].Int64s
				urls := &batch.Columns[3]
				notes := &batch.Columns[4]
				local := make([]rowTuple, batch.Rows)
				for r := 0; r < batch.Rows; r++ {
					local[r] = rowTuple{
						counterID: cids[r],
						eventDate: projectedStringAt(eds, r),
						userID:    uids[r],
						url:       projectedStringAt(urls, r),
						note:      projectedStringAt(notes, r),
					}
				}
				mu.Lock()
				got = append(got, local...)
				mu.Unlock()
				return nil
			},
		)
		if err != nil {
			t.Fatalf("ScanProjectedColumnsParallel: %v", err)
		}
		slices.SortFunc(got, func(a, b rowTuple) int {
			if a.counterID != b.counterID {
				if a.counterID < b.counterID {
					return -1
				}
				return 1
			}
			if a.eventDate != b.eventDate {
				if a.eventDate < b.eventDate {
					return -1
				}
				return 1
			}
			if a.userID != b.userID {
				if a.userID < b.userID {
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
			if a.note < b.note {
				return -1
			}
			if a.note > b.note {
				return 1
			}
			return 0
		})
		return got
	}

	// 1. Auto TargetMergedPartRows=0 on GlobalSortMerge (in-memory path).
	t.Run("global_sort_auto_inmem", func(t *testing.T) {
		col, want, cleanup := buildFixture(t, "auto_inmem", true)
		defer cleanup()

		stats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			GlobalSortMerge:      true,
			TargetMergedPartRows: 0,
		})
		if err != nil {
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
		if !stats.Compacted || stats.RowsCompacted != totalRows || stats.PartsAfter != 1 {
			t.Fatalf("unexpected stats: %+v (want compacted=true rows=%d partsAfter=1)", stats, totalRows)
		}
		got := readAll(t, col)
		if !slices.Equal(got, want) {
			t.Fatalf("row parity mismatch: got=%d want=%d", len(got), len(want))
		}
	})

	// 2. Auto TargetMergedPartRows=0 on GlobalSortMerge with tight explicit budget (forced spill).
	t.Run("global_sort_auto_tight_spill", func(t *testing.T) {
		col, want, cleanup := buildFixture(t, "auto_spill", true)
		defer cleanup()

		stats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts:             true,
			GlobalSortMerge:                  true,
			TargetMergedPartRows:             0,
			GlobalSortMergeMemoryBudgetBytes: 64 << 10,
		})
		if err != nil {
			t.Fatalf("ColumnStoreCompact(spill): %v", err)
		}
		if !stats.Compacted || stats.RowsCompacted != totalRows {
			t.Fatalf("unexpected spill stats: %+v", stats)
		}
		got := readAll(t, col)
		if !slices.Equal(got, want) {
			t.Fatalf("spill row parity mismatch: got=%d want=%d", len(got), len(want))
		}
	})

	// 3. Explicit TargetMergedPartRows > 0 is strictly respected.
	t.Run("explicit_target_honored", func(t *testing.T) {
		colSmall, wantSmall, cleanupSmall := buildFixture(t, "explicit_small", true)
		defer cleanupSmall()
		stSmall, err := colSmall.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			GlobalSortMerge:      true,
			TargetMergedPartRows: 1024,
		})
		if err != nil {
			t.Fatalf("compact(1024): %v", err)
		}
		colLarge, wantLarge, cleanupLarge := buildFixture(t, "explicit_large", true)
		defer cleanupLarge()
		stLarge, err := colLarge.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			GlobalSortMerge:      true,
			TargetMergedPartRows: 3072,
		})
		if err != nil {
			t.Fatalf("compact(3072): %v", err)
		}
		if stLarge.PartsAfter >= stSmall.PartsAfter {
			t.Fatalf("expected fewer parts with target=3072 (%d) than target=1024 (%d)", stLarge.PartsAfter, stSmall.PartsAfter)
		}
		if !slices.Equal(readAll(t, colSmall), wantSmall) || !slices.Equal(readAll(t, colLarge), wantLarge) {
			t.Fatalf("explicit target parity mismatch")
		}
	})

	// 4. Non-ordered InsertOnlyMerge with TargetMergedPartRows=0.
	t.Run("insert_only_merge_auto", func(t *testing.T) {
		col, want, cleanup := buildFixture(t, "insert_only_auto", false)
		defer cleanup()

		stats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			GlobalSortMerge:      false,
			TargetMergedPartRows: 0,
		})
		if err != nil {
			t.Fatalf("ColumnStoreCompact(insert-only): %v", err)
		}
		if !stats.Compacted || stats.RowsCompacted != totalRows {
			t.Fatalf("unexpected insert-only stats: %+v", stats)
		}
		partsAfter, err := col.InspectTypedColumnPartMetadata(ctx)
		if err != nil {
			t.Fatalf("InspectTypedColumnPartMetadata: %v", err)
		}
		if len(partsAfter) != 1 || partsAfter[0].Rows != totalRows {
			t.Fatalf("insert-only partsAfter=%+v want 1 part with %d rows", partsAfter, totalRows)
		}
		got := readAll(t, col)
		if !slices.Equal(got, want) {
			t.Fatalf("insert-only row parity mismatch: got=%d want=%d", len(got), len(want))
		}
	})
}

func totalTCASegmentBytesForDir(t testing.TB, dir string) (count int, totalBytes int64) {
	t.Helper()
	err := filepath.WalkDir(dir, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || filepath.Ext(d.Name()) != ".tca" {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		count++
		totalBytes += info.Size()
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir(%s): %v", dir, err)
	}
	return count, totalBytes
}

func TestGlobalSortMerge_LargerPartsReducePartCountAndDictBytes(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-part dictionary dedup sizing test in -short mode")
	}
	ctx := context.Background()

	// Build a multi-part dataset with repeated dictionary strings across parts
	// to verify that consolidating into fewer larger parts shrinks both part
	// count and total on-disk .tca bytes (via dictionary deduplication and
	// reduced per-part metadata overhead) while maintaining exact parity.
	const (
		inputParts  = 24
		rowsPerPart = 4096
		totalRows   = inputParts * rowsPerPart // 98,304 rows
	)

	// Pre-build realistic shared dictionary vocabularies across 4 string columns.
	vocabA := make([]string, 1500)
	vocabB := make([]string, 1200)
	vocabC := make([]string, 800)
	for i := range vocabA {
		vocabA[i] = fmt.Sprintf("https://service.example.invalid/category-%03d/article-%04d?ref=feed&lang=en", i%70, i)
	}
	for i := range vocabB {
		vocabB[i] = fmt.Sprintf("Headline Title Segment %04d — Topic Group %02d Summary Text", i, i%40)
	}
	for i := range vocabC {
		vocabC[i] = fmt.Sprintf("search query phrase term-%04d cluster-%02d", i, i%30)
	}

	buildAndCompact := func(t *testing.T, label string, targetRows int) (partsAfter int, tcaBytes int64, elapsed time.Duration, checksum int64) {
		t.Helper()
		dir := t.TempDir()
		d := openGlobalSortCompactTestDB(t, dir)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		col := i6FastCompactBuildCollection(t, mgr, "dataset_"+label, true, []i6FastCompactColSpec{
			{name: "k0", vt: string(ColumnStoreValueInt64)},
			{name: "k1", vt: string(ColumnStoreValueInt64)},
			{name: "m0", vt: string(ColumnStoreValueInt64)},
			{name: "s0", vt: string(ColumnStoreValueString), dict: true},
			{name: "s1", vt: string(ColumnStoreValueString), dict: true},
			{name: "s2", vt: string(ColumnStoreValueString), dict: true},
		}, []ColumnSortKey{{Column: "k0"}, {Column: "k1"}})

		seq := 0
		for p := 0; p < inputParts; p++ {
			ids := make([][]byte, rowsPerPart)
			docs := make([][]byte, rowsPerPart)
			for i := 0; i < rowsPerPart; i++ {
				seq++
				k0 := int64((seq*2654435761)>>16) % 1024
				k1 := int64(seq)
				m0 := int64(seq % 997)
				s0 := vocabA[(seq*7+p*13)%len(vocabA)]
				s1 := vocabB[(seq*11+p*5)%len(vocabB)]
				s2 := vocabC[(seq*13+p*3)%len(vocabC)]
				ids[i] = []byte(fmt.Sprintf("id-%07d", seq))
				docs[i] = []byte(fmt.Sprintf(`{"k0":%d,"k1":%d,"m0":%d,"s0":%q,"s1":%q,"s2":%q}`, k0, k1, m0, s0, s1, s2))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch(%s,%d): %v", label, p, err)
			}
		}

		t0 := time.Now()
		stats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts:   true,
			GlobalSortMerge:        true,
			TargetMergedPartRows:   targetRows,
			TypedColumnCompression: ColumnStoreTypedColumnCompressionAuto,
		})
		elapsed = time.Since(t0)
		if err != nil {
			t.Fatalf("ColumnStoreCompact(%s): %v", label, err)
		}
		if !stats.Compacted || stats.RowsCompacted != totalRows {
			t.Fatalf("unexpected stats(%s): %+v", label, stats)
		}
		if len(stats.SupersededRefs) > 0 {
			if _, err := col.ReclaimSupersededColumnAssets(ctx, stats.SupersededRefs); err != nil {
				t.Fatalf("ReclaimSupersededColumnAssets(%s): %v", label, err)
			}
		}

		projectedStrLen := func(col *ProjectedColumnSlice, r int) int {
			if col.Valid != nil && !col.Valid[r] {
				return 0
			}
			if len(col.Strings) > r {
				return len(col.Strings[r])
			}
			if len(col.DictCodes) > r {
				code := int(col.DictCodes[r])
				if code >= 0 && code < len(col.Dict) {
					return len(col.Dict[code])
				}
				if code >= 0 && code+1 < len(col.DictOffsets) {
					return int(col.DictOffsets[code+1] - col.DictOffsets[code])
				}
			}
			return 0
		}

		var (
			scanMu  sync.Mutex
			gotRows int
		)
		_, err = col.ScanProjectedColumnsParallel(
			ctx,
			[]string{"k0", "m0", "s0", "s1", "s2"},
			ColumnarBatchScanOptions{Workers: 4},
			func(_ int, batch *ProjectedColumnBatch) error {
				k0s := batch.Columns[0].Int64s
				m0s := batch.Columns[1].Int64s
				var localSum int64
				for r := 0; r < batch.Rows; r++ {
					l0 := projectedStrLen(&batch.Columns[2], r)
					l1 := projectedStrLen(&batch.Columns[3], r)
					l2 := projectedStrLen(&batch.Columns[4], r)
					localSum += k0s[r]*3 + m0s[r]*5 + int64(l0+l1+l2)
				}
				scanMu.Lock()
				checksum += localSum
				gotRows += batch.Rows
				scanMu.Unlock()
				return nil
			},
		)
		if err != nil {
			t.Fatalf("scan(%s): %v", label, err)
		}
		if gotRows != totalRows {
			t.Fatalf("scan(%s) rows=%d want %d", label, gotRows, totalRows)
		}

		_, tcaBytes = totalTCASegmentBytesForDir(t, dir)
		return stats.PartsAfter, tcaBytes, elapsed, checksum
	}

	smallParts, smallBytes, smallDur, smallSum := buildAndCompact(t, "small_8k", 8192)
	largeParts, largeBytes, largeDur, largeSum := buildAndCompact(t, "large_48k", 49152)
	autoParts, autoBytes, autoDur, autoSum := buildAndCompact(t, "auto_0", 0)

	t.Logf("small(target=8192):  parts=%d tca_bytes=%d elapsed=%v", smallParts, smallBytes, smallDur)
	t.Logf("large(target=49152): parts=%d tca_bytes=%d elapsed=%v (bytes delta=%.1f%%)",
		largeParts, largeBytes, largeDur, 100.0*float64(largeBytes-smallBytes)/float64(smallBytes))
	t.Logf("auto(target=0):      parts=%d tca_bytes=%d elapsed=%v (bytes delta=%.1f%%)",
		autoParts, autoBytes, autoDur, 100.0*float64(autoBytes-smallBytes)/float64(smallBytes))

	if smallSum != largeSum || smallSum != autoSum {
		t.Fatalf("checksum mismatch: small=%d large=%d auto=%d", smallSum, largeSum, autoSum)
	}
	if largeParts >= smallParts {
		t.Fatalf("expected consolidated parts (%d) < small parts (%d)", largeParts, smallParts)
	}
	if largeBytes >= smallBytes {
		t.Fatalf("expected consolidated .tca bytes (%d) < small-part .tca bytes (%d)", largeBytes, smallBytes)
	}
	if autoParts > largeParts {
		t.Fatalf("expected auto parts (%d) <= large parts (%d) for %d rows", autoParts, largeParts, totalRows)
	}
}

func BenchmarkGlobalSortCompactPartSizingComparison(b *testing.B) {
	ctx := context.Background()
	const (
		inputParts  = 24
		rowsPerPart = 4096
		totalRows   = inputParts * rowsPerPart
	)
	vocabA := make([]string, 1500)
	vocabB := make([]string, 1200)
	for i := range vocabA {
		vocabA[i] = fmt.Sprintf("https://service.example.invalid/cat-%03d/doc-%04d?ref=idx", i%70, i)
	}
	for i := range vocabB {
		vocabB[i] = fmt.Sprintf("Title Segment %04d Group %02d", i, i%40)
	}

	cases := []struct {
		name       string
		targetRows int
	}{
		{name: "SmallParts_8K", targetRows: 8192},
		{name: "MediumParts_32K", targetRows: 32768},
		{name: "AutoConsolidated", targetRows: 0},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var lastParts int
			var lastBytes int64
			for iter := 0; iter < b.N; iter++ {
				b.StopTimer()
				dir := b.TempDir()
				if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
					RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
				}); err != nil {
					b.Fatalf("SaveFormatConfig: %v", err)
				}
				d, err := backenddb.Open(backenddb.Options{
					Dir:                    dir,
					DisableBackgroundPrune: true,
				})
				if err != nil {
					b.Fatalf("backenddb.Open: %v", err)
				}
				mgr := NewCollectionManager(d)
				col := i6FastCompactBuildCollection(b, mgr, "bench_sizing", true, []i6FastCompactColSpec{
					{name: "k0", vt: string(ColumnStoreValueInt64)},
					{name: "k1", vt: string(ColumnStoreValueInt64)},
					{name: "s0", vt: string(ColumnStoreValueString), dict: true},
					{name: "s1", vt: string(ColumnStoreValueString), dict: true},
				}, []ColumnSortKey{{Column: "k0"}, {Column: "k1"}})
				seq := 0
				for p := 0; p < inputParts; p++ {
					ids := make([][]byte, rowsPerPart)
					docs := make([][]byte, rowsPerPart)
					for i := 0; i < rowsPerPart; i++ {
						seq++
						k0 := int64((seq*2654435761)>>16) % 1024
						k1 := int64(seq)
						ids[i] = []byte(fmt.Sprintf("id-%07d", seq))
						docs[i] = []byte(fmt.Sprintf(`{"k0":%d,"k1":%d,"s0":%q,"s1":%q}`, k0, k1, vocabA[(seq*7+p*13)%len(vocabA)], vocabB[(seq*11+p*5)%len(vocabB)]))
					}
					if _, err := col.InsertBatch(ids, docs); err != nil {
						b.Fatalf("InsertBatch: %v", err)
					}
				}
				b.StartTimer()
				stats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
					MergeInsertOnlyParts:   true,
					GlobalSortMerge:        true,
					TargetMergedPartRows:   tc.targetRows,
					TypedColumnCompression: ColumnStoreTypedColumnCompressionAuto,
				})
				b.StopTimer()
				if err != nil {
					b.Fatalf("ColumnStoreCompact: %v", err)
				}
				if len(stats.SupersededRefs) > 0 {
					_, _ = col.ReclaimSupersededColumnAssets(ctx, stats.SupersededRefs)
				}
				lastParts = stats.PartsAfter
				_, lastBytes = totalTCASegmentBytesForDir(b, dir)
				_ = mgr.Close()
				_ = d.Close()
			}
			b.ReportMetric(float64(lastParts), "parts")
			b.ReportMetric(float64(lastBytes), "tca_bytes")
			b.ReportMetric(float64(lastBytes)/float64(totalRows), "bytes/row")
		})
	}
}
