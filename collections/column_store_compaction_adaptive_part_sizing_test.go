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
		if got := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows, wideCols, 0, 96<<30, 16); got != DefaultTargetMergedPartRows {
			t.Fatalf("small table rows=%d got=%d want %d", rows, got, DefaultTargetMergedPartRows)
		}
	}

	// Fail-closed on zero/negative auto budget when no explicit budget is supplied.
	if got := resolveAutoTargetMergedPartRowsWithInputsAndProcs(100_000_000, wideCols, 0, 0, 16); got != DefaultTargetMergedPartRows {
		t.Fatalf("zero auto budget got=%d want %d", got, DefaultTargetMergedPartRows)
	}
	if got := resolveAutoTargetMergedPartRowsWithInputsAndProcs(100_000_000, wideCols, 0, -1, 16); got != DefaultTargetMergedPartRows {
		t.Fatalf("negative auto budget got=%d want %d", got, DefaultTargetMergedPartRows)
	}

	// Simulate host RAM tiers (rawAutoTotalBudget = hostRAM / 4) on a 100M-row
	// wide string-heavy table (20 string cols -> capped at 786,432 rows/part).
	const rows100M = 100_000_000
	ramTiers := []struct {
		name           string
		hostRAMBytes   int64
		maxProcs       int
		minWideTarget  int
		maxWideTarget  int
		maxNarrowCap   int
		wantWideParts  [2]int // [minParts, maxParts]
		checkHighRAMW3 bool
	}{
		{
			name:          "2GiB_small_vm",
			hostRAMBytes:  2 << 30,
			maxProcs:      2,
			minWideTarget: DefaultTargetMergedPartRows,
			maxWideTarget: 256_000,
			maxNarrowCap:  globalSortAutoTargetLowRAMMaxRows,
			wantWideParts: [2]int{390, 782},
		},
		{
			name:          "4GiB_small_vm",
			hostRAMBytes:  4 << 30,
			maxProcs:      2,
			minWideTarget: DefaultTargetMergedPartRows,
			maxWideTarget: 512_000,
			maxNarrowCap:  globalSortAutoTargetLowRAMMaxRows,
			wantWideParts: [2]int{195, 782},
		},
		{
			name:          "8GiB_vm",
			hostRAMBytes:  8 << 30,
			maxProcs:      4,
			minWideTarget: DefaultTargetMergedPartRows,
			maxWideTarget: 512_000,
			maxNarrowCap:  globalSortAutoTargetLowRAMMaxRows,
			wantWideParts: [2]int{195, 782},
		},
		{
			name:          "16GiB_vm",
			hostRAMBytes:  16 << 30,
			maxProcs:      8,
			minWideTarget: DefaultTargetMergedPartRows,
			maxWideTarget: 512_000,
			maxNarrowCap:  globalSortAutoTargetMaxRows,
			wantWideParts: [2]int{195, 782},
		},
		{
			name:          "32GB_vm_30_7GiB_memtotal",
			hostRAMBytes:  (30 << 30) + (750 << 20),
			maxProcs:      16,
			minWideTarget: 512_000,
			maxWideTarget: globalSortAutoTargetWideStringMaxRows,
			maxNarrowCap:  globalSortAutoTargetMaxRows,
			wantWideParts: [2]int{127, 196},
		},
		{
			name:          "32GiB_host",
			hostRAMBytes:  32 << 30,
			maxProcs:      16,
			minWideTarget: 512_000,
			maxWideTarget: globalSortAutoTargetWideStringMaxRows,
			maxNarrowCap:  globalSortAutoTargetMaxRows,
			wantWideParts: [2]int{127, 196},
		},
		{
			name:           "64GiB_host",
			hostRAMBytes:   64 << 30,
			maxProcs:       32,
			minWideTarget:  700_000,
			maxWideTarget:  globalSortAutoTargetWideStringMaxRows,
			maxNarrowCap:   globalSortAutoTargetMaxRows,
			wantWideParts:  [2]int{127, 144},
			checkHighRAMW3: true,
		},
		{
			name:           "128GiB_host",
			hostRAMBytes:   128 << 30,
			maxProcs:       64,
			minWideTarget:  700_000,
			maxWideTarget:  globalSortAutoTargetWideStringMaxRows,
			maxNarrowCap:   globalSortAutoTargetMaxRows,
			wantWideParts:  [2]int{127, 144},
			checkHighRAMW3: true,
		},
		{
			name:           "384GiB_host",
			hostRAMBytes:   384 << 30,
			maxProcs:       192,
			minWideTarget:  700_000,
			maxWideTarget:  globalSortAutoTargetWideStringMaxRows,
			maxNarrowCap:   globalSortAutoTargetMaxRows,
			wantWideParts:  [2]int{127, 144},
			checkHighRAMW3: true,
		},
	}

	prevWideTarget := 0
	for _, tc := range ramTiers {
		t.Run(tc.name, func(t *testing.T) {
			rawAuto := tc.hostRAMBytes / 4
			wideTarget := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, wideCols, 0, rawAuto, tc.maxProcs)
			narrowTarget := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, narrowCols, 0, rawAuto, tc.maxProcs)

			if wideTarget < tc.minWideTarget || wideTarget > tc.maxWideTarget {
				t.Fatalf("wideTarget=%d want in [%d, %d] (hostRAM=%d GiB, rawAuto=%d MiB, wideWorking=%d B/row)",
					wideTarget, tc.minWideTarget, tc.maxWideTarget, tc.hostRAMBytes>>30, rawAuto>>20, wideWorking)
			}
			// Check RAM-monotonicity at a fixed core count (tc.maxProcs varies
			// across tiers, e.g. 192c scales desiredParts to 128).
			wideTarget16c := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, wideCols, 0, rawAuto, 16)
			if wideTarget16c < prevWideTarget {
				t.Fatalf("wideTarget16c regressed monotonically: %d < prev %d", wideTarget16c, prevWideTarget)
			}
			prevWideTarget = wideTarget16c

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
			// perWorkerBudget to hold a full consolidated wide bucket (with
			// 1.5x splitThreshold skew headroom) without spurious external spills.
			if tc.checkHighRAMW3 {
				workers, perWorker := resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
					0, estParts, tc.maxProcs, 0, rawAuto, wideCols, wideTarget,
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
		got := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows, wideCols, 0, 96<<30, 192)
		if got < prevByRows {
			t.Fatalf("target regressed with table size: rows=%d got=%d < prev=%d", rows, got, prevByRows)
		}
		if got > globalSortAutoTargetWideStringMaxRows {
			t.Fatalf("target=%d exceeds globalSortAutoTargetWideStringMaxRows=%d", got, globalSortAutoTargetWideStringMaxRows)
		}
		prevByRows = got
	}

	// Verify explicit memory budgets override host RAM strictly (fail-safe).
	if got := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, wideCols, 64<<10, 96<<30, 16); got != DefaultTargetMergedPartRows {
		t.Fatalf("explicit 64KiB budget got=%d want %d", got, DefaultTargetMergedPartRows)
	}
	if got := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, wideCols, 256<<20, 96<<30, 16); got != DefaultTargetMergedPartRows {
		t.Fatalf("explicit 256MiB budget got=%d want %d", got, DefaultTargetMergedPartRows)
	}
	if got := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, narrowCols, 2<<30, 96<<30, 16); got > globalSortAutoTargetLowRAMMaxRows {
		t.Fatalf("explicit 2GiB budget narrow got=%d exceeds lowRAM cap %d", got, globalSortAutoTargetLowRAMMaxRows)
	}
	if got := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, wideCols, 16<<30, 512<<20, 16); got != globalSortAutoTargetWideStringMaxRows {
		t.Fatalf("explicit 16GiB budget wide got=%d want %d", got, globalSortAutoTargetWideStringMaxRows)
	}
	if got := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, narrowCols, 16<<30, 512<<20, 16); got < 2_500_000 {
		t.Fatalf("explicit 16GiB budget narrow got=%d want >= 2.5M", got)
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

	// Overflow safety with huge totalRows across narrow and wide schemas.
	for _, huge := range []int{math.MaxInt / 2, math.MaxInt} {
		if got := resolveAutoTargetMergedPartRowsWithInputsAndProcs(huge, narrowCols, 0, 96<<30, 192); got != globalSortAutoTargetMaxRows {
			t.Fatalf("huge totalRows=%d narrow got=%d want %d", huge, got, globalSortAutoTargetMaxRows)
		}
		if got := resolveAutoTargetMergedPartRowsWithInputsAndProcs(huge, wideCols, 0, 96<<30, 192); got != globalSortAutoTargetWideStringMaxRows {
			t.Fatalf("huge totalRows=%d wide got=%d want %d", huge, got, globalSortAutoTargetWideStringMaxRows)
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
				k0 := int64((int64(seq)*2654435761)>>16) % 1024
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

func makeSyntheticManifestRecordsForAutoWindowTest(t *testing.T, numGens, rowsPerGen int, physBytesPerGen, typedBytesPerGen int64) []columnManifestRecord {
	t.Helper()
	recs := make([]columnManifestRecord, 0, numGens*2)
	for g := 1; g <= numGens; g++ {
		physVal, err := encodeColumnManifestPartRecord(ColumnPreparedAsset{
			PartRole: ColumnManifestPartRoleBase,
			Rows:     rowsPerGen,
			Bytes:    physBytesPerGen,
			Reason:   string(ColumnPublishOperationInsert),
			Ref: ColumnAssetRef{
				Namespace:  "test",
				Kind:       ColumnAssetKindTCS1PartImage,
				Generation: uint64(g),
				PartID:     1,
				FileID:     1,
				Length:     physBytesPerGen,
				Checksum:   uint32(g),
			},
		})
		if err != nil {
			t.Fatalf("encode phys part gen=%d: %v", g, err)
		}
		recs = append(recs, columnManifestRecord{
			key:   append(append([]byte(nil), columnManifestPartRecordPrefixBytes...), []byte(fmt.Sprintf("%08d-1", g))...),
			value: physVal,
		})
		if typedBytesPerGen > 0 {
			typedVal, err := encodeColumnManifestPartRecord(ColumnPreparedAsset{
				PartRole: ColumnManifestPartRoleBase,
				Rows:     rowsPerGen,
				Bytes:    typedBytesPerGen,
				Reason:   string(ColumnPublishOperationInsert),
				Ref: ColumnAssetRef{
					Namespace:  "test",
					Kind:       ColumnAssetKindTCS1TypedColumnPart,
					Generation: uint64(g),
					PartID:     2,
					FileID:     1,
					Length:     typedBytesPerGen,
					Checksum:   uint32(g + 10000),
				},
			})
			if err != nil {
				t.Fatalf("encode typed part gen=%d: %v", g, err)
			}
			recs = append(recs, columnManifestRecord{
				key:   append(append([]byte(nil), columnManifestPartRecordPrefixBytes...), []byte(fmt.Sprintf("%08d-2", g))...),
				value: typedVal,
			})
		}
	}
	return recs
}

func TestInsertOnlyAutoWindowPlan_MaterializerAndMemoryBudgetBounds(t *testing.T) {
	// 1. Fallback materializer (!useCompactBucketMerge): 16-column int64 table
	// on a 2 GiB host (rawAuto = 512 MiB) MUST retain conservative
	// DefaultTargetMergedPartRows instead of enlarging to 512K rows, and MUST
	// bound each automatic window by estimateInsertOnlyDeclaredWindowMemoryBytes.
	cols16 := makeAdaptiveSizingTestSchema(16, 0)
	const rawAuto2GiB = 512 << 20
	targetFB, maxMemFB, estFB := resolveInsertOnlyAutoWindowPlanParamsWithInputs(100_000_000, cols16, false, 0, rawAuto2GiB)
	if targetFB != DefaultTargetMergedPartRows {
		t.Fatalf("fallback 16-col 2GiB targetRows=%d want %d", targetFB, DefaultTargetMergedPartRows)
	}
	if maxMemFB != rawAuto2GiB {
		t.Fatalf("fallback 16-col 2GiB maxWindowMemBytes=%d want %d", maxMemFB, rawAuto2GiB)
	}
	// On a 2 GiB host (512 MiB budget), even 128K rows of 16-col declared values
	// exceeds 512 MiB (~586 MiB), so automatic window grouping must stop adding
	// generations before exceeding maxMemFB.
	recs16 := makeSyntheticManifestRecordsForAutoWindowTest(t, 10, 20_000, 256<<10, 512<<10)
	wins16, hasMut, err := planInsertOnlyCompactionMergeWindowsWithRecompressAndBudget(recs16, targetFB, false, nil, maxMemFB, estFB)
	if err != nil || hasMut {
		t.Fatalf("plan 16-col fallback windows: err=%v hasMut=%v", err, hasMut)
	}
	if len(wins16) < 2 {
		t.Fatalf("expected 16-col fallback 10x20K parts under 512MiB budget to split across >=2 windows, got %v", wins16)
	}
	for wi, win := range wins16 {
		winRows := len(win) * 20_000
		winInputBytes := int64(len(win)) * (768 << 10)
		if winEst := estFB(winRows, winInputBytes); winEst > maxMemFB {
			t.Fatalf("16-col fallback window %d (%d gens, %d rows) est=%d MiB exceeds budget=%d MiB",
				wi, len(win), winRows, winEst>>20, maxMemFB>>20)
		}
	}

	// Wide 105-column fallback table under a 2 GiB host (512 MiB auto budget):
	// (a) 20K-row parts already exceed 512 MiB each in columnDeclaredValue slabs,
	//     so the planner must refuse to merge them into an OOM window.
	// (b) 5K-row parts (~150 MiB each) must split cleanly into bounded windows
	//     each <= 512 MiB instead of merging up to 128K rows.
	wide105 := makeAdaptiveSizingTestSchema(105, 20)
	targetWideFB, maxMemWideFB, estWideFB := resolveInsertOnlyAutoWindowPlanParamsWithInputs(200_000, wide105, false, 0, rawAuto2GiB)
	if targetWideFB != DefaultTargetMergedPartRows {
		t.Fatalf("fallback wide105 targetRows=%d want %d", targetWideFB, DefaultTargetMergedPartRows)
	}
	oversizedWideRecs := makeSyntheticManifestRecordsForAutoWindowTest(t, 4, 20_000, 1<<20, 4<<20)
	oversizedWideWins, hasMut, err := planInsertOnlyCompactionMergeWindowsWithRecompressAndBudget(oversizedWideRecs, targetWideFB, false, nil, maxMemWideFB, estWideFB)
	if err != nil || hasMut {
		t.Fatalf("plan oversized wide fallback windows: err=%v hasMut=%v", err, hasMut)
	}
	if len(oversizedWideWins) != 0 {
		t.Fatalf("expected oversized wide fallback parts (>512MiB each) not to merge, got %v", oversizedWideWins)
	}
	// Over-budget recompression singleton must return an explicit error rather than
	// enqueueing an oversized window, AND must not discard runnable sibling windows.
	if _, _, err := planInsertOnlyCompactionMergeWindowsWithRecompressAndBudget(oversizedWideRecs, targetWideFB, true, nil, maxMemWideFB, estWideFB); err == nil {
		t.Fatalf("expected over-budget recompression singleton to return error")
	}
	mixedRecs := makeSyntheticManifestRecordsForAutoWindowTest(t, 2, 5_000, 256<<10, 1<<20)
	oversizedGen3, err := encodeColumnManifestPartRecord(ColumnPreparedAsset{
		PartRole: ColumnManifestPartRoleBase,
		Rows:     20_000,
		Bytes:    1 << 20,
		Reason:   string(ColumnPublishOperationInsert),
		Ref: ColumnAssetRef{
			Namespace:  "test",
			Kind:       ColumnAssetKindTCS1PartImage,
			Generation: 3,
			PartID:     1,
			FileID:     1,
			Length:     1 << 20,
			Checksum:   30003,
		},
	})
	if err != nil {
		t.Fatalf("encode oversized gen=3: %v", err)
	}
	mixedRecs = append(mixedRecs, columnManifestRecord{
		key:   append(append([]byte(nil), columnManifestPartRecordPrefixBytes...), []byte("00000003-1")...),
		value: oversizedGen3,
	})
	mixedWins, blockedGens, hasMutMixed, errMixed := planInsertOnlyCompactionMergeWindowsWithBlocked(
		mixedRecs,
		targetWideFB,
		true,
		func(gen uint64) (bool, error) { return gen == 3, nil },
		maxMemWideFB,
		estWideFB,
	)
	if errMixed != nil || hasMutMixed || len(mixedWins) != 1 || len(mixedWins[0]) != 2 || len(blockedGens) != 1 || blockedGens[0] != 3 {
		t.Fatalf("expected runnable window [[1 2]] and blocked=[3], got wins=%v blocked=%v hasMut=%v err=%v", mixedWins, blockedGens, hasMutMixed, errMixed)
	}
	// Cgroup-aware auto budget caps insert-only worker selection below host RAM.
	cgBudget := resolveGlobalSortRawAutoTotalBudgetBytesWithInputs(96<<30, 8<<30)
	if got := resolveInsertOnlyMergeWindowWorkers(8, 4, 1<<30, cgBudget); got != 2 {
		t.Fatalf("cgroup-capped workers=%d want 2 (budget=%d MiB)", got, cgBudget>>20)
	}

	wideRecs := makeSyntheticManifestRecordsForAutoWindowTest(t, 10, 5_000, 256<<10, 1<<20)
	wideWindows, hasMut, err := planInsertOnlyCompactionMergeWindowsWithRecompressAndBudget(wideRecs, targetWideFB, false, nil, maxMemWideFB, estWideFB)
	if err != nil || hasMut {
		t.Fatalf("plan wide fallback windows: err=%v hasMut=%v", err, hasMut)
	}
	if len(wideWindows) < 2 {
		t.Fatalf("expected wide fallback 10x5K parts under 512MiB budget to split across >=2 windows, got %v", wideWindows)
	}
	for wi, win := range wideWindows {
		winRows := len(win) * 5_000
		winInputBytes := int64(len(win)) * ((256 << 10) + (1 << 20))
		winEst := estWideFB(winRows, winInputBytes)
		if winEst > maxMemWideFB {
			t.Fatalf("fallback window %d (%d gens, %d rows) est=%d MiB exceeds budget=%d MiB",
				wi, len(win), winRows, winEst>>20, maxMemWideFB>>20)
		}
	}

	// 2. Compact-bucket materializer (useCompactBucketMerge=true): enlarges
	// targetRows on high-RAM hosts, AND stops adding generations before
	// exceeding explicit WindowMemoryBudgetBytes when input assets are large.
	const tightExplicitBudget int64 = 128 << 20
	targetCB, maxMemCB, estCB := resolveInsertOnlyAutoWindowPlanParamsWithInputs(10_000_000, cols16, true, tightExplicitBudget, 96<<30)
	if maxMemCB != tightExplicitBudget {
		t.Fatalf("compact-bucket explicit maxMem=%d want %d", maxMemCB, tightExplicitBudget)
	}
	// Each 16K-row part has 12 MiB of input assets -> 3x asset expansion alone is
	// 36 MiB/part, so 4 parts (>144 MiB) would exceed 128 MiB even though 4*16K=64K <= targetCB.
	largeAssetRecs := makeSyntheticManifestRecordsForAutoWindowTest(t, 8, 16_000, 2<<20, 10<<20)
	cbWindows, hasMut, err := planInsertOnlyCompactionMergeWindowsWithRecompressAndBudget(largeAssetRecs, targetCB, false, nil, maxMemCB, estCB)
	if err != nil || hasMut {
		t.Fatalf("plan compact-bucket windows: err=%v hasMut=%v", err, hasMut)
	}
	if len(cbWindows) < 2 {
		t.Fatalf("expected compact-bucket auto windows with large assets under 128MiB budget to split across >=2 windows, got %v", cbWindows)
	}
	for wi, win := range cbWindows {
		winRows := len(win) * 16_000
		winInputBytes := int64(len(win)) * (12 << 20)
		winEst := estCB(winRows, winInputBytes)
		if winEst > maxMemCB {
			t.Fatalf("compact-bucket window %d (%d gens, %d rows) est=%d MiB exceeds budget=%d MiB",
				wi, len(win), winRows, winEst>>20, maxMemCB>>20)
		}
	}

	// 3. End-to-end collection with a row-owned column (!useCompactBucketMerge)
	// and tight WindowMemoryBudgetBytes: verifies automatic planning stays within
	// the budget and preserves exact row parity.
	ctx := context.Background()
	dir := t.TempDir()
	d := openGlobalSortCompactTestDB(t, dir)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	meta := &CollectionMeta{
		Name: "fallback_row_owned_auto_budget",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Columns: []ColumnStoreColumn{
					{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "v", Path: "v", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerRowAsset},
					{Name: "tag", Path: "tag", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	const (
		numBatches    = 8
		rowsPerBatch  = 500
		totalFallback = numBatches * rowsPerBatch
	)
	var wantSum int64
	seq := 0
	for b := 0; b < numBatches; b++ {
		ids := make([][]byte, rowsPerBatch)
		docs := make([][]byte, rowsPerBatch)
		for i := 0; i < rowsPerBatch; i++ {
			seq++
			wantSum += int64(seq)
			ids[i] = []byte(fmt.Sprintf("fb-%06d", seq))
			docs[i] = []byte(fmt.Sprintf(`{"k":%d,"v":%d,"tag":"t-%02d"}`, seq, seq*2, seq%25))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%d): %v", b, err)
		}
	}

	// Budget sized so ~2 batches (~1000 rows) fit per window in columnDeclaredValue
	// slabs, forcing multiple bounded windows instead of collapsing all 8 batches.
	perTwoBatchEst := estimateInsertOnlyDeclaredWindowMemoryBytes(rowsPerBatch*2, 3, 64<<10)
	tightFallbackBudget := perTwoBatchEst + (perTwoBatchEst / 4)

	state, closeState, err := col.loadColumnStoreCompactionState(ctx)
	if err != nil {
		t.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	plannedWins, hasMut, err := col.planInsertOnlyCompactionMergeWindowsForState(state, ColumnStoreCompactOptions{
		MergeInsertOnlyParts:    true,
		TargetMergedPartRows:    0,
		WindowMemoryBudgetBytes: tightFallbackBudget,
	})
	closeState()
	if err != nil || hasMut {
		t.Fatalf("planInsertOnlyCompactionMergeWindowsForState: err=%v hasMut=%v", err, hasMut)
	}
	if len(plannedWins) < 2 {
		t.Fatalf("expected tight fallback budget (%d B) to split 8 batches across >=2 windows, got %v", tightFallbackBudget, plannedWins)
	}

	stats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts:    true,
		TargetMergedPartRows:    0,
		WindowMemoryBudgetBytes: tightFallbackBudget,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(fallback tight budget): %v", err)
	}
	if !stats.Compacted || stats.RowsCompacted != totalFallback {
		t.Fatalf("unexpected fallback compact stats: %+v", stats)
	}
	var gotSum int64
	var gotRows int
	var sumMu sync.Mutex
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"k"}, ColumnarBatchScanOptions{Workers: 2}, func(_ int, batch *ProjectedColumnBatch) error {
		var local int64
		for _, v := range batch.Columns[0].Int64s {
			local += v
		}
		sumMu.Lock()
		gotSum += local
		gotRows += batch.Rows
		sumMu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatalf("scan fallback: %v", err)
	}
	if gotRows != totalFallback || gotSum != wantSum {
		t.Fatalf("fallback parity mismatch: rows=%d want %d, sum=%d want %d", gotRows, totalFallback, gotSum, wantSum)
	}
}

func TestResolveGlobalSortDiskPhase3Workers_ExplicitBudgetAutoTarget(t *testing.T) {
	// 32 int64 columns under an explicit 2 GiB budget with automatic targetRows
	// (~512K rows): disk-backed Phase-3 concurrency must be capped using the
	// schema-and-target estimate instead of giving 32 workers 64 MiB each.
	cols32 := make([]ColumnStoreColumn, 32)
	for i := range cols32 {
		cols32[i] = ColumnStoreColumn{
			Name:      fmt.Sprintf("i%02d", i),
			Path:      fmt.Sprintf("i%02d", i),
			ValueType: ColumnStoreValueInt64,
			Owner:     TypedStorageOwnerColumnPart,
		}
	}
	const budget2GiB int64 = 2 << 30
	target32 := resolveAutoTargetMergedPartRowsWithInputs(100_000_000, cols32, budget2GiB, 0)
	if target32 < 256_000 || target32 > globalSortAutoTargetLowRAMMaxRows {
		t.Fatalf("target32=%d want in [256K, %d]", target32, globalSortAutoTargetLowRAMMaxRows)
	}
	perWorkerNeed := estimateGlobalSortExplicitAutoBucketWorkerTargetBytes(cols32, target32)
	wAuto, perWAuto := resolveGlobalSortDiskPhase3BucketWorkersAndBudgetForSchemaWithInputs(
		budget2GiB, 64, 64, 0, 96<<30, cols32, target32, true,
	)
	if wAuto >= 16 {
		t.Fatalf("expected disk-backed explicit-budget auto-target workers (%d) < 16 (avoiding 32x64MiB thrashing)", wAuto)
	}
	if perWAuto < perWorkerNeed {
		t.Fatalf("perWorkerBudget=%d MiB < perWorkerNeed=%d MiB (workers=%d)", perWAuto>>20, perWorkerNeed>>20, wAuto)
	}
	if int64(wAuto)*perWAuto > budget2GiB {
		t.Fatalf("aggregate budget exceeded: %d * %d > %d", wAuto, perWAuto, budget2GiB)
	}

	// Wide 105-column table with explicit 16 GiB budget + automatic targetRows.
	wide105 := makeAdaptiveSizingTestSchema(105, 20)
	const budget16GiB int64 = 16 << 30
	target105 := resolveAutoTargetMergedPartRowsWithInputs(100_000_000, wide105, budget16GiB, 0)
	need105 := estimateGlobalSortExplicitAutoBucketWorkerTargetBytes(wide105, target105)
	w105, perW105 := resolveGlobalSortDiskPhase3BucketWorkersAndBudgetForSchemaWithInputs(
		budget16GiB, 32, 192, 0, 96<<30, wide105, target105, true,
	)
	if w105 < 1 || w105 > 8 {
		t.Fatalf("wide105 explicit 16GiB auto workers=%d want in [1, 8]", w105)
	}
	if perW105 < need105 {
		t.Fatalf("wide105 explicit 16GiB perWorker=%d MiB < need=%d MiB", perW105>>20, need105>>20)
	}
	if int64(w105)*perW105 > budget16GiB {
		t.Fatalf("wide105 aggregate budget exceeded: %d * %d > %d", w105, perW105, budget16GiB)
	}

	// Explicit TargetMergedPartRows (autoTarget=false) preserves legacy explicit
	// budget concurrency behavior verbatim.
	wExp, perWExp := resolveGlobalSortDiskPhase3BucketWorkersAndBudgetForSchemaWithInputs(
		256<<20, 200, 192, 0, 96<<30, wide105, 256_000, false,
	)
	if wExp != 4 || perWExp != 64<<20 {
		t.Fatalf("explicit targetRows (autoTarget=false) got (workers=%d, perWorker=%d), want (4, 64MiB)", wExp, perWExp)
	}

	// Explicit workersOverride > 0 is always honored verbatim even with autoTarget=true.
	wOv, perWOv := resolveGlobalSortDiskPhase3BucketWorkersAndBudgetForSchemaWithInputs(
		budget2GiB, 64, 64, 16, 96<<30, cols32, target32, true,
	)
	if wOv != 16 || perWOv != budget2GiB/16 {
		t.Fatalf("workersOverride=16 got (workers=%d, perWorker=%d), want (16, %d)", wOv, perWOv, budget2GiB/16)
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
						k0 := int64((int64(seq)*2654435761)>>16) % 1024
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

func TestInsertOnlyAutoTarget_ConsolidatesOver128KRows(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping >128k automatic compaction test in short mode")
	}
	ctx := context.Background()
	dir := t.TempDir()
	d := openGlobalSortCompactTestDB(t, dir)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	col := i6FastCompactBuildCollection(t, mgr, "auto_over_128k", true, []i6FastCompactColSpec{
		{name: "k0", vt: string(ColumnStoreValueInt64)},
		{name: "k1", vt: string(ColumnStoreValueInt64)},
	}, nil)

	const (
		inputParts  = 4
		rowsPerPart = 35_000
		totalRows   = inputParts * rowsPerPart // 140,000 > 128,000
	)
	seq := 0
	for p := 0; p < inputParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			seq++
			ids[i] = []byte(fmt.Sprintf("id-%07d", seq))
			docs[i] = []byte(fmt.Sprintf(`{"k0":%d,"k1":%d}`, int64(seq%1024), int64(seq)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(part=%d): %v", p, err)
		}
	}
	// Automatic TargetMergedPartRows=0 keeps targetRows=128,000 for 140,000
	// total rows (merging 3x35k -> 105k and leaving 35k), while a 20M-row table
	// scales targetRows above 128,000 across all CPU core counts (up to
	// globalSortAutoTargetMaxDesiredParts=128).
	cols := []ColumnStoreColumn{
		{Name: "k0", ValueType: ColumnStoreValueInt64},
		{Name: "k1", ValueType: ColumnStoreValueInt64},
	}
	autoTargetLarge := resolveAutoTargetMergedPartRowsWithInputs(20_000_000, cols, 1<<30, 0)
	if autoTargetLarge <= DefaultTargetMergedPartRows {
		t.Fatalf("autoTargetLarge=%d want > %d", autoTargetLarge, DefaultTargetMergedPartRows)
	}
	largeRecs := makeSyntheticManifestRecordsForAutoWindowTest(t, inputParts, rowsPerPart, 16<<10, 16<<10)
	largeWins, hasMut, err := planInsertOnlyCompactionMergeWindowsWithRecompressAndBudget(
		largeRecs,
		autoTargetLarge,
		false,
		nil,
		1<<30,
		func(rows int, inputAssetBytes int64) int64 {
			return estimateInsertOnlyCompactBucketWindowMemoryBytes(rows, cols, inputAssetBytes)
		},
	)
	if err != nil || hasMut || len(largeWins) != 1 || len(largeWins[0]) != inputParts {
		t.Fatalf("expected 1 window of %d gens for autoTargetLarge=%d, got wins=%v hasMut=%v err=%v",
			inputParts, autoTargetLarge, largeWins, hasMut, err)
	}

	stats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts:    true,
		WindowMemoryBudgetBytes: 1 << 30,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(auto): %v", err)
	}
	if !stats.Compacted || stats.RowsCompacted != totalRows {
		t.Fatalf("unexpected auto compact stats: %+v (want compacted=true rows=%d)", stats, totalRows)
	}
	partsAuto, err := col.InspectTypedColumnPartMetadata(ctx)
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata(auto): %v", err)
	}
	if len(partsAuto) != 2 || partsAuto[0].Rows != 105_000 || partsAuto[1].Rows != 35_000 {
		t.Fatalf("partsAuto=%+v want [105000, 35000]", partsAuto)
	}

	// Consolidate the same 140,000 rows using autoTargetLarge (>128,000) to
	// verify end-to-end publication and readback of a >128,000-row part.
	stats, err = col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts:    true,
		TargetMergedPartRows:    autoTargetLarge,
		WindowMemoryBudgetBytes: 1 << 30,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(autoTargetLarge=%d): %v", autoTargetLarge, err)
	}
	if !stats.Compacted || stats.RowsCompacted != totalRows {
		t.Fatalf("unexpected compact stats: %+v (want compacted=true rows=%d)", stats, totalRows)
	}
	partsAfter, err := col.InspectTypedColumnPartMetadata(ctx)
	if err != nil {
		t.Fatalf("InspectTypedColumnPartMetadata: %v", err)
	}
	if len(partsAfter) != 1 || partsAfter[0].Rows != totalRows {
		t.Fatalf("partsAfter=%+v want 1 part with %d rows (totalRows=%d > 128000)", partsAfter, totalRows, totalRows)
	}
	metaRes, err := col.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
		{Op: ColumnMetadataAggCountStar},
		{Op: ColumnMetadataAggMin, Column: "k1"},
		{Op: ColumnMetadataAggMax, Column: "k1"},
	})
	if err != nil {
		t.Fatalf("QueryColumnMetadataAggregates: %v", err)
	}
	if metaRes.Values[0].Int64 != totalRows || metaRes.Values[1].Int64 != 1 || metaRes.Values[2].Int64 != totalRows {
		t.Fatalf("unexpected post-compaction aggregates: %+v", metaRes.Values)
	}
}

func TestResolveGlobalSortSplitThreshold_AutoCeilingClamp(t *testing.T) {
	wideCols := makeAdaptiveSizingTestSchema(30, globalSortAutoTargetWideStringColsThreshold)
	medCols := makeAdaptiveSizingTestSchema(10, globalSortAutoTargetMediumStringColsThreshold)
	narrowCols := makeAdaptiveSizingTestSchema(6, 1)

	// 1. Automatic wide-string target at ceiling preserves 1.5x quantile-skew
	//    headroom ((wideTarget * 3) / 2 = 1,179,648) so a bucket slightly above
	//    wideTarget is not chopped into (wideTarget, tiny tail).
	wideTarget := int(globalSortAutoTargetWideStringMaxRows)
	wantWideST := (wideTarget * 3) / 2
	wideST := resolveGlobalSortSplitThreshold(wideTarget, true, wideCols)
	if wideST != wantWideST {
		t.Fatalf("auto wide splitThreshold=%d want %d", wideST, wantWideST)
	}
	if emit := compactSortBucketEmitRows(wideTarget+1, wideST, wideTarget); emit != wideTarget+1 {
		t.Fatalf("compactSortBucketEmitRows(wideTarget+1)=%d want %d (must not fragment into 1-row tail)", emit, wideTarget+1)
	}
	if emit := compactSortBucketEmitRows(wideST, wideST, wideTarget); emit != wideST {
		t.Fatalf("compactSortBucketEmitRows(wideST)=%d want %d (within 1.5x skew headroom)", emit, wideST)
	}
	// 2. A bucket exceeding 1.5x headroom (wideST+1) must still split cleanly.
	if emit := compactSortBucketEmitRows(wideST+1, wideST, wideTarget); emit != wideTarget {
		t.Fatalf("compactSortBucketEmitRows(wideST+1)=%d want %d (must split above 1.5x ceiling)", emit, wideTarget)
	}

	// 3. Automatic medium-string target at ceiling preserves 1.5x skew headroom.
	medTarget := int(globalSortAutoTargetMediumStringMaxRows)
	wantMedST := (medTarget * 3) / 2
	medST := resolveGlobalSortSplitThreshold(medTarget, true, medCols)
	if medST != wantMedST {
		t.Fatalf("auto med splitThreshold=%d want %d", medST, wantMedST)
	}
	if emit := compactSortBucketEmitRows(medTarget+1, medST, medTarget); emit != medTarget+1 {
		t.Fatalf("compactSortBucketEmitRows(medTarget+1)=%d want %d (must not fragment)", emit, medTarget+1)
	}
	if emit := compactSortBucketEmitRows(medST+1, medST, medTarget); emit != medTarget {
		t.Fatalf("compactSortBucketEmitRows(medST+1)=%d want %d (must split above 1.5x ceiling)", emit, medTarget)
	}

	// 4. Oversized automatic targets (targetRows > wideMaxRows) still clamp
	//    splitThreshold down to max(targetRows, (wideMaxRows*3)/2).
	overMid := wideTarget + 100_000
	if got := resolveGlobalSortSplitThreshold(overMid, true, wideCols); got != wantWideST {
		t.Fatalf("auto oversized-mid splitThreshold=%d want %d", got, wantWideST)
	}
	overLarge := wideTarget * 2
	if got := resolveGlobalSortSplitThreshold(overLarge, true, wideCols); got != overLarge {
		t.Fatalf("auto oversized-large splitThreshold=%d want %d", got, overLarge)
	}

	// 5. Explicit caller targets (autoTarget == false) preserve (targetRows*3)/2
	//    uncapped even on wide schemas.
	if got := resolveGlobalSortSplitThreshold(wideTarget, false, wideCols); got != wantWideST {
		t.Fatalf("explicit wide splitThreshold=%d want %d", got, wantWideST)
	}
	wantExplicitLarge := (overLarge * 3) / 2
	if got := resolveGlobalSortSplitThreshold(overLarge, false, wideCols); got != wantExplicitLarge {
		t.Fatalf("explicit oversized wide splitThreshold=%d want %d", got, wantExplicitLarge)
	}

	// 6. Automatic target well below ceiling preserves 1.5x skew headroom.
	const smallTarget = 256_000
	if got := resolveGlobalSortSplitThreshold(smallTarget, true, narrowCols); got != (smallTarget*3)/2 {
		t.Fatalf("auto small splitThreshold=%d want %d", got, (smallTarget*3)/2)
	}

	// 7. Edge cases: non-positive and tiny targets.
	if got := resolveGlobalSortSplitThreshold(0, true, wideCols); got != 1 {
		t.Fatalf("zero target splitThreshold=%d want 1", got)
	}
	if got := resolveGlobalSortSplitThreshold(1, true, wideCols); got != 2 {
		t.Fatalf("tiny target=1 splitThreshold=%d want 2", got)
	}
}

func TestCompactSortBucketShouldSplit_SkewedWideDictByteGuard(t *testing.T) {
	makeCols := func(n int) []ColumnStoreColumn {
		cols := make([]ColumnStoreColumn, n)
		for i := range cols {
			cols[i] = ColumnStoreColumn{Name: fmt.Sprintf("s%02d", i), ValueType: ColumnStoreValueString}
		}
		return cols
	}
	wideCols := makeCols(globalSortAutoTargetWideStringColsThreshold)
	wideTarget := int(globalSortAutoTargetWideStringMaxRows)
	wideST := resolveGlobalSortSplitThreshold(wideTarget, true, wideCols)

	makeBucket := func(rows, entries, arenaBytes int) *compactSortBucket {
		b := &compactSortBucket{
			rows: rows,
			cols: make([]compactBucketColumn, 1),
		}
		b.cols[0].spec = wideCols[0]
		b.cols[0].strDict.offsets = make([]uint32, entries+1)
		b.cols[0].strDict.arena = make([]byte, arenaBytes)
		return b
	}

	// 1. Low-cardinality skewed bucket (targetRows < rows <= 1.5*maxRows): stays unsplit.
	lowCard := makeBucket(wideTarget+100_000, 64, 4<<10)
	wantLowEst := int64(12 + 36 + len(wideCols[0].Name) + 4*64 + (4 << 10))
	if got := estimateCompactSortBucketDictSectionBytes(lowCard); got != wantLowEst {
		t.Fatalf("lowCard dict estimate=%d want %d", got, wantLowEst)
	}
	if compactSortBucketShouldSplit(lowCard, wideST, wideTarget) {
		t.Fatalf("low-cardinality skewed bucket must preserve 1.5x headroom and stay unsplit")
	}

	// 2. High-cardinality skewed bucket (targetRows < rows <= 1.5*maxRows): splits at limit.
	highCard := makeBucket(wideTarget+100_000, 1024, 64<<10)
	highEst := estimateCompactSortBucketDictSectionBytes(highCard)
	if compactSortBucketShouldSplitWithLimit(highCard, wideST, wideTarget, highEst+1) {
		t.Fatalf("skewed bucket strictly below dict limit (est=%d limit=%d) must not split", highEst, highEst+1)
	}
	if !compactSortBucketShouldSplitWithLimit(highCard, wideST, wideTarget, highEst) {
		t.Fatalf("high-cardinality skewed bucket at dict limit (est=%d limit=%d) must split", highEst, highEst)
	}

	// 3. Bucket at or below targetRows stays unsplit even if dict estimate hits limit.
	atTarget := makeBucket(wideTarget, 1024, 64<<10)
	if compactSortBucketShouldSplitWithLimit(atTarget, wideST, wideTarget, highEst) {
		t.Fatalf("bucket at targetRows=%d must not trigger above-target dict-byte split guard", wideTarget)
	}

	// 4. Bucket above splitThreshold always splits even with empty dictionaries.
	overST := makeBucket(wideST+1, 0, 0)
	if !compactSortBucketShouldSplit(overST, wideST, wideTarget) {
		t.Fatalf("bucket above splitThreshold=%d must always split", wideST)
	}
}
