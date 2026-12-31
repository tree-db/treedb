package collections

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/rootpublication"
)

func openGlobalSortCompactTestDB(t *testing.T, dir string) *backenddb.DB {
	t.Helper()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:                                 dir,
		DisableBackgroundPrune:              true,
		BackgroundCheckpointInterval:        -1,
		BackgroundCheckpointIdleDuration:    -1,
		BackgroundIndexVacuumInterval:       -1,
		BackgroundStorageCompactionInterval: -1,
		MaxWALBytes:                         -1,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	return d
}

func createGlobalSortHitsSchemaCollection(t *testing.T, mgr *CollectionManager, name string, omitPK bool) *Collection {
	t.Helper()
	cols := []ColumnStoreColumn{
		{Name: "CounterID", Path: "CounterID", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "EventDate", Path: "EventDate", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "UserID", Path: "UserID", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "URL", Path: "URL", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "Note", Path: "Note", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	meta := &CollectionMeta{
		Name: name,
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     omitPK,
				Columns:                 cols,
				SortKey:                 []ColumnSortKey{{Column: "CounterID"}, {Column: "EventDate"}, {Column: "UserID"}},
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	return col
}

type i6FastCompactColSpec struct {
	name   string
	vt     string
	dict   bool
	isNull bool
}

func i6FastCompactBuildCollection(t testing.TB, mgr *CollectionManager, name string, omitPK bool, specs []i6FastCompactColSpec, sortKey []ColumnSortKey) *Collection {
	t.Helper()
	cols := make([]ColumnStoreColumn, len(specs))
	for i, sp := range specs {
		cols[i] = ColumnStoreColumn{
			Name:       sp.name,
			Path:       sp.name,
			ValueType:  ColumnStoreValueType(sp.vt),
			Dictionary: sp.dict,
			Nullable:   sp.isNull,
			Owner:      TypedStorageOwnerColumnPart,
		}
	}
	meta := &CollectionMeta{
		Name: name,
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     omitPK,
				Columns:                 cols,
				SortKey:                 sortKey,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	return col
}

func createGlobalSortPayloadSchemaCollection(t *testing.T, mgr *CollectionManager, name string, omitPK bool) *Collection {
	t.Helper()
	return i6FastCompactBuildCollection(t, mgr, name, omitPK, []i6FastCompactColSpec{
		{name: "CounterID", vt: string(ColumnStoreValueInt64)},
		{name: "EventDate", vt: string(ColumnStoreValueString), dict: true},
		{name: "UserID", vt: "int64"},
		{name: "Payload", vt: "string", dict: true},
	}, []ColumnSortKey{{Column: "CounterID"}, {Column: "EventDate"}, {Column: "UserID"}})
}

func runGlobalSortMergeCompactWithAutoCodec(ctx context.Context, col *Collection, targetRows int, memBudget int64, autoCodec bool) (compacted bool, partsBefore, partsAfter, rowsCompacted int, newGen uint64, err error) {
	if autoCodec {
		cStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts:             true,
			GlobalSortMerge:                  true,
			TargetMergedPartRows:             targetRows,
			GlobalSortMergeMemoryBudgetBytes: memBudget,
			TypedColumnCompression:           "auto",
		})
		return cStats.Compacted, cStats.PartsBefore, cStats.PartsAfter, cStats.RowsCompacted, cStats.NewGeneration, err
	}
	cStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts:             true,
		GlobalSortMerge:                  true,
		TargetMergedPartRows:             targetRows,
		GlobalSortMergeMemoryBudgetBytes: memBudget,
	})
	return cStats.Compacted, cStats.PartsBefore, cStats.PartsAfter, cStats.RowsCompacted, cStats.NewGeneration, err
}

func runGlobalSortMergeCompact(ctx context.Context, col *Collection, targetRows int, memBudget int64) (compacted bool, partsBefore, partsAfter, rowsCompacted int, newGen uint64, err error) {
	return runGlobalSortMergeCompactWithAutoCodec(ctx, col, targetRows, memBudget, false)
}

func verifyGlobalSortColumnAssetGC(t *testing.T, ctx context.Context, col *Collection) {
	t.Helper()
	if rootpublication.StableRelativeNamespaceSupported() {
		if _, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{}); err != nil {
			t.Fatalf("ColumnAssetGC: %v", err)
		}
		return
	}
	root := col.db.ColumnAssetRootDir()
	before := listColumnAssetSegmentFiles(t, root)
	stats, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{})
	if !errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
		t.Fatalf("ColumnAssetGC error=%v; want ErrNamespacePersistenceUnsupported", err)
	}
	if !stats.Plan.Complete || stats.SegmentsEligible == 0 || stats.SegmentsDeleted != 0 || stats.BytesDeleted != 0 {
		t.Fatalf("ColumnAssetGC without exact namespace authority must retain eligible segments: %+v", stats)
	}
	if after := listColumnAssetSegmentFiles(t, root); !maps.Equal(after, before) {
		t.Fatalf("failed ColumnAssetGC changed segment files: before=%v after=%v", before, after)
	}
}

func TestColumnStoreCompactGlobalSortMerge_DisjointZoneMapsAndParity(t *testing.T) {
	ctx := context.Background()
	for _, omitPK := range []bool{false, true} {
		name := "with_pk_index"
		if omitPK {
			name = "omit_pk_index"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d := openGlobalSortCompactTestDB(t, dir)
			mgr := NewCollectionManager(d)
			col := createGlobalSortHitsSchemaCollection(t, mgr, "hits", omitPK)

			// Insert 12 overlapping batches where EVERY batch spans CounterID 1..240
			// and dates 2013-07-01..2013-07-31 so uncompacted parts cannot be pruned.
			type rowKey struct {
				counterID int64
				eventDate string
				userID    int64
				url       string
				noteNull  bool
				note      string
			}
			const numBatches = 12
			const rowsPerBatch = 40
			var expected []rowKey
			rowID := 0
			for b := 0; b < numBatches; b++ {
				ids := make([][]byte, rowsPerBatch)
				docs := make([][]byte, rowsPerBatch)
				for i := 0; i < rowsPerBatch; i++ {
					// Spread every batch across the full CounterID range [1..240].
					cid := int64((i*6)%240 + 1)
					if i == 10 {
						cid = 62
					}
					day := (b*3+i)%31 + 1
					dt := fmt.Sprintf("2013-07-%02d", day)
					uid := int64(math.MaxInt64/2) + int64(rowID*1013)
					u := fmt.Sprintf("https://example.com/%d/%d", cid, i%5)
					noteNull := rowID%4 == 0
					note := ""
					if !noteNull {
						note = fmt.Sprintf("note-%d", rowID%7)
					}
					expected = append(expected, rowKey{
						counterID: cid, eventDate: dt, userID: uid, url: u, noteNull: noteNull, note: note,
					})
					ids[i] = []byte(fmt.Sprintf("hit-%06d", rowID))
					var docObj map[string]any
					if noteNull {
						docObj = map[string]any{
							"CounterID": cid, "EventDate": dt, "UserID": uid, "URL": u, "Note": nil,
						}
					} else {
						docObj = map[string]any{
							"CounterID": cid, "EventDate": dt, "UserID": uid, "URL": u, "Note": note,
						}
					}
					raw, err := json.Marshal(docObj)
					if err != nil {
						t.Fatalf("marshal: %v", err)
					}
					docs[i] = raw
					rowID++
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch batch %d: %v", b, err)
				}
			}

			// Pre-compaction: selective query on CounterID=62 scans all 12 overlapping parts.
			preds := []ColumnZonePredicate{
				{Column: "CounterID", Op: ColumnZoneOpEq, IntVal: 62},
				{Column: "EventDate", Op: ColumnZoneOpGte, IsString: true, StrVal: "2013-07-01"},
				{Column: "EventDate", Op: ColumnZoneOpLte, IsString: true, StrVal: "2013-07-31"},
			}
			preStats, err := col.ScanProjectedColumnsParallel(ctx, []string{"CounterID", "EventDate"}, ColumnarBatchScanOptions{
				Workers:        2,
				ZonePredicates: preds,
			}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
			if err != nil {
				t.Fatalf("pre-compact scan: %v", err)
			}
			if preStats.PartsScanned != numBatches || preStats.PartsPruned != 0 {
				t.Fatalf("expected 0 pruned parts before compaction, got scanned=%d pruned=%d", preStats.PartsScanned, preStats.PartsPruned)
			}

			// Run global sort-merged compaction targeting ~80 rows/part (~6 disjoint L1 parts).
			compacted, partsBefore, partsAfter, rowsCompacted, _, err := runGlobalSortMergeCompact(ctx, col, 80, 0)
			if err != nil {
				t.Fatalf("ColumnStoreCompact(GlobalSortMerge): %v", err)
			}
			if !compacted {
				t.Fatalf("expected Compacted=true")
			}
			if partsBefore != numBatches {
				t.Fatalf("PartsBefore=%d want %d", partsBefore, numBatches)
			}
			if partsAfter < 3 || partsAfter > 8 {
				t.Fatalf("PartsAfter=%d want in [3,8]", partsAfter)
			}
			if rowsCompacted != len(expected) {
				t.Fatalf("RowsCompacted=%d want %d", rowsCompacted, len(expected))
			}

			// Advance fallback + GC superseded L0 segments.
			if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
				t.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
			}
			verifyGlobalSortColumnAssetGC(t, ctx, col)

			// Close & reopen to verify full crash-safe durability.
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("d.Close: %v", err)
			}
			d2, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("reopen db: %v", err)
			}
			defer func() { _ = d2.Close() }()
			mgr2 := NewCollectionManager(d2)
			defer func() { _ = mgr2.Close() }()
			col2, err := mgr2.OpenCollection("hits")
			if err != nil {
				t.Fatalf("reopen hits: %v", err)
			}

			// Post-compaction selective scan MUST prune most L1 parts!
			postStats, err := col2.ScanProjectedColumnsParallel(ctx, []string{"CounterID", "EventDate"}, ColumnarBatchScanOptions{
				Workers:        2,
				ZonePredicates: preds,
			}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
			if err != nil {
				t.Fatalf("post-compact selective scan: %v", err)
			}
			if postStats.PartsPruned == 0 {
				t.Fatalf("expected PartsPruned > 0 after global sort-merge compaction, got scanned=%d pruned=%d", postStats.PartsScanned, postStats.PartsPruned)
			}
			if int(postStats.PartsScanned+postStats.PartsPruned) != partsAfter {
				t.Fatalf("post total parts=%d want %d", postStats.PartsScanned+postStats.PartsPruned, partsAfter)
			}

			// Full scan parity: every single row & column value matches 100%.
			var got []rowKey
			_, err = col2.ScanProjectedColumnsParallel(ctx, []string{"CounterID", "EventDate", "UserID", "URL", "Note"}, ColumnarBatchScanOptions{
				Workers: 1,
			}, func(_ int, batch *ProjectedColumnBatch) error {
				for r := 0; r < batch.Rows; r++ {
					dt := batch.Columns[1].Dict[batch.Columns[1].DictCodes[r]]
					u := batch.Columns[3].Dict[batch.Columns[3].DictCodes[r]]
					noteNull := batch.Columns[4].Valid != nil && !batch.Columns[4].Valid[r]
					note := ""
					if !noteNull {
						note = batch.Columns[4].Dict[batch.Columns[4].DictCodes[r]]
					}
					got = append(got, rowKey{
						counterID: batch.Columns[0].Int64s[r],
						eventDate: dt,
						userID:    batch.Columns[2].Int64s[r],
						url:       u,
						noteNull:  noteNull,
						note:      note,
					})
				}
				return nil
			})
			if err != nil {
				t.Fatalf("post-compact full scan: %v", err)
			}
			if len(got) != len(expected) {
				t.Fatalf("row count=%d want %d", len(got), len(expected))
			}
			sortRows := func(s []rowKey) {
				sort.Slice(s, func(i, j int) bool {
					if s[i].counterID != s[j].counterID {
						return s[i].counterID < s[j].counterID
					}
					if s[i].eventDate != s[j].eventDate {
						return s[i].eventDate < s[j].eventDate
					}
					return s[i].userID < s[j].userID
				})
			}
			sortRows(expected)
			sortRows(got)
			for i := range expected {
				if expected[i] != got[i] {
					t.Fatalf("row[%d] mismatch:\ngot:  %+v\nwant: %+v", i, got[i], expected[i])
				}
			}

			// Metadata aggregates (Q3 overflowing AVG(UserID) + Q6 MIN/MAX(EventDate)) still work cleanly!
			aggRes, err := col2.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
				{Op: ColumnMetadataAggCountStar},
				{Op: ColumnMetadataAggAvg, Column: "UserID"},
				{Op: ColumnMetadataAggMin, Column: "EventDate"},
				{Op: ColumnMetadataAggMax, Column: "EventDate"},
			})
			if err != nil {
				t.Fatalf("QueryColumnMetadataAggregates after global sort-merge: %v", err)
			}
			if aggRes.Values[0].Int64 != int64(len(expected)) {
				t.Fatalf("meta count=%d want %d", aggRes.Values[0].Int64, len(expected))
			}
			if !aggRes.Values[1].HasValue || !aggRes.Values[1].IsFloat {
				t.Fatalf("meta avg UserID=%+v", aggRes.Values[1])
			}
			if aggRes.Values[2].String != "2013-07-01" || aggRes.Values[3].String != "2013-07-31" {
				t.Fatalf("meta min/max EventDate=(%q, %q) want (2013-07-01, 2013-07-31)", aggRes.Values[2].String, aggRes.Values[3].String)
			}
		})
	}
}

func TestColumnStoreCompactGlobalSortMerge_SkewedKeysBoundedMemoryBudget(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d := openGlobalSortCompactTestDB(t, dir)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	col := createGlobalSortPayloadSchemaCollection(t, mgr, "skewed_hits", true)

	// Insert 10 batches where EVERY row shares identical CounterID=62 and
	// EventDate="2013-07-14", forcing splitter collapse into 1 skewed bucket,
	// while UserID spans [1..600] unsorted across batches.
	const numBatches = 10
	const rowsPerBatch = 60
	wantUsers := make([]int64, 0, numBatches*rowsPerBatch)
	seq := 0
	for b := 0; b < numBatches; b++ {
		ids := make([][]byte, rowsPerBatch)
		docs := make([][]byte, rowsPerBatch)
		for i := 0; i < rowsPerBatch; i++ {
			uid := int64((i*numBatches + b) + 1)
			wantUsers = append(wantUsers, uid)
			ids[i] = []byte(fmt.Sprintf("sk-%06d", seq))
			docs[i] = []byte(fmt.Sprintf(`{"CounterID":62,"EventDate":"2013-07-14","UserID":%d,"Payload":"payload-value-%04d-xxxxxxxxxxxxxxxx"}`, uid, seq))
			seq++
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", b, err)
		}
	}

	// Enforce a tight 4 KiB memory budget and capped 2-way merge fan-in so
	// Phase 3 MUST spill >= 3 bounded external sorted runs per bucket and
	// execute multi-pass intermediate merges before streaming into disjoint L1 parts.
	prevFanIn := globalSortMergeMaxFanInOverride
	globalSortMergeMaxFanInOverride = 2
	defer func() { globalSortMergeMaxFanInOverride = prevFanIn }()

	passesBefore := globalSortMergeIntermediatePasses.Load()
	compacted, _, partsAfter, rowsCompacted, _, err := runGlobalSortMergeCompact(ctx, col, 150, 4<<10)
	if err != nil {
		t.Fatalf("ColumnStoreCompact(skewed + tight budget): %v", err)
	}
	if globalSortMergeIntermediatePasses.Load() <= passesBefore {
		t.Fatalf("expected multi-pass intermediate merge to execute (passes before=%d after=%d)", passesBefore, globalSortMergeIntermediatePasses.Load())
	}
	if !compacted || rowsCompacted != len(wantUsers) {
		t.Fatalf("unexpected compact stats: compacted=%v rows=%d", compacted, rowsCompacted)
	}
	if partsAfter < 4 {
		t.Fatalf("expected >= 4 bounded L1 parts, got %d", partsAfter)
	}

	// Verify exact row parity AND that selective UserID predicate prunes parts!
	var gotUsers []int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"UserID"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
		gotUsers = append(gotUsers, batch.Columns[0].Int64s...)
		return nil
	})
	if err != nil {
		t.Fatalf("full scan: %v", err)
	}
	sort.Slice(wantUsers, func(i, j int) bool { return wantUsers[i] < wantUsers[j] })
	sort.Slice(gotUsers, func(i, j int) bool { return gotUsers[i] < gotUsers[j] })
	if len(gotUsers) != len(wantUsers) {
		t.Fatalf("len=%d want %d", len(gotUsers), len(wantUsers))
	}
	for i := range wantUsers {
		if gotUsers[i] != wantUsers[i] {
			t.Fatalf("user[%d]=%d want %d", i, gotUsers[i], wantUsers[i])
		}
	}

	pruneStats, err := col.ScanProjectedColumnsParallel(ctx, []string{"UserID"}, ColumnarBatchScanOptions{
		Workers: 2,
		ZonePredicates: []ColumnZonePredicate{
			{Column: "UserID", Op: ColumnZoneOpEq, IntVal: 42},
		},
	}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
	if err != nil {
		t.Fatalf("selective scan: %v", err)
	}
	if pruneStats.PartsPruned == 0 {
		t.Fatalf("expected PartsPruned > 0 on UserID=42 across externally merged L1 parts, got scanned=%d pruned=%d", pruneStats.PartsScanned, pruneStats.PartsPruned)
	}
}

func TestCompactSortBucketIncrementalEstimatedBytes(t *testing.T) {
	specs := []ColumnStoreColumn{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64},
		{Name: "tag", Path: "tag", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true},
		{Name: "ok", Path: "ok", ValueType: ColumnStoreValueBool},
		{Name: "i16", Path: "i16", ValueType: ColumnStoreValueInt16},
		{Name: "u8", Path: "u8", ValueType: ColumnStoreValueUint8},
	}
	src := newCompactSortBucket(specs, 4)
	for i := 0; i < 4; i++ {
		id := []byte(fmt.Sprintf("r-%d", i))
		src.idArena = append(src.idArena, id...)
		src.idOffsets = append(src.idOffsets, uint32(len(src.idArena)))
		src.cols[0].i64 = append(src.cols[0].i64, int64(i))
		if i == 2 {
			src.cols[1].ensureFlags(i)
			src.cols[1].flags = append(src.cols[1].flags, compactFlagNull)
			src.cols[1].codes = append(src.cols[1].codes, 0)
		} else {
			if src.cols[1].flags != nil {
				src.cols[1].flags = append(src.cols[1].flags, compactFlagPresent)
			}
			s := fmt.Sprintf("val-%d", i%2)
			code, _, err := src.cols[1].strDict.intern([]byte(s))
			if err != nil {
				t.Fatalf("intern: %v", err)
			}
			src.cols[1].codes = append(src.cols[1].codes, code)
		}
		src.cols[2].bools = append(src.cols[2].bools, i%2 == 0)
		src.cols[3].i16 = append(src.cols[3].i16, int16(-i*10))
		src.cols[4].u8 = append(src.cols[4].u8, uint8(i*3))
		src.rows++
	}
	src.recomputeEstimatedBytes()

	dst := newCompactSortBucket(specs, 0)
	for i := 0; i < src.rows; i++ {
		if err := dst.appendRowFrom(src, i); err != nil {
			t.Fatalf("appendRowFrom(%d): %v", i, err)
		}
		inc := dst.estimatedBytes()
		recomp := dst.recomputeEstimatedBytes()
		if inc != recomp {
			t.Fatalf("row %d: incremental estimatedBytes()=%d != recomputeEstimatedBytes()=%d", i, inc, recomp)
		}
	}
}

func TestResolveGlobalSortMergeBucketWorkersAndBudget(t *testing.T) {
	const MiB = int64(1 << 20)
	const GiB = int64(1 << 30)

	cases := []struct {
		name              string
		explicitMemBudget int64
		nonEmptyBuckets   int
		maxProcs          int
		workersOverride   int
		autoTotalBudget   int64
		wantWorkers       int
		wantPerWorker     int64
	}{
		{
			name:            "auto_29GiB_16c_96buckets",
			nonEmptyBuckets: 96,
			maxProcs:        16,
			autoTotalBudget: 7 * GiB,
			wantWorkers:     16,
			wantPerWorker:   (7 * GiB) / 16,
		},
		{
			name:            "auto_8GiB_8c_96buckets",
			nonEmptyBuckets: 96,
			maxProcs:        8,
			autoTotalBudget: 2 * GiB,
			wantWorkers:     8,
			wantPerWorker:   256 * MiB,
		},
		{
			name:            "auto_16GiB_16c_96buckets",
			nonEmptyBuckets: 96,
			maxProcs:        16,
			autoTotalBudget: 4 * GiB,
			wantWorkers:     16,
			wantPerWorker:   (4 * GiB) / 16,
		},
		{
			name:            "auto_384GiB_192c_200buckets_phase3_32GiB",
			nonEmptyBuckets: 200,
			maxProcs:        192,
			autoTotalBudget: 32 * GiB,
			wantWorkers:     128,
			wantPerWorker:   256 * MiB,
		},
		{
			name:            "auto_384GiB_192c_8buckets_scales_perWorker_to_2GiB",
			nonEmptyBuckets: 8,
			maxProcs:        192,
			autoTotalBudget: 32 * GiB,
			wantWorkers:     8,
			wantPerWorker:   2 * GiB,
		},
		{
			name:            "auto_tight_gomemlimit_clamps_to_1",
			nonEmptyBuckets: 96,
			maxProcs:        16,
			autoTotalBudget: 341 * MiB,
			wantWorkers:     1,
			wantPerWorker:   341 * MiB,
		},
		{
			name:              "explicit_4KiB_tight_budget_clamps_to_1",
			explicitMemBudget: 4 << 10,
			nonEmptyBuckets:   8,
			maxProcs:          16,
			wantWorkers:       1,
			wantPerWorker:     4 << 10,
		},
		{
			name:              "explicit_128MiB_clamps_by_64MiB_floor",
			explicitMemBudget: 128 * MiB,
			nonEmptyBuckets:   10,
			maxProcs:          16,
			wantWorkers:       2,
			wantPerWorker:     64 * MiB,
		},
		{
			name:              "explicit_512MiB_splits_across_8_workers",
			explicitMemBudget: 512 * MiB,
			nonEmptyBuckets:   10,
			maxProcs:          16,
			wantWorkers:       8,
			wantPerWorker:     64 * MiB,
		},
		{
			name:              "explicit_1GiB_scales_to_16_workers",
			explicitMemBudget: 1 * GiB,
			nonEmptyBuckets:   24,
			maxProcs:          16,
			wantWorkers:       16,
			wantPerWorker:     (1 * GiB) / 16,
		},
		{
			name:              "explicit_16GiB_192c_scales_to_max_bucket_workers",
			explicitMemBudget: 16 * GiB,
			nonEmptyBuckets:   256,
			maxProcs:          192,
			wantWorkers:       globalSortMergeMaxBucketWorkers,
			wantPerWorker:     (16 * GiB) / int64(globalSortMergeMaxBucketWorkers),
		},
		{
			name:            "override_clamped_by_nonEmptyBuckets",
			nonEmptyBuckets: 2,
			maxProcs:        16,
			workersOverride: 4,
			autoTotalBudget: maxGlobalSortPhase3AutoTotalBudgetBytes,
			wantWorkers:     2,
			wantPerWorker:   defaultGlobalSortMergeMemoryBudgetBytes,
		},
		{
			name:            "override_clamped_by_nonEmptyBuckets_high_ram",
			nonEmptyBuckets: 2,
			maxProcs:        16,
			workersOverride: 4,
			autoTotalBudget: 32 * GiB,
			wantWorkers:     2,
			wantPerWorker:   2 * GiB,
		},
		{
			name:              "override_with_tight_explicit_budget_splits_evenly",
			explicitMemBudget: 16 << 10,
			nonEmptyBuckets:   8,
			maxProcs:          16,
			workersOverride:   4,
			wantWorkers:       4,
			wantPerWorker:     4 << 10,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotWorkers, gotPerWorker := resolveGlobalSortMergeBucketWorkersAndBudgetWithInputs(
				tc.explicitMemBudget,
				tc.nonEmptyBuckets,
				tc.maxProcs,
				tc.workersOverride,
				tc.autoTotalBudget,
			)
			if gotWorkers != tc.wantWorkers || gotPerWorker != tc.wantPerWorker {
				t.Fatalf("got (workers=%d, perWorker=%d), want (workers=%d, perWorker=%d)",
					gotWorkers, gotPerWorker, tc.wantWorkers, tc.wantPerWorker)
			}
			if tc.explicitMemBudget > 0 && int64(gotWorkers)*gotPerWorker > tc.explicitMemBudget {
				t.Fatalf("workers(%d)*perWorker(%d)=%d exceeds explicitMemBudget=%d",
					gotWorkers, gotPerWorker, int64(gotWorkers)*gotPerWorker, tc.explicitMemBudget)
			}
		})
	}
}

func TestGlobalSortMerge_ParallelParityAndSortOrder(t *testing.T) {
	ctx := context.Background()
	type rowKey struct {
		counterID int64
		eventDate string
		userID    int64
		url       string
		noteNull  bool
		note      string
	}
	compareRowKey := func(a, b rowKey) int {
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
		return 0
	}

	type compactRunResult struct {
		partsBefore   int
		partsAfter    int
		rowsCompacted int
		newGeneration uint64
		parts         [][]rowKey
		orderedRows   []rowKey
		partsScanned  int64
		partsPruned   int64
		aggCount      int64
		aggAvg        float64
		aggMinDate    string
		aggMaxDate    string
	}

	runWithWorkers := func(t *testing.T, omitPK bool, workers int) compactRunResult {
		t.Helper()
		prevWorkers := globalSortMergeBucketWorkersOverride
		globalSortMergeBucketWorkersOverride = workers
		defer func() { globalSortMergeBucketWorkersOverride = prevWorkers }()

		dir := t.TempDir()
		d := openGlobalSortCompactTestDB(t, dir)
		mgr := NewCollectionManager(d)
		col := createGlobalSortHitsSchemaCollection(t, mgr, "hits", omitPK)

		const numBatches = 16
		const rowsPerBatch = 60
		var sampleIDs [][]byte
		rowID := 0
		for b := 0; b < numBatches; b++ {
			ids := make([][]byte, rowsPerBatch)
			docs := make([][]byte, rowsPerBatch)
			for i := 0; i < rowsPerBatch; i++ {
				cid := int64((i*5+b)%300 + 1)
				if i == 7 {
					cid = 62
				}
				day := (b*5+i)%31 + 1
				dt := fmt.Sprintf("2013-07-%02d", day)
				uid := int64(math.MaxInt64/4) + int64(rowID*1013)
				u := fmt.Sprintf("https://example.com/%d/%d", cid, i%7)
				noteNull := rowID%5 == 0
				note := ""
				if !noteNull {
					note = fmt.Sprintf("note-%d", rowID%9)
				}
				id := []byte(fmt.Sprintf("hit-%06d", rowID))
				ids[i] = id
				if i == 0 || i == rowsPerBatch-1 {
					sampleIDs = append(sampleIDs, id)
				}
				var docObj map[string]any
				if noteNull {
					docObj = map[string]any{"CounterID": cid, "EventDate": dt, "UserID": uid, "URL": u, "Note": nil}
				} else {
					docObj = map[string]any{"CounterID": cid, "EventDate": dt, "UserID": uid, "URL": u, "Note": note}
				}
				raw, err := json.Marshal(docObj)
				if err != nil {
					t.Fatalf("marshal: %v", err)
				}
				docs[i] = raw
				rowID++
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch batch %d: %v", b, err)
			}
		}

		compacted, partsBefore, partsAfter, rowsCompacted, newGen, err := runGlobalSortMergeCompact(ctx, col, 80, 0)
		if err != nil {
			t.Fatalf("global sort compact (workers=%d): %v", workers, err)
		}
		if !compacted || rowsCompacted != numBatches*rowsPerBatch {
			t.Fatalf("workers=%d unexpected compact stats: compacted=%v rows=%d", workers, compacted, rowsCompacted)
		}
		if partsAfter < 6 {
			t.Fatalf("workers=%d expected >= 6 L1 parts for parallel bucket coverage, got %d", workers, partsAfter)
		}

		if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
			t.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
		}
		verifyGlobalSortColumnAssetGC(t, ctx, col)
		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("d.Close: %v", err)
		}

		d2, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
		if err != nil {
			t.Fatalf("reopen db: %v", err)
		}
		defer func() { _ = d2.Close() }()
		mgr2 := NewCollectionManager(d2)
		defer func() { _ = mgr2.Close() }()
		col2, err := mgr2.OpenCollection("hits")
		if err != nil {
			t.Fatalf("reopen hits: %v", err)
		}

		if !omitPK {
			for _, id := range sampleIDs {
				doc, err := col2.Get(id)
				if err != nil || len(doc) == 0 {
					t.Fatalf("workers=%d Get(%q) after parallel GlobalSortMerge failed: docLen=%d err=%v", workers, string(id), len(doc), err)
				}
			}
		}

		preds := []ColumnZonePredicate{
			{Column: "CounterID", Op: ColumnZoneOpEq, IntVal: 62},
		}
		selStats, err := col2.ScanProjectedColumnsParallel(ctx, []string{"CounterID", "EventDate"}, ColumnarBatchScanOptions{
			Workers:        2,
			ZonePredicates: preds,
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err != nil {
			t.Fatalf("selective scan: %v", err)
		}
		if selStats.PartsPruned == 0 {
			t.Fatalf("workers=%d expected PartsPruned > 0, got scanned=%d pruned=%d", workers, selStats.PartsScanned, selStats.PartsPruned)
		}

		var parts [][]rowKey
		_, err = col2.ScanProjectedColumnsParallel(ctx, []string{"CounterID", "EventDate", "UserID", "URL", "Note"}, ColumnarBatchScanOptions{
			Workers: 1,
		}, func(_ int, batch *ProjectedColumnBatch) error {
			partRows := make([]rowKey, 0, batch.Rows)
			for r := 0; r < batch.Rows; r++ {
				dt := batch.Columns[1].Dict[batch.Columns[1].DictCodes[r]]
				u := batch.Columns[3].Dict[batch.Columns[3].DictCodes[r]]
				noteNull := batch.Columns[4].Valid != nil && !batch.Columns[4].Valid[r]
				note := ""
				if !noteNull {
					note = batch.Columns[4].Dict[batch.Columns[4].DictCodes[r]]
				}
				row := rowKey{
					counterID: batch.Columns[0].Int64s[r],
					eventDate: dt,
					userID:    batch.Columns[2].Int64s[r],
					url:       u,
					noteNull:  noteNull,
					note:      note,
				}
				if len(partRows) > 0 && compareRowKey(partRows[len(partRows)-1], row) > 0 {
					return fmt.Errorf("part row out of sort order: prev=%+v cur=%+v", partRows[len(partRows)-1], row)
				}
				partRows = append(partRows, row)
			}
			if len(partRows) > 0 {
				parts = append(parts, partRows)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("workers=%d full scan: %v", workers, err)
		}

		// Order parts by their min SortKey and verify disjoint non-decreasing boundaries.
		sort.Slice(parts, func(i, j int) bool {
			return compareRowKey(parts[i][0], parts[j][0]) < 0
		})
		var ordered []rowKey
		for i := range parts {
			if i > 0 {
				prevMax := parts[i-1][len(parts[i-1])-1]
				curMin := parts[i][0]
				if compareRowKey(prevMax, curMin) > 0 {
					t.Fatalf("workers=%d overlapping part sort boundaries: part[%d].max=%+v > part[%d].min=%+v",
						workers, i-1, prevMax, i, curMin)
				}
			}
			ordered = append(ordered, parts[i]...)
		}

		aggRes, err := col2.QueryColumnMetadataAggregates(ctx, []ColumnMetadataAggSpec{
			{Op: ColumnMetadataAggCountStar},
			{Op: ColumnMetadataAggAvg, Column: "UserID"},
			{Op: ColumnMetadataAggMin, Column: "EventDate"},
			{Op: ColumnMetadataAggMax, Column: "EventDate"},
		})
		if err != nil {
			t.Fatalf("workers=%d QueryColumnMetadataAggregates: %v", workers, err)
		}

		return compactRunResult{
			partsBefore:   partsBefore,
			partsAfter:    partsAfter,
			rowsCompacted: rowsCompacted,
			newGeneration: newGen,
			parts:         parts,
			orderedRows:   ordered,
			partsScanned:  selStats.PartsScanned,
			partsPruned:   selStats.PartsPruned,
			aggCount:      aggRes.Values[0].Int64,
			aggAvg:        aggRes.Values[1].Float64,
			aggMinDate:    aggRes.Values[2].String,
			aggMaxDate:    aggRes.Values[3].String,
		}
	}

	for _, omitPK := range []bool{false, true} {
		name := "with_pk_index"
		if omitPK {
			name = "omit_pk_index"
		}
		t.Run(name, func(t *testing.T) {
			serial := runWithWorkers(t, omitPK, 1)
			parallel := runWithWorkers(t, omitPK, 4)

			if serial.partsBefore != parallel.partsBefore {
				t.Fatalf("PartsBefore mismatch: serial=%d parallel=%d", serial.partsBefore, parallel.partsBefore)
			}
			if serial.partsAfter != parallel.partsAfter {
				t.Fatalf("PartsAfter mismatch: serial=%d parallel=%d", serial.partsAfter, parallel.partsAfter)
			}
			if serial.rowsCompacted != parallel.rowsCompacted {
				t.Fatalf("RowsCompacted mismatch: serial=%d parallel=%d", serial.rowsCompacted, parallel.rowsCompacted)
			}
			if serial.newGeneration != parallel.newGeneration {
				t.Fatalf("NewGeneration mismatch: serial=%d parallel=%d", serial.newGeneration, parallel.newGeneration)
			}
			if serial.partsPruned != parallel.partsPruned || serial.partsScanned != parallel.partsScanned {
				t.Fatalf("zone-map pruning mismatch: serial=(scanned=%d pruned=%d) parallel=(scanned=%d pruned=%d)",
					serial.partsScanned, serial.partsPruned, parallel.partsScanned, parallel.partsPruned)
			}
			if len(serial.parts) != len(parallel.parts) {
				t.Fatalf("part count mismatch: serial=%d parallel=%d", len(serial.parts), len(parallel.parts))
			}
			for pi := range serial.parts {
				if len(serial.parts[pi]) != len(parallel.parts[pi]) {
					t.Fatalf("part[%d] row count mismatch: serial=%d parallel=%d", pi, len(serial.parts[pi]), len(parallel.parts[pi]))
				}
			}
			if len(serial.orderedRows) != len(parallel.orderedRows) {
				t.Fatalf("ordered row count mismatch: serial=%d parallel=%d", len(serial.orderedRows), len(parallel.orderedRows))
			}
			for i := range serial.orderedRows {
				if serial.orderedRows[i] != parallel.orderedRows[i] {
					t.Fatalf("orderedRows[%d] mismatch:\nserial:   %+v\nparallel: %+v", i, serial.orderedRows[i], parallel.orderedRows[i])
				}
			}
			if serial.aggCount != parallel.aggCount || serial.aggMinDate != parallel.aggMinDate || serial.aggMaxDate != parallel.aggMaxDate {
				t.Fatalf("metadata aggregate mismatch: serial=(%d,%q,%q) parallel=(%d,%q,%q)",
					serial.aggCount, serial.aggMinDate, serial.aggMaxDate,
					parallel.aggCount, parallel.aggMinDate, parallel.aggMaxDate)
			}
			if math.Abs(serial.aggAvg-parallel.aggAvg) > 1e-6 {
				t.Fatalf("avg mismatch: serial=%f parallel=%f", serial.aggAvg, parallel.aggAvg)
			}
		})
	}
}

func TestGlobalSortMerge_ParallelBoundedMemoryBudget(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d := openGlobalSortCompactTestDB(t, dir)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	col := createGlobalSortPayloadSchemaCollection(t, mgr, "parallel_bounded", true)

	const numBatches = 12
	const rowsPerBatch = 60
	wantKeys := make([]int64, 0, numBatches*rowsPerBatch)
	seq := 0
	for b := 0; b < numBatches; b++ {
		ids := make([][]byte, rowsPerBatch)
		docs := make([][]byte, rowsPerBatch)
		for i := 0; i < rowsPerBatch; i++ {
			cid := int64((i*7+b)%240 + 1)
			uid := int64(seq*13 + 1)
			wantKeys = append(wantKeys, cid*1_000_000+uid)
			ids[i] = []byte(fmt.Sprintf("pb-%06d", seq))
			docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"EventDate":"2013-07-%02d","UserID":%d,"Payload":"payload-%04d-xxxxxxxxxxxxxxxxxxxx"}`, cid, (i%28)+1, uid, seq))
			seq++
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", b, err)
		}
	}

	prevWorkers := globalSortMergeBucketWorkersOverride
	prevFanIn := globalSortMergeMaxFanInOverride
	globalSortMergeBucketWorkersOverride = 4
	globalSortMergeMaxFanInOverride = 2
	defer func() {
		globalSortMergeBucketWorkersOverride = prevWorkers
		globalSortMergeMaxFanInOverride = prevFanIn
	}()

	passesBefore := globalSortMergeIntermediatePasses.Load()
	compacted, _, _, rowsCompacted, _, err := runGlobalSortMergeCompact(ctx, col, 90, 16<<10) // 4 KiB per worker across 4 workers
	if err != nil {
		t.Fatalf("parallel bounded memory compact: %v", err)
	}
	if !compacted || rowsCompacted != len(wantKeys) {
		t.Fatalf("unexpected compact stats: compacted=%v rows=%d want=%d", compacted, rowsCompacted, len(wantKeys))
	}
	if globalSortMergeIntermediatePasses.Load() <= passesBefore {
		t.Fatalf("expected multi-pass external merges under parallel tight budget (before=%d after=%d)",
			passesBefore, globalSortMergeIntermediatePasses.Load())
	}

	var gotKeys []int64
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"CounterID", "UserID"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
		for r := 0; r < batch.Rows; r++ {
			gotKeys = append(gotKeys, batch.Columns[0].Int64s[r]*1_000_000+batch.Columns[1].Int64s[r])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("full scan: %v", err)
	}
	sort.Slice(wantKeys, func(i, j int) bool { return wantKeys[i] < wantKeys[j] })
	sort.Slice(gotKeys, func(i, j int) bool { return gotKeys[i] < gotKeys[j] })
	if len(gotKeys) != len(wantKeys) {
		t.Fatalf("row count=%d want %d", len(gotKeys), len(wantKeys))
	}
	for i := range wantKeys {
		if gotKeys[i] != wantKeys[i] {
			t.Fatalf("key[%d]=%d want %d", i, gotKeys[i], wantKeys[i])
		}
	}
}

func TestGlobalSortMerge_ParallelMidFlightCancelAndErrorCleanup(t *testing.T) {
	errInjected := errors.New("injected parallel bucket emit failure")

	cases := []struct {
		name      string
		cancelCtx bool
	}{
		{name: "mid_flight_ctx_cancel", cancelCtx: true},
		{name: "mid_flight_worker_error", cancelCtx: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			d := openGlobalSortCompactTestDB(t, dir)
			defer func() { _ = d.Close() }()
			mgr := NewCollectionManager(d)
			defer func() { _ = mgr.Close() }()
			col := createGlobalSortHitsSchemaCollection(t, mgr, "hits", false)

			const numBatches = 12
			const rowsPerBatch = 60
			rowID := 0
			for b := 0; b < numBatches; b++ {
				ids := make([][]byte, rowsPerBatch)
				docs := make([][]byte, rowsPerBatch)
				for i := 0; i < rowsPerBatch; i++ {
					cid := int64((i*7+b)%240 + 1)
					dt := fmt.Sprintf("2013-07-%02d", (b*3+i)%28+1)
					uid := int64(rowID*997 + 1)
					ids[i] = []byte(fmt.Sprintf("hit-%06d", rowID))
					docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"EventDate":%q,"UserID":%d,"URL":"https://example.com/%d","Note":null}`, cid, dt, uid, cid))
					rowID++
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch %d: %v", b, err)
				}
			}
			if err := d.Checkpoint(); err != nil {
				t.Fatalf("pre-compact Checkpoint: %v", err)
			}

			registry := d.StableResourceIdentityPinRegistry()
			baselinePins := registry.ActivePins()
			baselineIdentities := registry.ActiveIdentities()
			beforeFiles := listColumnAssetSegmentFiles(t, d.ColumnAssetRootDir())

			prevWorkers := globalSortMergeBucketWorkersOverride
			globalSortMergeBucketWorkersOverride = 4
			defer func() { globalSortMergeBucketWorkersOverride = prevWorkers }()

			runCtx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var emitted atomic.Int32
			restoreHook := setGlobalSortMergeBucketEmitTestHook(func(_ int) error {
				n := emitted.Add(1)
				if n == 2 {
					if tc.cancelCtx {
						cancel()
						return runCtx.Err()
					}
					return errInjected
				}
				return nil
			})
			defer restoreHook()

			_, _, _, _, _, err := runGlobalSortMergeCompact(runCtx, col, 60, 0) // ~12 buckets across 4 workers
			if tc.cancelCtx {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("expected context.Canceled, got %v", err)
				}
			} else {
				if !errors.Is(err, errInjected) {
					t.Fatalf("expected errInjected, got %v", err)
				}
			}
			if emitted.Load() < 2 {
				t.Fatalf("expected at least 2 bucket emits before abort, got %d", emitted.Load())
			}

			requireGlobalSortAbortAssetState(t, d, col, beforeFiles)

			// Verify 0 leaked StableResourceSet pins or identities.
			if got := registry.ActivePins(); got != baselinePins {
				t.Fatalf("active stable pins after abort=%d want baseline %d", got, baselinePins)
			}
			if got := registry.ActiveIdentities(); got != baselineIdentities {
				t.Fatalf("active stable identities after abort=%d want baseline %d", got, baselineIdentities)
			}

			// Verify 0 leaked spill temp directories under column-asset parent.
			spillParent := filepath.Dir(d.ColumnAssetRootDir())
			entries, readErr := os.ReadDir(spillParent)
			if readErr == nil {
				for _, entry := range entries {
					if strings.HasPrefix(entry.Name(), ".treedb-compact-spill-") {
						t.Fatalf("leaked spill directory after abort: %s", entry.Name())
					}
				}
			}

			// Verify pre-compaction data remains intact and readable.
			var count int
			_, scanErr := col.ScanProjectedColumnsParallel(context.Background(), []string{"CounterID"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
				count += batch.Rows
				return nil
			})
			if scanErr != nil {
				t.Fatalf("post-abort scan failed: %v", scanErr)
			}
			if count != numBatches*rowsPerBatch {
				t.Fatalf("post-abort row count=%d want %d", count, numBatches*rowsPerBatch)
			}
		})
	}
}

func TestI6FastCompactResolveScatterWorkers(t *testing.T) {
	const MiB = int64(1 << 20)
	const GiB = int64(1 << 30)

	cases := []struct {
		name              string
		explicitMemBudget int64
		numParts          int
		maxProcs          int
		workersOverride   int
		autoTotalBudget   int64
		wantWorkers       int
	}{
		{
			name:            "auto_29GiB_16c_64parts",
			numParts:        64,
			maxProcs:        16,
			autoTotalBudget: 7 * GiB,
			wantWorkers:     16,
		},
		{
			name:            "auto_384GiB_192c_400parts",
			numParts:        400,
			maxProcs:        192,
			autoTotalBudget: 96 * GiB,
			wantWorkers:     globalSortMaxWorkers,
		},
		{
			name:            "auto_32GiB_192c_400parts_bounded_by_mem",
			numParts:        400,
			maxProcs:        192,
			autoTotalBudget: 8 * GiB,
			wantWorkers:     32,
		},
		{
			name:            "auto_8GiB_8c_64parts",
			numParts:        64,
			maxProcs:        8,
			autoTotalBudget: 2 * GiB,
			wantWorkers:     8,
		},
		{
			name:            "auto_tight_gomemlimit_clamps_to_1",
			numParts:        64,
			maxProcs:        16,
			autoTotalBudget: 200 * MiB,
			wantWorkers:     1,
		},
		{
			name:              "explicit_4KiB_clamps_to_1",
			explicitMemBudget: 4 << 10,
			numParts:          32,
			maxProcs:          16,
			wantWorkers:       1,
		},
		{
			name:              "explicit_128MiB_clamps_to_2",
			explicitMemBudget: 128 * MiB,
			numParts:          32,
			maxProcs:          16,
			wantWorkers:       2,
		},
		{
			name:              "explicit_1GiB_scales_to_16",
			explicitMemBudget: 1 * GiB,
			numParts:          32,
			maxProcs:          16,
			wantWorkers:       16,
		},
		{
			name:              "explicit_16GiB_192c_scales_to_max",
			explicitMemBudget: 16 * GiB,
			numParts:          400,
			maxProcs:          192,
			wantWorkers:       globalSortMaxWorkers,
		},
		{
			name:            "capped_by_numParts",
			numParts:        3,
			maxProcs:        16,
			autoTotalBudget: 7 * GiB,
			wantWorkers:     3,
		},
		{
			name:            "override_capped_by_numParts",
			numParts:        5,
			maxProcs:        16,
			workersOverride: 8,
			autoTotalBudget: 7 * GiB,
			wantWorkers:     5,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveGlobalSortScatterWorkersWithInputs(
				tc.explicitMemBudget,
				tc.numParts,
				tc.maxProcs,
				tc.workersOverride,
				tc.autoTotalBudget,
			)
			if got != tc.wantWorkers {
				t.Fatalf("resolveGlobalSortScatterWorkersWithInputs()=%d want %d", got, tc.wantWorkers)
			}
		})
	}
}

func i6FastCompactCreateMultiTypeCollection(t testing.TB, mgr *CollectionManager, name string, omitPK bool) *Collection {
	t.Helper()
	return i6FastCompactBuildCollection(t, mgr, name, omitPK, []i6FastCompactColSpec{
		{name: "KeyID", vt: "int64"},
		{name: "Region", vt: "string", dict: true},
		{name: "Seq", vt: "int64"},
		{name: "I32", vt: "int32"},
		{name: "U32", vt: "uint32"},
		{name: "Score", vt: "double"},
		{name: "Ratio", vt: "float32"},
		{name: "Active", vt: "bool"},
		{name: "OptInt", vt: "int64", isNull: true},
		{name: "OptFlag", vt: "bool", isNull: true},
		{name: "Tag", vt: "string", dict: true},
		{name: "Note", vt: "string", dict: true, isNull: true},
	}, []ColumnSortKey{{Column: "KeyID"}, {Column: "Region"}, {Column: "Seq"}})
}

func i6FastCompactSeedMultiTypeBatches(t testing.TB, col *Collection, numBatches, rowsPerBatch int) {
	t.Helper()
	regions := []string{"us-east", "us-west", "eu-central", "ap-south", "sa-east", "ca-central"}
	seq := 0
	for b := 0; b < numBatches; b++ {
		ids := make([][]byte, rowsPerBatch)
		docs := make([][]byte, rowsPerBatch)
		for i := 0; i < rowsPerBatch; i++ {
			kid := int64((i*11+b*3)%200 + 1)
			reg := regions[(b+i)%len(regions)]
			uSeq := int64(seq*17 + 1)
			i32 := int32((seq % 5000) - 2500)
			u32 := uint32(seq * 7)
			score := float64(seq%1000) * 0.25
			ratio := float32(seq%100) * 0.125
			active := seq%2 == 0
			tag := fmt.Sprintf("tag-%03d", seq%37)
			docObj := map[string]any{
				"KeyID":  kid,
				"Region": reg,
				"Seq":    uSeq,
				"I32":    i32,
				"U32":    u32,
				"Score":  score,
				"Ratio":  ratio,
				"Active": active,
				"Tag":    tag,
			}
			switch seq % 3 {
			case 0:
				docObj["OptInt"] = int64(seq * 3)
				docObj["OptFlag"] = seq%6 == 0
				docObj["Note"] = fmt.Sprintf("note-%02d", seq%13)
			case 1:
				docObj["OptInt"] = nil
				docObj["OptFlag"] = nil
				docObj["Note"] = nil
			case 2:
				// Leave nullable fields omitted (missing) to exercise default bitmaps.
			}
			raw, err := json.Marshal(docObj)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			ids[i] = []byte(fmt.Sprintf("mt-%06d", seq))
			docs[i] = raw
			seq++
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %d: %v", b, err)
		}
	}
}

func TestI6FastCompactMultiTypeParityAndParallelScatter(t *testing.T) {
	ctx := context.Background()

	type rowSnap struct {
		keyID      int64
		region     string
		seq        int64
		i32        int32
		u32        uint32
		score      float64
		ratio      float32
		active     bool
		optIntNull bool
		optInt     int64
		optFlgNull bool
		optFlg     bool
		tag        string
		noteNull   bool
		note       string
	}

	run := func(t *testing.T, scatterWorkers, bucketWorkers int, autoCodec bool) ([]rowSnap, int, int64) {
		t.Helper()
		prevScatter := globalSortScatterWorkersOverride
		prevBucket := globalSortMergeBucketWorkersOverride
		globalSortScatterWorkersOverride = scatterWorkers
		globalSortMergeBucketWorkersOverride = bucketWorkers
		defer func() {
			globalSortScatterWorkersOverride = prevScatter
			globalSortMergeBucketWorkersOverride = prevBucket
		}()

		dir := t.TempDir()
		d := openGlobalSortCompactTestDB(t, dir)
		mgr := NewCollectionManager(d)
		col := i6FastCompactCreateMultiTypeCollection(t, mgr, "mt", true)
		i6FastCompactSeedMultiTypeBatches(t, col, 16, 80)

		compacted, _, partsAfter, rowsCompacted, _, err := runGlobalSortMergeCompactWithAutoCodec(ctx, col, 120, 0, autoCodec)
		if err != nil {
			t.Fatalf("global sort compact (scatter=%d, bucket=%d, auto=%v): %v", scatterWorkers, bucketWorkers, autoCodec, err)
		}
		if !compacted || rowsCompacted != 16*80 {
			t.Fatalf("unexpected stats: compacted=%v rows=%d", compacted, rowsCompacted)
		}

		if err := mgr.Close(); err != nil {
			t.Fatalf("mgr.Close: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("d.Close: %v", err)
		}

		d2, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
		if err != nil {
			t.Fatalf("reopen db: %v", err)
		}
		defer func() { _ = d2.Close() }()
		mgr2 := NewCollectionManager(d2)
		defer func() { _ = mgr2.Close() }()
		col2, err := mgr2.OpenCollection("mt")
		if err != nil {
			t.Fatalf("reopen col: %v", err)
		}

		pruneStats, err := col2.ScanProjectedColumnsParallel(ctx, []string{"KeyID"}, ColumnarBatchScanOptions{
			Workers: 2,
			ZonePredicates: []ColumnZonePredicate{
				{Column: "KeyID", Op: ColumnZoneOpEq, IntVal: 42},
			},
		}, func(_ int, _ *ProjectedColumnBatch) error { return nil })
		if err != nil {
			t.Fatalf("selective scan: %v", err)
		}
		if pruneStats.PartsPruned == 0 {
			t.Fatalf("expected PartsPruned > 0, got scanned=%d pruned=%d", pruneStats.PartsScanned, pruneStats.PartsPruned)
		}

		var rows []rowSnap
		colNames := []string{"KeyID", "Region", "Seq", "I32", "U32", "Score", "Ratio", "Active", "OptInt", "OptFlag", "Tag", "Note"}
		_, err = col2.ScanProjectedColumnsParallel(ctx, colNames, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
			for r := 0; r < batch.Rows; r++ {
				optIntNull := batch.Columns[8].Valid != nil && !batch.Columns[8].Valid[r]
				optInt := int64(0)
				if !optIntNull {
					optInt = batch.Columns[8].Int64s[r]
				}
				optFlgNull := batch.Columns[9].Valid != nil && !batch.Columns[9].Valid[r]
				optFlg := false
				if !optFlgNull {
					optFlg = batch.Columns[9].Bools[r]
				}
				noteNull := batch.Columns[11].Valid != nil && !batch.Columns[11].Valid[r]
				note := ""
				if !noteNull {
					note = batch.Columns[11].Dict[batch.Columns[11].DictCodes[r]]
				}
				rows = append(rows, rowSnap{
					keyID:      batch.Columns[0].Int64s[r],
					region:     batch.Columns[1].Dict[batch.Columns[1].DictCodes[r]],
					seq:        batch.Columns[2].Int64s[r],
					i32:        int32(batch.Columns[3].Int64s[r]),
					u32:        uint32(batch.Columns[4].Int64s[r]),
					score:      batch.Columns[5].Float64s[r],
					ratio:      float32(batch.Columns[6].Float64s[r]),
					active:     batch.Columns[7].Bools[r],
					optIntNull: optIntNull,
					optInt:     optInt,
					optFlgNull: optFlgNull,
					optFlg:     optFlg,
					tag:        batch.Columns[10].Dict[batch.Columns[10].DictCodes[r]],
					noteNull:   noteNull,
					note:       note,
				})
			}
			return nil
		})
		if err != nil {
			t.Fatalf("full scan: %v", err)
		}
		sort.Slice(rows, func(i, j int) bool {
			if rows[i].keyID != rows[j].keyID {
				return rows[i].keyID < rows[j].keyID
			}
			if rows[i].region != rows[j].region {
				return rows[i].region < rows[j].region
			}
			return rows[i].seq < rows[j].seq
		})
		return rows, partsAfter, pruneStats.PartsPruned
	}

	serialRows, serialParts, serialPruned := run(t, 1, 1, false)
	parallelRows, parallelParts, parallelPruned := run(t, 8, 8, false)
	autoRows, autoParts, _ := run(t, 8, 8, true)

	if serialParts != parallelParts || serialPruned != parallelPruned {
		t.Fatalf("parts/pruned mismatch: serial=(%d,%d) parallel=(%d,%d)", serialParts, serialPruned, parallelParts, parallelPruned)
	}
	if autoParts != serialParts {
		t.Fatalf("auto codec parts mismatch: auto=%d serial=%d", autoParts, serialParts)
	}
	if len(serialRows) != len(parallelRows) || len(serialRows) != len(autoRows) {
		t.Fatalf("row count mismatch: serial=%d parallel=%d auto=%d", len(serialRows), len(parallelRows), len(autoRows))
	}
	for i := range serialRows {
		if serialRows[i] != parallelRows[i] {
			t.Fatalf("parallel row[%d] mismatch:\ngot:  %+v\nwant: %+v", i, parallelRows[i], serialRows[i])
		}
		if serialRows[i] != autoRows[i] {
			t.Fatalf("auto codec row[%d] mismatch:\ngot:  %+v\nwant: %+v", i, autoRows[i], serialRows[i])
		}
	}
}

func BenchmarkI6FastCompactGlobalSortMergeMultiColumn(b *testing.B) {
	ctx := context.Background()
	const numBatches = 24
	const rowsPerBatch = 1000
	const totalRows = numBatches * rowsPerBatch

	modes := []struct {
		name           string
		scatterWorkers int
		bucketWorkers  int
	}{
		{name: "serial_1x1", scatterWorkers: 1, bucketWorkers: 1},
		{name: "legacy_4x6", scatterWorkers: 4, bucketWorkers: 6},
		{name: "scaled_auto", scatterWorkers: 0, bucketWorkers: 0},
	}

	for _, mode := range modes {
		b.Run(mode.name, func(b *testing.B) {
			prevScatter := globalSortScatterWorkersOverride
			prevBucket := globalSortMergeBucketWorkersOverride
			globalSortScatterWorkersOverride = mode.scatterWorkers
			globalSortMergeBucketWorkersOverride = mode.bucketWorkers
			defer func() {
				globalSortScatterWorkersOverride = prevScatter
				globalSortMergeBucketWorkersOverride = prevBucket
			}()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				iterDir := b.TempDir()
				if err := backenddb.SaveFormatConfig(iterDir, backenddb.FormatConfig{
					RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
				}); err != nil {
					b.Fatalf("SaveFormatConfig: %v", err)
				}
				d, err := backenddb.Open(backenddb.Options{
					Dir:                    iterDir,
					DisableBackgroundPrune: true,
				})
				if err != nil {
					b.Fatalf("open iter db: %v", err)
				}
				mgr := NewCollectionManager(d)
				col := i6FastCompactCreateMultiTypeCollection(b, mgr, "bench_mt", true)
				i6FastCompactSeedMultiTypeBatches(b, col, numBatches, rowsPerBatch)
				b.StartTimer()
				compacted, _, _, rowsCompacted, _, err := runGlobalSortMergeCompact(ctx, col, 2000, 0)
				b.StopTimer()
				if err != nil {
					b.Fatalf("global sort compact: %v", err)
				}
				if !compacted || rowsCompacted != totalRows {
					b.Fatalf("unexpected stats: compacted=%v rows=%d", compacted, rowsCompacted)
				}
				_ = mgr.Close()
				_ = d.Close()
			}
			b.ReportMetric(float64(totalRows), "rows/op")
		})
	}
}

func TestResolveGlobalSortMergeBucketWorkersForWideSchema(t *testing.T) {
	// Narrow 8-column table on a 29 GiB host (7.25 GiB auto budget, 16 cores)
	// keeps full 16-worker concurrency.
	narrowCols := make([]ColumnStoreColumn, 8)
	for i := range narrowCols {
		narrowCols[i] = ColumnStoreColumn{Name: fmt.Sprintf("c%d", i), ValueType: ColumnStoreValueInt64}
	}
	narrowTarget := estimateGlobalSortBucketWorkerPeakBytes(narrowCols, 1_000_000)
	if narrowTarget != globalSortMergeAutoPerWorkerTargetBytes {
		t.Fatalf("narrowTarget=%d want %d", narrowTarget, globalSortMergeAutoPerWorkerTargetBytes)
	}
	narrowWorkers, _ := resolveGlobalSortMergeBucketWorkersAndBudgetWithTargetInputs(0, 96, 16, 0, 7<<30, narrowTarget)
	if narrowWorkers != 16 {
		t.Fatalf("narrowWorkers=%d want 16", narrowWorkers)
	}

	// Wide 105-column table (~1M rows/part) on a 29-32 GiB host (7.25-8 GiB
	// auto budget, 16 cores) caps concurrent bucket workers so peak RSS stays
	// well within host memory while inner column-fill workers absorb spare cores.
	wideCols := make([]ColumnStoreColumn, 105)
	for i := range wideCols {
		vt := ColumnStoreValueInt64
		if i%3 == 0 {
			vt = ColumnStoreValueString
		} else if i%5 == 0 {
			vt = ColumnStoreValueInt16
		}
		wideCols[i] = ColumnStoreColumn{Name: fmt.Sprintf("w%d", i), ValueType: vt}
	}
	wideTarget := estimateGlobalSortBucketWorkerPeakBytes(wideCols, 1_041_641)
	if wideTarget < 1<<30 || wideTarget > 2<<30 {
		t.Fatalf("wideTarget=%d want in [1GiB, 2GiB]", wideTarget)
	}
	wideWorkers29G, _ := resolveGlobalSortMergeBucketWorkersAndBudgetWithTargetInputs(0, 96, 16, 0, (29<<30)/4, wideTarget)
	if wideWorkers29G < 3 || wideWorkers29G > 6 {
		t.Fatalf("wideWorkers29G=%d want in [3, 6]", wideWorkers29G)
	}
	wideWorkers32G, _ := resolveGlobalSortMergeBucketWorkersAndBudgetWithTargetInputs(0, 96, 16, 0, 8<<30, wideTarget)
	if wideWorkers32G < 4 || wideWorkers32G > 7 {
		t.Fatalf("wideWorkers32G=%d want in [4, 7]", wideWorkers32G)
	}
	// Overflow safety for huge targetRows.
	hugeTarget := estimateGlobalSortBucketWorkerPeakBytes(wideCols, math.MaxInt)
	if hugeTarget != 2<<30 {
		t.Fatalf("hugeTarget=%d want 2GiB cap", hugeTarget)
	}
}

func TestGlobalSortMergePhase1InMemFastPathAndSpillControl(t *testing.T) {
	ctx := context.Background()
	const (
		numParts    = 8
		rowsPerPart = 250
		totalRows   = numParts * rowsPerPart
		targetRows  = 400 // forces numBuckets > 1
	)

	type rowKey struct {
		counterID int64
		eventDate string
		userID    int64
		url       string
		noteNull  bool
		note      string
	}

	seedOverlapping := func(t *testing.T, col *Collection) {
		t.Helper()
		for p := 0; p < numParts; p++ {
			ids := make([][]byte, rowsPerPart)
			docs := make([][]byte, rowsPerPart)
			for r := 0; r < rowsPerPart; r++ {
				globalIdx := p*rowsPerPart + r
				// Deliberately overlap CounterID across all 8 parts so the disjoint
				// directGroups fast path is NOT eligible.
				counterID := int64((r*numParts + p) % 500)
				eventDate := fmt.Sprintf("2025-01-%02d", (globalIdx%28)+1)
				userID := int64(globalIdx)
				noteVal := "null"
				if globalIdx%3 != 0 {
					noteVal = fmt.Sprintf(`"n-%d"`, globalIdx%17)
				}
				payload := fmt.Sprintf(`{"CounterID":%d,"EventDate":%q,"UserID":%d,"URL":%q,"Note":%s}`,
					counterID, eventDate, userID, fmt.Sprintf("https://example.com/%d", globalIdx%31), noteVal)
				ids[r] = []byte(fmt.Sprintf("%08d", globalIdx))
				docs[r] = []byte(payload)
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch part %d: %v", p, err)
			}
		}
	}

	readAllRows := func(t *testing.T, col *Collection) []rowKey {
		t.Helper()
		var got []rowKey
		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"CounterID", "EventDate", "UserID", "URL", "Note"}, ColumnarBatchScanOptions{
			Workers: 1,
		}, func(_ int, batch *ProjectedColumnBatch) error {
			for r := 0; r < batch.Rows; r++ {
				dt := batch.Columns[1].Dict[batch.Columns[1].DictCodes[r]]
				u := batch.Columns[3].Dict[batch.Columns[3].DictCodes[r]]
				noteNull := batch.Columns[4].Valid != nil && !batch.Columns[4].Valid[r]
				note := ""
				if !noteNull {
					note = batch.Columns[4].Dict[batch.Columns[4].DictCodes[r]]
				}
				got = append(got, rowKey{
					counterID: batch.Columns[0].Int64s[r],
					eventDate: dt,
					userID:    batch.Columns[2].Int64s[r],
					url:       u,
					noteNull:  noteNull,
					note:      note,
				})
			}
			return nil
		})
		if err != nil {
			t.Fatalf("ScanProjectedColumnsParallel: %v", err)
		}
		return got
	}

	runCase := func(t *testing.T, name string, memBudget int64) (rows []rowKey, partsAfter int, spillChunks, inMemCount int64) {
		t.Helper()
		dir := t.TempDir()
		d := openGlobalSortCompactTestDB(t, dir)
		defer func() { _ = d.Close() }()
		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		col := createGlobalSortHitsSchemaCollection(t, mgr, name, false)
		seedOverlapping(t, col)

		spillBefore := globalSortMergePhase1ScatterSpillChunks.Load()
		inMemBefore := globalSortMergePhase1ScatterInMemCompactions.Load()

		compacted, partsBefore, pAfter, rowsCompacted, _, err := runGlobalSortMergeCompact(ctx, col, targetRows, memBudget)
		if err != nil {
			t.Fatalf("compact(budget=%d): %v", memBudget, err)
		}
		if !compacted || partsBefore != numParts || rowsCompacted != totalRows {
			t.Fatalf("compact(budget=%d): compacted=%v partsBefore=%d rowsCompacted=%d want true/%d/%d",
				memBudget, compacted, partsBefore, rowsCompacted, numParts, totalRows)
		}
		spillChunks = globalSortMergePhase1ScatterSpillChunks.Load() - spillBefore
		inMemCount = globalSortMergePhase1ScatterInMemCompactions.Load() - inMemBefore

		if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
			t.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
		}
		verifyGlobalSortColumnAssetGC(t, ctx, col)
		rows = readAllRows(t, col)
		if len(rows) != totalRows {
			t.Fatalf("compact(budget=%d): scanned %d rows want %d", memBudget, len(rows), totalRows)
		}
		return rows, pAfter, spillChunks, inMemCount
	}

	// Positive test: generous budget fits completely in RAM (0 Phase 1 spill chunks).
	inMemRows, inMemParts, inMemSpillChunks, inMemCount := runCase(t, "a6_inmem", 64<<20)
	if inMemSpillChunks != 0 {
		t.Fatalf("expected 0 Phase 1 scatter spill chunks on in-mem fast path, got %d", inMemSpillChunks)
	}
	if inMemCount == 0 {
		t.Fatalf("expected in-mem Phase 1 scatter fast path activation counter > 0, got 0")
	}

	// Negative control: tight budget MUST spill cleanly to disk.
	spillRows, spillParts, forcedSpillChunks, forcedInMemCount := runCase(t, "a6_spill", 128<<10)
	if forcedSpillChunks == 0 {
		t.Fatalf("expected Phase 1 scatter spill chunks > 0 under tight budget, got 0")
	}
	if forcedInMemCount != 0 {
		t.Fatalf("expected in-mem fast path counter == 0 under tight budget, got %d", forcedInMemCount)
	}

	if inMemParts != spillParts {
		t.Fatalf("partsAfter mismatch: inMem=%d spill=%d", inMemParts, spillParts)
	}
	for i := range inMemRows {
		if inMemRows[i] != spillRows[i] {
			t.Fatalf("row %d mismatch between in-mem and spill paths:\n  inMem=%+v\n  spill=%+v", i, inMemRows[i], spillRows[i])
		}
	}
}

func TestGlobalSortMergePhase1InMemFallbackPayloadBudgetSpill(t *testing.T) {
	// 1. Unit check: recomputeEstimatedBytes counts all backing slices on fallback values.
	vecCol := ColumnStoreColumn{
		Name:       "Vec",
		Path:       "Vec",
		ValueType:  ColumnStoreValueFloat32Vector,
		VectorDims: 1024,
		Owner:      TypedStorageOwnerColumnPart,
	}
	bkt := newCompactSortBucket([]ColumnStoreColumn{vecCol}, 0)
	bkt.cols[0].appendFallback(columnDeclaredValue{
		Type:               ColumnStoreValueFloat32Vector,
		Present:            true,
		String:             strings.Repeat("s", 100),
		StringBytes:        make([]byte, 120),
		Bytes:              make([]byte, 200),
		DenseNumericVector: make([]byte, 300),
		Float32Vector:      make([]float32, 1024), // 4096 bytes
		Uint32List:         make([]uint32, 50),    // 200 bytes
		AdjacencyList:      make([]uint32, 25),    // 100 bytes
	})
	est := bkt.recomputeEstimatedBytes()
	wantPayload := int64(256 + 100 + 120 + 200 + 300 + 1024*4 + 50*4 + 25*4)
	if est < wantPayload {
		t.Fatalf("recomputeEstimatedBytes()=%d want >= %d (must include fallback backing slices)", est, wantPayload)
	}
	// Verify atomic pre-append reservation refuses over-budget requests without modifying total.
	var total atomic.Int64
	total.Store(80)
	if reserveGlobalSortInMemBytes(&total, 100, 21) {
		t.Fatalf("expected reservation over budget to fail")
	}
	if got := total.Load(); got != 80 {
		t.Fatalf("failed reservation mutated total: got %d want 80", got)
	}
	if !reserveGlobalSortInMemBytes(&total, 100, 20) || total.Load() != 100 {
		t.Fatalf("expected exact-fit reservation to succeed with total=100, got %d", total.Load())
	}

	// Verify appendPointerFreePartToCompactBucket tracks fallbackBytes on the direct path.
	directBkt := newCompactSortBucket([]ColumnStoreColumn{vecCol}, 0)
	var directIDs globalSortPartIDs
	directIDs.isDenseRange = true
	directIDs.baseID = 1
	directPartBuf := globalSortTypedPartBuffer{
		rows: 1,
		columns: []globalSortTypedPartCol{
			{
				kind:      gsPartColFallback,
				valueType: ColumnStoreValueFloat32Vector,
				colName:   "Vec",
				fallbackVals: []columnDeclaredValue{
					{
						Type:          ColumnStoreValueFloat32Vector,
						Present:       true,
						Float32Vector: make([]float32, 1024), // 4096 bytes
					},
				},
			},
		},
	}
	directRoutes := []insertOnlyColumnRoute{{isTyped: true, srcIdx: 0}}
	if err := appendPointerFreePartToCompactBucket(directBkt, &directIDs, 1, directRoutes, &directPartBuf, nil); err != nil {
		t.Fatalf("appendPointerFreePartToCompactBucket: %v", err)
	}
	if directEst := directBkt.recomputeEstimatedBytes(); directEst < 4096+256 {
		t.Fatalf("direct path recomputeEstimatedBytes()=%d want >= %d", directEst, 4096+256)
	}

	// 2. Integration check: overlapping parts with highly compressible Float32Vector
	// payloads whose pre-flight estimate fits inside memBudget, while retained decoded
	// fallback payload bytes exceed memBudget, MUST fall back cleanly to Phase 2 spill.
	ctx := context.Background()
	const (
		numParts    = 4
		rowsPerPart = 64
		totalRows   = numParts * rowsPerPart
		vecDims     = 512 // 2048 bytes/row decoded (~512 KiB total decoded across 256 rows)
		targetRows  = 128
	)
	dir := t.TempDir()
	d := openGlobalSortCompactTestDB(t, dir)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	meta := &CollectionMeta{
		Name: "a6_vec_spill",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled: true,
				Columns: []ColumnStoreColumn{
					{Name: "CounterID", Path: "CounterID", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
					{Name: "Vec", Path: "Vec", ValueType: ColumnStoreValueFloat32Vector, VectorDims: vecDims, Owner: TypedStorageOwnerColumnPart},
				},
				SortKey:                 []ColumnSortKey{{Column: "CounterID"}},
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
			},
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("a6_vec_spill")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Identical zero/constant vector compresses tightly on disk while expanding to
	// 2048 bytes/row (> 512 KiB total) when decoded into fallback slices.
	var vecBuilder strings.Builder
	vecBuilder.WriteByte('[')
	for i := 0; i < vecDims; i++ {
		if i > 0 {
			vecBuilder.WriteByte(',')
		}
		vecBuilder.WriteByte('0')
	}
	vecBuilder.WriteByte(']')
	vecJSON := vecBuilder.String()

	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			globalIdx := p*rowsPerPart + r
			counterID := int64((r*numParts + p) % 100)
			ids[r] = []byte(fmt.Sprintf("%08d", globalIdx))
			docs[r] = []byte(fmt.Sprintf(`{"CounterID":%d,"Vec":%s}`, counterID, vecJSON))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	// Budget comfortably exceeds the old flat estimate (~256*256B = ~64 KiB plus small
	// compressed disk bytes) yet is well below the true ~512 KiB decoded vector payload.
	// Directly assert partitionInsertOnlyPartsInMemory returns
	// errGlobalSortInMemBudgetExceeded for this fixture under memBudget
	// (independent of whether preflight estimates would skip it).
	const memBudget = 256 << 10
	state, closeState, err := col.loadColumnStoreCompactionState(ctx)
	if err != nil {
		t.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	view, err := col.prepareColumnPhysicalScanSnapshotViewAtSnapshotWithSidecars(
		state.snap,
		state.catalog,
		state.meta.Name,
		state.baseRoot,
		state.cfg,
		true,
		columnManifestScanNoSidecars(),
	)
	if err != nil {
		closeState()
		t.Fatalf("prepareColumnPhysicalScanSnapshotViewAtSnapshotWithSidecars: %v", err)
	}
	typedRefsByGen, err := typedColumnPhysicalQueryRefsByGeneration(view)
	if err != nil {
		closeState()
		t.Fatalf("typedColumnPhysicalQueryRefsByGeneration: %v", err)
	}
	colRoutes, expectedRowCols, _, err := state.buildInsertOnlyColumnRoutes()
	if err != nil {
		closeState()
		t.Fatalf("buildInsertOnlyColumnRoutes: %v", err)
	}
	typedFields := columnStoreTypedColumnPartFields(state.cfg)
	sortColIdxInTyped := []int{0}
	for i, f := range typedFields {
		if f.Name == "CounterID" {
			sortColIdxInTyped[0] = i
			break
		}
	}
	sortDirs := []ColumnSortDirection{ColumnSortAscending}
	buckets, _, inMemErr := col.partitionInsertOnlyPartsInMemory(
		ctx,
		state,
		view,
		typedRefsByGen,
		colRoutes,
		expectedRowCols,
		typedFields,
		sortColIdxInTyped,
		sortDirs,
		nil,
		1,
		ColumnAssetReadIntegrityVerify,
		memBudget,
		memBudget,
	)
	for _, b := range buckets {
		if b != nil {
			b.reset(0)
		}
	}
	closeState()
	if !errors.Is(inMemErr, errGlobalSortInMemBudgetExceeded) {
		t.Fatalf("partitionInsertOnlyPartsInMemory(budget=%d): err=%v want %v", memBudget, inMemErr, errGlobalSortInMemBudgetExceeded)
	}

	spillBefore := globalSortMergePhase1ScatterSpillChunks.Load()
	inMemBefore := globalSortMergePhase1ScatterInMemCompactions.Load()

	compacted, partsBefore, _, rowsCompacted, _, err := runGlobalSortMergeCompact(ctx, col, targetRows, memBudget)
	if err != nil {
		t.Fatalf("compact(budget=%d): %v", memBudget, err)
	}
	if !compacted || partsBefore != numParts || rowsCompacted != totalRows {
		t.Fatalf("compact: compacted=%v partsBefore=%d rowsCompacted=%d want true/%d/%d",
			compacted, partsBefore, rowsCompacted, numParts, totalRows)
	}
	spillChunks := globalSortMergePhase1ScatterSpillChunks.Load() - spillBefore
	inMemCount := globalSortMergePhase1ScatterInMemCompactions.Load() - inMemBefore
	if inMemCount != 0 {
		t.Fatalf("expected in-mem fast path to fall back to spill when decoded fallback payload exceeds budget, got inMemCount=%d", inMemCount)
	}
	if spillChunks == 0 {
		t.Fatalf("expected Phase 1 scatter spill chunks > 0 after fallback payload exceeded budget, got 0")
	}
}

func TestGlobalSortInMemScatterTotalBudgetAndSpillStreamRoundTrip(t *testing.T) {
	// Explicit budget is honored verbatim as the total Phase 1 scatter budget
	// (not divided by worker count), even on 384 GiB hosts.
	if got := resolveGlobalSortInMemScatterTotalBudget(512 << 20); got != 512<<20 {
		t.Fatalf("explicit budget: got %d want %d", got, 512<<20)
	}
	if got := resolveGlobalSortInMemScatterTotalBudgetWithInputs(512<<20, 96<<30); got != 512<<20 {
		t.Fatalf("explicit budget on 384GiB host: got %d want %d", got, 512<<20)
	}
	// Auto budget is deterministic for <= 32 GiB hosts (capped at 4 GiB), halves
	// on mid-tier hosts (64 GiB -> 8 GiB, 96 GiB -> 12 GiB), and scales up to
	// RAM/4 (capped at 96 GiB) on >= 128 GiB hosts regardless of CI runner RAM.
	if got := resolveGlobalSortInMemScatterTotalBudgetWithInputs(0, 4<<30); got != maxGlobalSortInMemAutoTotalBudgetBytes {
		t.Fatalf("16GiB host auto budget: got %d want %d", got, maxGlobalSortInMemAutoTotalBudgetBytes)
	}
	if got := resolveGlobalSortInMemScatterTotalBudgetWithInputs(0, 8<<30); got != maxGlobalSortInMemAutoTotalBudgetBytes {
		t.Fatalf("32GiB host auto budget: got %d want %d", got, maxGlobalSortInMemAutoTotalBudgetBytes)
	}
	if got := resolveGlobalSortInMemScatterTotalBudgetWithInputs(0, 16<<30); got != 8<<30 {
		t.Fatalf("64GiB host auto budget: got %d want %d", got, int64(8<<30))
	}
	if got := resolveGlobalSortInMemScatterTotalBudgetWithInputs(0, 24<<30); got != 12<<30 {
		t.Fatalf("96GiB host auto budget: got %d want %d", got, int64(12<<30))
	}
	if got := resolveGlobalSortInMemScatterTotalBudgetWithInputs(0, 32<<30); got != 32<<30 {
		t.Fatalf("128GiB host auto budget: got %d want %d", got, int64(32<<30))
	}
	if got := resolveGlobalSortInMemScatterTotalBudgetWithInputs(0, 64<<30); got != 64<<30 {
		t.Fatalf("256GiB host auto budget: got %d want %d", got, int64(64<<30))
	}
	if got := resolveGlobalSortInMemScatterTotalBudgetWithInputs(0, 96<<30); got != maxGlobalSortInMemHighRAMAutoTotalBudgetBytes {
		t.Fatalf("384GiB host auto budget: got %d want %d", got, maxGlobalSortInMemHighRAMAutoTotalBudgetBytes)
	}
	if got := resolveGlobalSortInMemScatterTotalBudgetWithInputs(0, 128<<30); got != maxGlobalSortInMemHighRAMAutoTotalBudgetBytes {
		t.Fatalf("512GiB host auto budget cap: got %d want %d", got, maxGlobalSortInMemHighRAMAutoTotalBudgetBytes)
	}
	auto := resolveGlobalSortInMemScatterTotalBudget(0)
	if auto <= 0 || auto > maxGlobalSortInMemHighRAMAutoTotalBudgetBytes {
		t.Fatalf("auto budget out of bounds: got %d (max %d)", auto, maxGlobalSortInMemHighRAMAutoTotalBudgetBytes)
	}

	// Spill chunk estimate covers header, dense row IDs, and fixed scalar columns.
	cols := []ColumnStoreColumn{
		{Name: "a", ValueType: ColumnStoreValueInt64},
		{Name: "b", ValueType: ColumnStoreValueInt32},
		{Name: "c", ValueType: ColumnStoreValueBool},
		{Name: "d", ValueType: ColumnStoreValueString},
	}
	partIDs := &globalSortPartIDs{isDenseRange: true}
	const n = 100
	wantMin := 4 + n*9 + (1 + n*8) + (1 + n*4) + (1 + n) + (5 + n)
	if got := estimateGlobalSortSpillChunkBytes(cols, partIDs, n); got < wantMin {
		t.Fatalf("estimateGlobalSortSpillChunkBytes: got %d want >= %d", got, wantMin)
	}

	// Verify both S2-compressed and uncompressed fallback spill frames
	// round-trip through globalSortSpillStream with pre-sized buffers.
	t.Run("compressed_and_uncompressed", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "chunk.spill")
		f, err := os.Create(path)
		if err != nil {
			t.Fatalf("create spill file: %v", err)
		}
		bw := bufio.NewWriterSize(f, 4096)
		var compBuf []byte
		p1 := bytes.Repeat([]byte("alpha-beta-gamma-"), 64)    // 1088 B, compressible
		p2 := bytes.Repeat([]byte("delta-epsilon-zeta-"), 128) // 2432 B, compressible
		p3 := []byte("small-uncompressed-frame")               // < 1024 B, uncompressed
		if err := writeGlobalSortSpillFrame(bw, p1, &compBuf); err != nil {
			t.Fatalf("write frame 1: %v", err)
		}
		if err := writeGlobalSortSpillFrame(bw, p2, &compBuf); err != nil {
			t.Fatalf("write frame 2: %v", err)
		}
		if err := writeGlobalSortSpillFrame(bw, p3, &compBuf); err != nil {
			t.Fatalf("write frame 3: %v", err)
		}
		if err := bw.Flush(); err != nil {
			t.Fatalf("flush: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close writer: %v", err)
		}

		// Verify on-disk file shrunk substantially due to S2 compression of p1+p2.
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat spill file: %v", err)
		}
		rawTotal := int64(len(p1) + len(p2) + len(p3) + 12)
		if info.Size() >= rawTotal/3 {
			t.Fatalf("expected compressed spill file << raw (%d bytes vs raw %d bytes)", info.Size(), rawTotal)
		}

		stream, err := openGlobalSortSpillStream(path)
		if err != nil {
			t.Fatalf("openGlobalSortSpillStream: %v", err)
		}
		defer func() { _ = stream.close() }()

		for idx, want := range [][]byte{p1, p2, p3} {
			got, ok, err := stream.nextChunk()
			if err != nil || !ok || !bytes.Equal(got, want) {
				t.Fatalf("frame %d mismatch: ok=%v err=%v len=%d want=%d", idx+1, ok, err, len(got), len(want))
			}
		}
		if _, ok, err := stream.nextChunk(); err != nil || ok {
			t.Fatalf("expected EOF: ok=%v err=%v", ok, err)
		}
	})
}

func TestGlobalSortMergePhase1InMemBetweenPerWorkerAndTotalBudget(t *testing.T) {
	ctx := context.Background()
	prevWorkers := globalSortMergeBucketWorkersOverride
	globalSortMergeBucketWorkersOverride = 4
	defer func() { globalSortMergeBucketWorkersOverride = prevWorkers }()

	const (
		numParts    = 8
		rowsPerPart = 250
		totalRows   = numParts * rowsPerPart
		targetRows  = 400
	)

	dir := t.TempDir()
	d := openGlobalSortCompactTestDB(t, dir)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	col := createGlobalSortHitsSchemaCollection(t, mgr, "a6_between_budgets", false)
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			globalIdx := p*rowsPerPart + r
			counterID := int64((r*numParts + p) % 500)
			eventDate := fmt.Sprintf("2025-01-%02d", (globalIdx%28)+1)
			payload := fmt.Sprintf(`{"CounterID":%d,"EventDate":%q,"UserID":%d,"URL":%q,"Note":"n-%d"}`,
				counterID, eventDate, globalIdx, fmt.Sprintf("https://example.com/%d", globalIdx%31), globalIdx%17)
			ids[r] = []byte(fmt.Sprintf("%08d", globalIdx))
			docs[r] = []byte(payload)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	state, closeState, err := col.loadColumnStoreCompactionState(ctx)
	if err != nil {
		t.Fatalf("loadColumnStoreCompactionState: %v", err)
	}
	view, err := col.prepareColumnPhysicalScanSnapshotViewAtSnapshotWithSidecars(
		state.snap,
		state.catalog,
		state.meta.Name,
		state.baseRoot,
		state.cfg,
		true,
		columnManifestScanNoSidecars(),
	)
	if err != nil {
		closeState()
		t.Fatalf("prepareColumnPhysicalScanSnapshotViewAtSnapshotWithSidecars: %v", err)
	}
	typedRefsByGen, err := typedColumnPhysicalQueryRefsByGeneration(view)
	if err != nil {
		closeState()
		t.Fatalf("typedColumnPhysicalQueryRefsByGeneration: %v", err)
	}
	totalEstBytes := estimateGlobalSortTotalInputBytes(view.AssetRefs, typedRefsByGen, state.cfg.Columns)
	cols := state.cfg.Columns
	closeState()

	if totalEstBytes <= 0 {
		t.Fatalf("expected positive totalEstBytes, got %d", totalEstBytes)
	}
	// Choose a total budget strictly above totalEstBytes whose per-worker share
	// (totalBudget / 4) is strictly below totalEstBytes.
	memBudget := totalEstBytes * 2
	workers, perWorkerBudget := resolveGlobalSortMergeBucketWorkersAndBudgetForSchema(memBudget, 4, cols, targetRows)
	if workers < 2 {
		t.Fatalf("expected multiple bucket workers, got %d", workers)
	}
	if !(totalEstBytes > perWorkerBudget && totalEstBytes <= memBudget) {
		t.Fatalf("expected perWorkerBudget(%d) < totalEstBytes(%d) <= memBudget(%d)", perWorkerBudget, totalEstBytes, memBudget)
	}

	spillBefore := globalSortMergePhase1ScatterSpillChunks.Load()
	inMemBefore := globalSortMergePhase1ScatterInMemCompactions.Load()

	compacted, partsBefore, _, rowsCompacted, _, err := runGlobalSortMergeCompact(ctx, col, targetRows, memBudget)
	if err != nil {
		t.Fatalf("compact(budget=%d): %v", memBudget, err)
	}
	if !compacted || partsBefore != numParts || rowsCompacted != totalRows {
		t.Fatalf("compact(budget=%d): compacted=%v partsBefore=%d rowsCompacted=%d want true/%d/%d",
			memBudget, compacted, partsBefore, rowsCompacted, numParts, totalRows)
	}
	spillChunks := globalSortMergePhase1ScatterSpillChunks.Load() - spillBefore
	inMemCount := globalSortMergePhase1ScatterInMemCompactions.Load() - inMemBefore
	if inMemCount == 0 {
		t.Fatalf("expected in-mem fast path when totalEstBytes(%d) is between perWorker(%d) and total(%d)", totalEstBytes, perWorkerBudget, memBudget)
	}
	if spillChunks != 0 {
		t.Fatalf("expected 0 Phase 1 spill chunks, got %d", spillChunks)
	}
}

func TestGlobalSortSpillFramedDirectWriteRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "framed.spill")
	fh, err := os.Create(path)
	if err != nil {
		t.Fatalf("create spill file: %v", err)
	}
	w := &globalSortSpillBucketWriter{
		path: path,
		file: fh,
		bw:   bufio.NewWriterSize(fh, 4096),
	}

	makeFramed := func(payload []byte) []byte {
		framed := make([]byte, 4+len(payload))
		binary.LittleEndian.PutUint32(framed[:4], uint32(len(payload)))
		copy(framed[4:], payload)
		return framed
	}

	// 1. Small buffered frame (leaves Buffered() > 0).
	p1 := bytes.Repeat([]byte("small-buffered-"), 16)
	// 2. Large frame >= bw.Size() while Buffered() > 0 (must flush then direct-write).
	p2 := bytes.Repeat([]byte("large-direct-"), 512)
	// 3. Large frame >= bw.Size() while Buffered() == 0 (direct-write path).
	p3 := bytes.Repeat([]byte("large-clean-"), 600)
	// 4. Trailing small buffered frame.
	p4 := bytes.Repeat([]byte("tail-"), 10)

	for i, p := range [][]byte{p1, p2, p3, p4} {
		if err := w.appendFramedChunk(makeFramed(p), i+1); err != nil {
			t.Fatalf("appendFramedChunk(%d): %v", i, err)
		}
	}
	if err := w.close(); err != nil {
		t.Fatalf("close writer: %v", err)
	}
	if w.rows != 10 {
		t.Fatalf("rows=%d want 10", w.rows)
	}

	stream, err := openGlobalSortSpillStream(path)
	if err != nil {
		t.Fatalf("openGlobalSortSpillStream: %v", err)
	}
	defer func() { _ = stream.close() }()

	for i, want := range [][]byte{p1, p2, p3, p4} {
		got, ok, err := stream.nextChunk()
		if err != nil || !ok || !bytes.Equal(got, want) {
			t.Fatalf("frame %d mismatch: ok=%v err=%v len=%d want=%d", i, ok, err, len(got), len(want))
		}
	}
	if _, ok, err := stream.nextChunk(); err != nil || ok {
		t.Fatalf("expected EOF: ok=%v err=%v", ok, err)
	}
}

func TestGlobalSortPhase3AutoBudgetCapAndScratchTrim(t *testing.T) {
	// 1. Wide 105-column schema (ClickBench shape) with deterministic high-RAM
	// and constrained-RAM inputs (host-independent of GOMEMLIMIT/GOMAXPROCS).
	wideCols := make([]ColumnStoreColumn, 105)
	for i := range wideCols {
		vt := ColumnStoreValueInt64
		if i%5 == 0 {
			vt = ColumnStoreValueString
		}
		wideCols[i] = ColumnStoreColumn{
			Name:       fmt.Sprintf("c%d", i),
			Path:       fmt.Sprintf("c%d", i),
			ValueType:  vt,
			Dictionary: vt == ColumnStoreValueString,
			Owner:      TypedStorageOwnerColumnPart,
		}
	}
	// <= 20 GiB host (16 cores, 5 GiB raw auto budget) must clamp to
	// maxGlobalSortPhase3AutoTotalBudgetBytes (2.5 GiB) -> 4 workers, >= 512 MiB each.
	workers, perWorker := resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
		0, 80, 16, 0, 5<<30, wideCols, 131072,
	)
	if workers < 1 || workers > 4 {
		t.Fatalf("<=20GiB wide auto Phase 3 bucketWorkers=%d, want in [1,4]", workers)
	}
	if perWorker < (512 << 20) {
		t.Fatalf("<=20GiB wide auto Phase 3 perWorkerBudget=%d, want >= 512 MiB", perWorker)
	}
	// 32 GiB host (16 cores, 8 GiB raw auto budget -> 4 GiB Phase 3 total) scales
	// smoothly past 4 workers with > 512 MiB per worker.
	w32, perW32 := resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
		0, 80, 16, 0, 8<<30, wideCols, 131072,
	)
	if w32 < 5 || w32 > 16 {
		t.Fatalf("32GiB wide auto Phase 3 bucketWorkers=%d, want in [5,16]", w32)
	}
	if perW32 <= (512 << 20) {
		t.Fatalf("32GiB wide auto Phase 3 perWorkerBudget=%d, want > 512 MiB", perW32)
	}
	// Continuity guard: with a single non-empty bucket, crossing 5 GiB raw auto
	// budget by 2 bytes must not abruptly jump the per-worker cap from 512 MiB to 2 GiB.
	_, singleAtCut := resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
		0, 1, 16, 0, 5<<30, wideCols, 131072,
	)
	_, singleJustAbove := resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
		0, 1, 16, 0, (5<<30)+2, wideCols, 131072,
	)
	if singleAtCut != defaultGlobalSortMergeMemoryBudgetBytes {
		t.Fatalf("single-bucket at 5GiB rawAuto=%d, want %d", singleAtCut, int64(defaultGlobalSortMergeMemoryBudgetBytes))
	}
	if singleJustAbove != defaultGlobalSortMergeMemoryBudgetBytes+1 {
		t.Fatalf("single-bucket at 5GiB+2 rawAuto=%d, want smooth %d (no 4x jump)", singleJustAbove, int64(defaultGlobalSortMergeMemoryBudgetBytes)+1)
	}
	// 48 GiB host (rawAuto = 12 GiB -> 6 GiB Phase 3 total) preserves full 2 GiB
	// per-worker / direct-compaction ceiling (no regression above 32 GiB).
	_, single48GiB := resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
		0, 1, 16, 0, 12<<30, wideCols, 131072,
	)
	if single48GiB != maxGlobalSortPhase3HighRAMPerWorkerBudgetBytes {
		t.Fatalf("single-bucket at 48GiB host (12GiB rawAuto)=%d, want full %d",
			single48GiB, int64(maxGlobalSortPhase3HighRAMPerWorkerBudgetBytes))
	}
	// resolveGlobalSortInMemSortWorkers reduces concurrency before spilling when
	// all 16 concurrent sort scratches exceed the in-memory budget but 4 fit,
	// AND skips sort scratch for buckets <= splitThreshold (which Phase 3 never sorts).
	inMemTestBuckets := make([]*compactSortBucket, 16)
	for i := range inMemTestBuckets {
		inMemTestBuckets[i] = &compactSortBucket{rows: 10000} // 10000 * 68 = 680,000 B scratch each
	}
	if gotW := resolveGlobalSortInMemSortWorkers(inMemTestBuckets, nil, 16, 3_000_000, 0); gotW != 4 {
		t.Fatalf("resolveGlobalSortInMemSortWorkers(budget=3MB, split=0)=%d, want 4", gotW)
	}
	if gotW := resolveGlobalSortInMemSortWorkers(inMemTestBuckets, nil, 16, 500_000, 0); gotW != 0 {
		t.Fatalf("resolveGlobalSortInMemSortWorkers(budget=500KB, split=0)=%d, want 0 (spill)", gotW)
	}
	if gotW := resolveGlobalSortInMemSortWorkers(inMemTestBuckets, nil, 16, 500_000, 10000); gotW != 16 {
		t.Fatalf("resolveGlobalSortInMemSortWorkers(budget=500KB, split=10000)=%d, want 16 (no sort scratch needed)", gotW)
	}
	// resolveGlobalSortDirectWorkersAndBudget reduces concurrency before rejecting
	// direct compaction when a 250 MiB group exceeds 491.5 MiB/2 at 8 workers but
	// fits at 7 workers under 7864 MiB raw auto budget (3932 MiB Phase 3 total).
	int105Cols := make([]ColumnStoreColumn, 105)
	for i := range int105Cols {
		int105Cols[i] = ColumnStoreColumn{Name: fmt.Sprintf("i%d", i), Path: fmt.Sprintf("i%d", i), ValueType: ColumnStoreValueInt64}
	}
	directW, directB := resolveGlobalSortDirectWorkersAndBudgetWithInputs(
		0, 8, 250<<20, 16, 0, 7864<<20, int105Cols, 32768,
	)
	if directW < 1 || directW >= 8 || directB/2 < (250<<20) {
		t.Fatalf("direct compaction concurrency reduction got workers=%d budget=%d, want workers in [1,7] with budget/2 >= 250 MiB",
			directW, directB)
	}
	// Constrained host (e.g. GOMEMLIMIT=1GiB -> ~341 MiB raw auto budget) must
	// drop to 1 worker and stay within the constrained budget.
	lowWorkers, lowPerWorker := resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
		0, 80, 16, 0, 341<<20, wideCols, 131072,
	)
	if lowWorkers != 1 || lowPerWorker != (341<<20) {
		t.Fatalf("constrained auto Phase 3 got workers=%d perWorker=%d, want 1 / %d",
			lowWorkers, lowPerWorker, 341<<20)
	}

	// 2. globalSortSpillStream.close() releases oversized rawBuf and compBuf
	// (> 4 MiB) while retaining modest buffers.
	bigStream := &globalSortSpillStream{
		rawBuf:  make([]byte, 0, globalSortSpillStreamMaxRetainRawBufBytes+1024),
		compBuf: make([]byte, 0, globalSortSpillStreamMaxRetainRawBufBytes+2048),
	}
	if err := bigStream.close(); err != nil {
		t.Fatalf("bigStream.close(): %v", err)
	}
	if bigStream.rawBuf != nil {
		t.Fatalf("expected oversized rawBuf to be released on close, got cap=%d", cap(bigStream.rawBuf))
	}
	if bigStream.compBuf != nil {
		t.Fatalf("expected oversized compBuf to be released on close, got cap=%d", cap(bigStream.compBuf))
	}
	smallStream := &globalSortSpillStream{
		rawBuf:  make([]byte, 0, 64<<10),
		compBuf: make([]byte, 0, 32<<10),
	}
	if err := smallStream.close(); err != nil {
		t.Fatalf("smallStream.close(): %v", err)
	}
	if cap(smallStream.rawBuf) != (64 << 10) {
		t.Fatalf("expected small rawBuf to stay retained, got cap=%d", cap(smallStream.rawBuf))
	}
	if cap(smallStream.compBuf) != (32 << 10) {
		t.Fatalf("expected small compBuf to stay retained, got cap=%d", cap(smallStream.compBuf))
	}

	// 3. compactBucketBatchScratch.trimOversized() releases oversized string
	// scratch slabs whether bloated by packedBytes OR by remap/code tables
	// (e.g. bucketToFinal/usedCodes with small packedBytes), while keeping
	// compact slabs reusable.
	scratch := &compactBucketBatchScratch{
		strColScratch: []compactBucketStrDictBuildScratch{
			{
				packedBytes: make([]byte, 0, compactBucketStrScratchMaxRetainBytes+4096),
				packedLens:  make([]uint32, 0, 1024),
			},
			{
				packedBytes:   make([]byte, 0, 16<<10),
				bucketToFinal: make([]int64, 0, (compactBucketStrScratchMaxRetainBytes/8)+1024),
				usedCodes:     make([]uint32, 0, 1024),
			},
			{
				packedBytes: make([]byte, 0, 32<<10),
				packedLens:  make([]uint32, 0, 64),
			},
		},
	}
	scratch.trimOversized()
	if scratch.strColScratch[0].packedBytes != nil || scratch.strColScratch[0].packedLens != nil {
		t.Fatalf("expected packedBytes-oversized strColScratch[0] to be trimmed")
	}
	if scratch.strColScratch[1].bucketToFinal != nil || scratch.strColScratch[1].usedCodes != nil || scratch.strColScratch[1].packedBytes != nil {
		t.Fatalf("expected bucketToFinal-oversized strColScratch[1] to be trimmed")
	}
	if cap(scratch.strColScratch[2].packedBytes) != (32 << 10) {
		t.Fatalf("expected small strColScratch[2] to stay retained, got cap=%d", cap(scratch.strColScratch[2].packedBytes))
	}
}

func TestGlobalSortMergeHighCore192Scaling(t *testing.T) {
	// Phase 1 scatter workers on a 192-core / 384 GiB host (96 GiB raw auto budget)
	// must scale well beyond the legacy 16-worker ceiling.
	scatter192 := resolveGlobalSortScatterWorkersWithInputs(0, 400, 192, 0, 96<<30)
	if scatter192 < 64 {
		t.Fatalf("resolveGlobalSortScatterWorkersWithInputs(192c, 96GiB)=%d want >= 64", scatter192)
	}

	// Phase 3 bucket workers and per-worker budget for a 105-column ClickBench-like
	// schema on a 192-core / 384 GiB host must scale past 16 workers and allow
	// > 512 MiB per worker so wide buckets do not spuriously spill.
	wide105Cols := make([]ColumnStoreColumn, 105)
	for i := range wide105Cols {
		vt := ColumnStoreValueInt64
		if i%3 == 0 {
			vt = ColumnStoreValueString
		} else if i%5 == 0 {
			vt = ColumnStoreValueInt16
		}
		wide105Cols[i] = ColumnStoreColumn{
			Name:       fmt.Sprintf("w%d", i),
			Path:       fmt.Sprintf("w%d", i),
			ValueType:  vt,
			Dictionary: vt == ColumnStoreValueString,
			Owner:      TypedStorageOwnerColumnPart,
		}
	}
	workers192, perWorker192 := resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
		0, 200, 192, 0, 96<<30, wide105Cols, 256_000,
	)
	if workers192 < 16 {
		t.Fatalf("Phase 3 192c wide workers=%d want >= 16", workers192)
	}
	if perWorker192 <= (512 << 20) {
		t.Fatalf("Phase 3 192c wide perWorkerBudget=%d want > 512 MiB", perWorker192)
	}
	if perWorker192 > maxGlobalSortPhase3HighRAMPerWorkerBudgetBytes {
		t.Fatalf("Phase 3 192c wide perWorkerBudget=%d want <= 2 GiB", perWorker192)
	}

	// Verify <= 20 GiB (rawAuto <= 5 GiB) / 16-core exact parity for Phase 1 scatter,
	// Phase 3 budget, Phase 1 in-mem budget, and spill bucket limits.
	for _, rawAuto := range []int64{4 << 30, 5 << 30} {
		if got := resolveGlobalSortScatterWorkersWithInputs(0, 400, 16, 0, rawAuto); got != 16 {
			t.Fatalf("16c rawAuto=%d scatter workers=%d want 16", rawAuto, got)
		}
		if got := resolveGlobalSortPhase3AutoTotalBudgetBytes(rawAuto); got != maxGlobalSortPhase3AutoTotalBudgetBytes {
			t.Fatalf("<=20GiB rawAuto=%d phase3 budget=%d want %d", rawAuto, got, maxGlobalSortPhase3AutoTotalBudgetBytes)
		}
		if got := resolveGlobalSortInMemScatterTotalBudgetWithInputs(0, rawAuto); got != maxGlobalSortInMemAutoTotalBudgetBytes {
			t.Fatalf("<=20GiB rawAuto=%d inMem budget=%d want %d", rawAuto, got, maxGlobalSortInMemAutoTotalBudgetBytes)
		}
		if got := resolveGlobalSortMaxSpillBucketsWithInputs(16, rawAuto); got != globalSortMaxSpillBuckets {
			t.Fatalf("16c rawAuto=%d maxSpillBuckets=%d want %d", rawAuto, got, globalSortMaxSpillBuckets)
		}
		if got := resolveGlobalSortMaxSpillBucketsWithInputs(192, rawAuto); got != globalSortMaxSpillBuckets {
			t.Fatalf("192c <=20GiB rawAuto=%d maxSpillBuckets=%d want %d", rawAuto, got, globalSortMaxSpillBuckets)
		}
		w16, perW16 := resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
			0, 200, 16, 0, rawAuto, wide105Cols, 256_000,
		)
		if w16 < 1 || w16 > 4 {
			t.Fatalf("16c rawAuto=%d wide Phase 3 workers=%d want in [1,4]", rawAuto, w16)
		}
		if perW16 > defaultGlobalSortMergeMemoryBudgetBytes {
			t.Fatalf("16c rawAuto=%d wide Phase 3 perWorker=%d exceeds 512 MiB cap", rawAuto, perW16)
		}
	}

	// Verify 32 GB cloud VMs (MemTotal ~30.74 GiB -> rawAuto ~7.68 GiB, and 32 GiB -> 8 GiB)
	// scale Phase 3 smoothly at rawAuto/2 without falling off a cliff back to 2.5 GiB.
	for _, rawAuto := range []int64{7864 << 20, 8 << 30} {
		wantP3 := rawAuto / 2
		if got := resolveGlobalSortPhase3AutoTotalBudgetBytes(rawAuto); got != wantP3 {
			t.Fatalf("32GB-VM rawAuto=%d phase3 budget=%d want %d", rawAuto, got, wantP3)
		}
		if got := resolveGlobalSortInMemScatterTotalBudgetWithInputs(0, rawAuto); got != maxGlobalSortInMemAutoTotalBudgetBytes {
			t.Fatalf("32GB-VM rawAuto=%d inMem budget=%d want %d", rawAuto, got, maxGlobalSortInMemAutoTotalBudgetBytes)
		}
		if got := resolveGlobalSortMaxSpillBucketsWithInputs(16, rawAuto); got != globalSortMaxSpillBuckets {
			t.Fatalf("16c 32GB-VM rawAuto=%d maxSpillBuckets=%d want %d", rawAuto, got, globalSortMaxSpillBuckets)
		}
		w32, perW32 := resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
			0, 200, 16, 0, rawAuto, wide105Cols, 256_000,
		)
		if w32 < 5 || w32 > 16 {
			t.Fatalf("16c 32GB-VM rawAuto=%d wide Phase 3 workers=%d want in [5,16]", rawAuto, w32)
		}
		if perW32 <= defaultGlobalSortMergeMemoryBudgetBytes || perW32 > maxGlobalSortPhase3HighRAMPerWorkerBudgetBytes {
			t.Fatalf("16c 32GB-VM rawAuto=%d wide Phase 3 perWorker=%d want in (512MiB, 2GiB]", rawAuto, perW32)
		}
	}

	// Spill bucket fan-out scales to 512 only when maxProcs >= 64 && rawAuto > 8 GiB,
	// and scales per-bucket bufio writer size down to 256 KiB so total bufio RAM stays <= 128 MiB.
	if got := resolveGlobalSortMaxSpillBucketsWithInputs(63, 96<<30); got != globalSortMaxSpillBuckets {
		t.Fatalf("63c 96GiB maxSpillBuckets=%d want %d", got, globalSortMaxSpillBuckets)
	}
	if got := resolveGlobalSortMaxSpillBucketsWithInputs(64, 8<<30); got != globalSortMaxSpillBuckets {
		t.Fatalf("64c 8GiB maxSpillBuckets=%d want %d", got, globalSortMaxSpillBuckets)
	}
	if got := resolveGlobalSortMaxSpillBucketsWithInputs(64, (8<<30)+1); got != globalSortHighCoreMaxSpillBuckets {
		t.Fatalf("64c >8GiB maxSpillBuckets=%d want %d", got, globalSortHighCoreMaxSpillBuckets)
	}
	if got := resolveGlobalSortMaxSpillBucketsWithInputs(192, 96<<30); got != globalSortHighCoreMaxSpillBuckets {
		t.Fatalf("192c 96GiB maxSpillBuckets=%d want %d", got, globalSortHighCoreMaxSpillBuckets)
	}
	if got := resolveGlobalSortSpillWriterBufBytes(256); got != globalSortSpillBufBytes {
		t.Fatalf("256 buckets spillBufBytes=%d want %d", got, globalSortSpillBufBytes)
	}
	if got := resolveGlobalSortSpillWriterBufBytes(512); got != globalSortHighCoreSpillBufBytes {
		t.Fatalf("512 buckets spillBufBytes=%d want %d", got, globalSortHighCoreSpillBufBytes)
	}
	if int64(512)*int64(resolveGlobalSortSpillWriterBufBytes(512)) > 128<<20 {
		t.Fatalf("512 spill writers bufio RAM exceeds 128 MiB")
	}

	// Phase 3 auto budget scaling curve & monotonicity.
	if got := resolveGlobalSortPhase3AutoTotalBudgetBytes(16 << 30); got != 8<<30 {
		t.Fatalf("64GiB host Phase 3 auto budget=%d want %d", got, int64(8<<30))
	}
	if got := resolveGlobalSortPhase3AutoTotalBudgetBytes(96 << 30); got != maxGlobalSortPhase3HighRAMAutoTotalBudgetBytes {
		t.Fatalf("384GiB host Phase 3 auto budget=%d want %d", got, maxGlobalSortPhase3HighRAMAutoTotalBudgetBytes)
	}
	if got := resolveGlobalSortPhase3AutoTotalBudgetBytes(512 << 20); got != 512<<20 {
		t.Fatalf("constrained Phase 3 auto budget=%d want %d", got, int64(512<<20))
	}

	// Explicit memory budgets are strictly honored even on 192-core / 384 GiB inputs.
	const explicitBudget int64 = 256 << 20
	if got := resolveGlobalSortInMemScatterTotalBudgetWithInputs(explicitBudget, 96<<30); got != explicitBudget {
		t.Fatalf("explicit inMem budget=%d want %d", got, explicitBudget)
	}
	if got := resolveGlobalSortScatterWorkersWithInputs(explicitBudget, 400, 192, 0, 96<<30); got != 4 {
		t.Fatalf("explicit 256MiB scatter workers=%d want 4", got)
	}
	expW, expPerW := resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
		explicitBudget, 200, 192, 0, 96<<30, wide105Cols, 256_000,
	)
	if expW != 4 || expPerW != 64<<20 || int64(expW)*expPerW > explicitBudget {
		t.Fatalf("explicit 256MiB Phase 3 got (workers=%d, perWorker=%d), want (4, 64MiB)", expW, expPerW)
	}

	// Cgroup memory limit parser and clamp keep containers on large hosts bounded.
	if got := parseGlobalSortCgroupMemoryLimitBytes("max\n"); got != 0 {
		t.Fatalf("cgroup v2 max parsed as %d, want 0", got)
	}
	if got := parseGlobalSortCgroupMemoryLimitBytes("9223372036854771712\n"); got != 0 {
		t.Fatalf("cgroup v1 unlimited sentinel parsed as %d, want 0", got)
	}
	if got := parseGlobalSortCgroupMemoryLimitBytes("17179869184\n"); got != 16<<30 {
		t.Fatalf("cgroup 16GiB parsed as %d, want %d", got, int64(16<<30))
	}
	if got := resolveGlobalSortRawAutoTotalBudgetBytesWithInputs(96<<30, 16<<30); got != 4<<30 {
		t.Fatalf("cgroup 16GiB clamp on 384GiB host=%d want %d", got, int64(4<<30))
	}
	if got := resolveGlobalSortRawAutoTotalBudgetBytesWithInputs(96<<30, 0); got != 96<<30 {
		t.Fatalf("unlimited cgroup on 384GiB host=%d want %d", got, int64(96<<30))
	}
}

func TestGlobalSortMergeExternalFanInAndFDBudget(t *testing.T) {
	workerCounts := []int{1, 8, 16, 64, 128, 192}
	fdBudgets := []int{128, 256, 512, 1024}

	for _, budget := range fdBudgets {
		for _, workers := range workerCounts {
			maxFanIn, concurrentMergers := resolveGlobalSortMergeExternalFanInAndConcurrencyWithInputs(workers, budget, 0)
			if maxFanIn < 2 || maxFanIn > globalSortMergeMaxFanIn {
				t.Fatalf("workers=%d budget=%d: maxFanIn=%d want in [2, %d]", workers, budget, maxFanIn, globalSortMergeMaxFanIn)
			}
			if got := resolveGlobalSortMergeMaxFanInWithInputs(workers, budget); got != maxFanIn {
				t.Fatalf("workers=%d budget=%d: resolveGlobalSortMergeMaxFanInWithInputs=%d want %d", workers, budget, got, maxFanIn)
			}
			if concurrentMergers < 1 || concurrentMergers > workers {
				t.Fatalf("workers=%d budget=%d: concurrentMergers=%d want in [1, %d]", workers, budget, concurrentMergers, workers)
			}
			if concurrentMergers*maxFanIn > budget {
				t.Fatalf("workers=%d budget=%d: concurrentMergers(%d)*maxFanIn(%d)=%d exceeds budget",
					workers, budget, concurrentMergers, maxFanIn, concurrentMergers*maxFanIn)
			}
			if concurrentMergers*(maxFanIn+1) > budget {
				t.Fatalf("workers=%d budget=%d: concurrentMergers(%d)*(maxFanIn+1)(%d)=%d exceeds budget",
					workers, budget, concurrentMergers, maxFanIn+1, concurrentMergers*(maxFanIn+1))
			}
		}
	}

	// Single worker keeps full 64-way fan-in under default 512 FD budget.
	if got := resolveGlobalSortMergeMaxFanInWithInputs(1, defaultGlobalSortMergeMaxTotalFDs); got != globalSortMergeMaxFanIn {
		t.Fatalf("1 worker default FD budget maxFanIn=%d want %d", got, globalSortMergeMaxFanIn)
	}
	// 128 workers under default 512 FD budget bounds fan-in so 128*(fanIn+1) <= 512.
	fanIn128, conc128 := resolveGlobalSortMergeExternalFanInAndConcurrencyWithInputs(128, 512, 0)
	if fanIn128 != 3 || conc128 != 128 {
		t.Fatalf("128 workers 512 FDs: got (fanIn=%d, conc=%d) want (3, 128)", fanIn128, conc128)
	}
	// 192 workers under tight 128 FD budget clamps fan-in to 2 and gates concurrency.
	fanIn192Tight, conc192Tight := resolveGlobalSortMergeExternalFanInAndConcurrencyWithInputs(192, 128, 0)
	if fanIn192Tight != 2 || conc192Tight != 42 {
		t.Fatalf("192 workers 128 FDs: got (fanIn=%d, conc=%d) want (2, 42)", fanIn192Tight, conc192Tight)
	}
	// Explicit test override is honored while still bounding concurrency.
	fanInOvr, concOvr := resolveGlobalSortMergeExternalFanInAndConcurrencyWithInputs(128, 128, 15)
	if fanInOvr != 15 || concOvr != 8 {
		t.Fatalf("override fanIn=15 on 128 FDs: got (fanIn=%d, conc=%d) want (15, 8)", fanInOvr, concOvr)
	}

	// /proc/self/limits parser and OS/RLIMIT_NOFILE budget resolution.
	const sampleProcLimits = "Limit                     Soft Limit           Hard Limit           Units\n" +
		"Max cpu time              unlimited            unlimited            seconds\n" +
		"Max open files            1024                 1048576              files\n"
	if got := parseProcSelfLimitsMaxOpenFiles(sampleProcLimits); got != 1024 {
		t.Fatalf("parseProcSelfLimitsMaxOpenFiles(1024)=%d want 1024", got)
	}
	if got := parseProcSelfLimitsMaxOpenFiles("Max open files            unlimited            unlimited            files\n"); got != 0 {
		t.Fatalf("parseProcSelfLimitsMaxOpenFiles(unlimited)=%d want 0", got)
	}
	if got := resolveGlobalSortMergeMaxTotalFDsWithInputs("linux", 1024); got != 512 {
		t.Fatalf("linux softNoFile=1024 budget=%d want 512", got)
	}
	if got := resolveGlobalSortMergeMaxTotalFDsWithInputs("linux", 256); got != 128 {
		t.Fatalf("linux softNoFile=256 budget=%d want 128", got)
	}
	if got := resolveGlobalSortMergeMaxTotalFDsWithInputs("linux", 65536); got != 512 {
		t.Fatalf("linux softNoFile=65536 budget=%d want 512", got)
	}
	if got := resolveGlobalSortMergeMaxTotalFDsWithInputs("darwin", 0); got != 128 {
		t.Fatalf("darwin budget=%d want 128", got)
	}

	// Verify mergeSortedExternalRunsToParts respects mergeLimiter context cancellation.
	blockedLimiter := make(chan struct{}, 1)
	blockedLimiter <- struct{}{}
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	var cleanupRuns []string
	err := mergeSortedExternalRunsToParts(
		cancelCtx,
		nil,
		&cleanupRuns,
		t.TempDir(),
		0,
		nil,
		nil,
		nil,
		nil,
		100,
		64,
		1<<20,
		2,
		blockedLimiter,
		false,
		nil,
		func(*compactBucketRowView, *compactBucketBatchScratch) error { return nil },
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled when mergeLimiter is full, got %v", err)
	}
}

func TestDetectGlobalSortCgroupMemoryLimitBytes_MountInfoSubtree(t *testing.T) {
	makeReader := func(files map[string]string) func(string) ([]byte, error) {
		return func(p string) ([]byte, error) {
			if v, ok := files[p]; ok {
				return []byte(v), nil
			}
			return nil, fmt.Errorf("not found: %s", p)
		}
	}

	// Subtree cgroup v2 mount: /sys/fs/cgroup is mounted from /tenant and the
	// process is in /tenant/job. Must read /sys/fs/cgroup/job/memory.max (4 GiB)
	// rather than /sys/fs/cgroup/tenant/job/memory.max.
	v2Subtree := map[string]string{
		"/proc/self/mountinfo":                 "42 29 0:26 /tenant /sys/fs/cgroup rw,nosuid,nodev,noexec,relatime - cgroup2 cgroup2 rw\n",
		"/proc/self/cgroup":                    "0::/tenant/job\n",
		"/sys/fs/cgroup/memory.max":            "max\n",
		"/sys/fs/cgroup/job/memory.max":        "4294967296\n",
		"/sys/fs/cgroup/tenant/job/memory.max": "137438953472\n",
	}
	if got := detectGlobalSortCgroupMemoryLimitBytesWithReader(makeReader(v2Subtree)); got != 4<<30 {
		t.Fatalf("v2 subtree limit=%d want %d (4 GiB)", got, int64(4<<30))
	}

	// Nested subtree mount with tighter child limit takes minimum finite limit up to mount root.
	v2NestedTighter := map[string]string{
		"/proc/self/mountinfo":              "42 29 0:26 /tenant /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n",
		"/proc/self/cgroup":                 "0::/tenant/job/sub\n",
		"/sys/fs/cgroup/memory.max":         "17179869184\n",
		"/sys/fs/cgroup/job/memory.max":     "8589934592\n",
		"/sys/fs/cgroup/job/sub/memory.max": "2147483648\n",
	}
	if got := detectGlobalSortCgroupMemoryLimitBytesWithReader(makeReader(v2NestedTighter)); got != 2<<30 {
		t.Fatalf("v2 nested tighter child limit=%d want %d (2 GiB)", got, int64(2<<30))
	}

	// Mount root finite limit applies when child is "max".
	v2RootFinite := map[string]string{
		"/proc/self/mountinfo":          "42 29 0:26 /tenant /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n",
		"/proc/self/cgroup":             "0::/tenant/job\n",
		"/sys/fs/cgroup/memory.max":     "4294967296\n",
		"/sys/fs/cgroup/job/memory.max": "max\n",
	}
	if got := detectGlobalSortCgroupMemoryLimitBytesWithReader(makeReader(v2RootFinite)); got != 4<<30 {
		t.Fatalf("v2 root finite limit=%d want %d (4 GiB)", got, int64(4<<30))
	}

	// Unrelated subtree mount must not concatenate procPath onto mountPoint.
	v2Unrelated := map[string]string{
		"/proc/self/mountinfo":                 "42 29 0:26 /other /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n",
		"/proc/self/cgroup":                    "0::/tenant/job\n",
		"/sys/fs/cgroup/memory.max":            "max\n",
		"/sys/fs/cgroup/tenant/job/memory.max": "2147483648\n",
	}
	if got := detectGlobalSortCgroupMemoryLimitBytesWithReader(makeReader(v2Unrelated)); got != 0 {
		t.Fatalf("v2 unrelated subtree limit=%d want 0", got)
	}

	// Subtree cgroup v1 memory mount with octal-escaped space (\040) in mountinfo.
	v1Subtree := map[string]string{
		"/proc/self/mountinfo":                            "51 29 0:30 /ten\\040ant /sys/fs/cgroup/memory rw - cgroup cgroup rw,memory\n",
		"/proc/self/cgroup":                               "7:memory:/ten ant/job\n",
		"/sys/fs/cgroup/memory/memory.limit_in_bytes":     "9223372036854771712\n",
		"/sys/fs/cgroup/memory/job/memory.limit_in_bytes": "3221225472\n",
	}
	if got := detectGlobalSortCgroupMemoryLimitBytesWithReader(makeReader(v1Subtree)); got != 3<<30 {
		t.Fatalf("v1 escaped subtree limit=%d want %d (3 GiB)", got, int64(3<<30))
	}

	// Subtree cgroup v2 mount whose escaped root name ends in a trailing space (\040).
	v2TrailingSpace := map[string]string{
		"/proc/self/mountinfo":      "42 29 0:26 /tenant\\040 /sys/fs/cgroup rw - cgroup2 cgroup2 rw\n",
		"/proc/self/cgroup":         "0::/tenant \n",
		"/sys/fs/cgroup/memory.max": "5368709120\n",
	}
	if got := detectGlobalSortCgroupMemoryLimitBytesWithReader(makeReader(v2TrailingSpace)); got != 5<<30 {
		t.Fatalf("v2 trailing-space subtree limit=%d want %d (5 GiB)", got, int64(5<<30))
	}

	// Literal Unicode non-breaking space (\u00a0) in mount point must not split mountinfo fields.
	v2NBSP := map[string]string{
		"/proc/self/mountinfo":                "42 29 0:26 /tenant /sys/fs/cg\u00a0roup rw - cgroup2 cgroup2 rw\n",
		"/proc/self/cgroup":                   "0::/tenant/job\n",
		"/sys/fs/cg\u00a0roup/memory.max":     "max\n",
		"/sys/fs/cg\u00a0roup/job/memory.max": "4294967296\n",
	}
	if got := detectGlobalSortCgroupMemoryLimitBytesWithReader(makeReader(v2NBSP)); got != 4<<30 {
		t.Fatalf("v2 NBSP mount point limit=%d want %d (4 GiB)", got, int64(4<<30))
	}

	// Fallback when /proc/self/mountinfo is unavailable still resolves root-/ cgroup v2 hierarchy.
	v2Fallback := map[string]string{
		"/proc/self/cgroup":                             "0::/kubepods.slice/pod1\n",
		"/sys/fs/cgroup/memory.max":                     "max\n",
		"/sys/fs/cgroup/kubepods.slice/pod1/memory.max": "6442450944\n",
	}
	if got := detectGlobalSortCgroupMemoryLimitBytesWithReader(makeReader(v2Fallback)); got != 6<<30 {
		t.Fatalf("v2 fallback limit=%d want %d (6 GiB)", got, int64(6<<30))
	}
}

func TestGlobalSortInMemAndSpillEmitStagingReservation(t *testing.T) {
	cols := []ColumnStoreColumn{
		{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64},
	}
	makeBucket := func(rows int) *compactSortBucket {
		b := newCompactSortBucket(cols, rows)
		for i := 0; i < rows; i++ {
			id := fmt.Sprintf("id-%06d", i)
			if len(b.idOffsets) == 0 {
				b.idOffsets = append(b.idOffsets, 0)
			}
			b.idArena = append(b.idArena, id...)
			b.idOffsets = append(b.idOffsets, uint32(len(b.idArena)))
			b.cols[0].i64 = append(b.cols[0].i64, int64(rows-i))
			b.rows++
		}
		b.recomputeEstimatedBytes()
		return b
	}

	// 1. Unsorted buckets (rows <= splitThreshold) still reserve emitter staging.
	unsorted := make([]*compactSortBucket, 8)
	var retained int64
	for i := range unsorted {
		unsorted[i] = makeBucket(2048)
		retained += unsorted[i].capacityBytes()
	}
	emitEach := estimateCompactSortBucketEmitStagingBytes(unsorted[0], unsorted[0].rows, false)
	if emitEach <= 0 {
		t.Fatalf("expected positive emitScratch for unsorted bucket with data, got %d", emitEach)
	}
	// Headroom fits 2 emitters, not 8.
	if got := resolveGlobalSortInMemWorkers(unsorted, nil, 8, retained+2*emitEach, 4096, 1024, false); got != 2 {
		t.Fatalf("unsorted emit headroom for 2 workers got %d, want 2", got)
	}
	// Headroom fits retained input alone, not even 1 emitter -> must spill (0).
	if got := resolveGlobalSortInMemWorkers(unsorted, nil, 8, retained+emitEach-1, 4096, 1024, false); got != 0 {
		t.Fatalf("unsorted emit headroom below 1 worker got %d, want 0", got)
	}

	// 2. Declared-value emission reserves row + slab overhead beyond payload bytes.
	declaredEmitEach := estimateCompactSortBucketEmitStagingBytes(unsorted[0], unsorted[0].rows, true)
	minDeclaredOverhead := int64(unsorted[0].rows) * (int64(unsafe.Sizeof(columnDeclaredRow{})) + int64(unsafe.Sizeof(columnDeclaredValue{})))
	if declaredEmitEach < emitEach+minDeclaredOverhead {
		t.Fatalf("declaredEmitEach=%d want >= %d (base %d + overhead %d)",
			declaredEmitEach, emitEach+minDeclaredOverhead, emitEach, minDeclaredOverhead)
	}

	// 3. Sorted buckets (rows > splitThreshold) charge sort scratch + targetRows-capped emit staging.
	emitSortedSlice := estimateCompactSortBucketEmitStagingBytes(unsorted[0], 512, false)
	sortScratch := estimateCompactSortBucketSortScratchBytes(unsorted[0], []int{0})
	if got := resolveGlobalSortInMemWorkers(unsorted, []int{0}, 8, retained+3*(emitSortedSlice+sortScratch), 1024, 512, false); got != 3 {
		t.Fatalf("sorted emit+sort headroom for 3 workers got %d, want 3", got)
	}

	// 4. processSpillBucketBounded zero-run fast path spills instead of emitting in-memory
	// when decoded input fits inside memBudget alone but input + emitScratch exceeds memBudget.
	spillDir := t.TempDir()
	bucketPath := filepath.Join(spillDir, "bucket_0000.spill")
	srcBucket := makeBucket(512)
	order := make([]uint32, srcBucket.rows)
	for i := range order {
		order[i] = uint32(i)
	}
	var encScratch globalSortSpillEncodeScratch
	if err := writeSortedExternalRunFile(bucketPath, srcBucket, order, srcBucket.rows, &encScratch); err != nil {
		t.Fatalf("write spill bucket: %v", err)
	}
	inputOnly := srcBucket.estimatedBytes()
	emitDeclared := estimateCompactSortBucketEmitStagingBytes(srcBucket, srcBucket.rows, true)
	// Budget comfortably holds input alone, but NOT input + declared emit staging.
	tightBudget := inputOnly + emitDeclared/2
	ws := newGlobalSortBucketWorkerState(cols)
	var emittedRows int
	var sawDistinctMergeBucket bool
	if err := processSpillBucketBounded(
		context.Background(),
		bucketPath,
		spillDir,
		0,
		cols,
		nil,
		[]int{0},
		[]ColumnSortDirection{ColumnSortAscending},
		512,
		10000, // unsorted bucket (rows <= splitThreshold)
		tightBudget,
		srcBucket.rows,
		4,
		nil,
		true,
		ws,
		func(view *compactBucketRowView, _ *compactBucketBatchScratch) error {
			emittedRows += view.Len()
			// Zero-run unsorted fast path emits directly from ws.curBucket with nil order.
			if view.bucket != ws.curBucket || view.order != nil {
				sawDistinctMergeBucket = true
			}
			return nil
		},
	); err != nil {
		t.Fatalf("processSpillBucketBounded: %v", err)
	}
	if emittedRows != srcBucket.rows {
		t.Fatalf("emittedRows=%d want %d", emittedRows, srcBucket.rows)
	}
	if !sawDistinctMergeBucket {
		t.Fatalf("expected zero-run fast path to spill into external run merge when input+emitScratch exceeds memBudget")
	}

	// 5. Sorted output slice with skewed string payload does NOT prorate string bytes
	// by row count and charges full-dictionary remap scratch (usedCodes/used/packedLens/bucketToFinal).
	strCols := []ColumnStoreColumn{
		{Name: "s", Path: "s", ValueType: ColumnStoreValueString},
	}
	skewBucket := newCompactSortBucket(strCols, 100)
	skewBucket.cols[0].strDict.init()
	bigStr := strings.Repeat("x", 64<<10)
	for i := 0; i < 100; i++ {
		if len(skewBucket.idOffsets) == 0 {
			skewBucket.idOffsets = append(skewBucket.idOffsets, 0)
		}
		id := fmt.Sprintf("k-%03d", i)
		skewBucket.idArena = append(skewBucket.idArena, id...)
		skewBucket.idOffsets = append(skewBucket.idOffsets, uint32(len(skewBucket.idArena)))
		s := fmt.Sprintf("s%02d", i)
		if i == 0 {
			s = bigStr
		}
		code, _, err := skewBucket.cols[0].strDict.intern([]byte(s))
		if err != nil {
			t.Fatalf("intern string: %v", err)
		}
		skewBucket.cols[0].codes = append(skewBucket.cols[0].codes, code)
		skewBucket.rows++
	}
	skewBucket.recomputeEstimatedBytes()
	skewSliceEst := estimateCompactSortBucketEmitStagingBytes(skewBucket, 1, false)
	minExpected := int64(len(skewBucket.cols[0].strDict.arena)) + int64(skewBucket.cols[0].strDict.count())*17
	if skewSliceEst < minExpected {
		t.Fatalf("skewed sorted 1-row slice emitEst=%d want >= %d (full string arena + dict scratch)", skewSliceEst, minExpected)
	}

	// 6. Reused spill worker curBucket charges retained capacityBytes() (not just estimatedBytes())
	// in the zero-run fast path after processing a larger bucket.
	reuseDir := t.TempDir()
	bigSpillPath := filepath.Join(reuseDir, "bucket_big.spill")
	bigBucket := makeBucket(2048)
	bigOrder := make([]uint32, bigBucket.rows)
	for i := range bigOrder {
		bigOrder[i] = uint32(i)
	}
	if err := writeSortedExternalRunFile(bigSpillPath, bigBucket, bigOrder, bigBucket.rows, &encScratch); err != nil {
		t.Fatalf("write big spill bucket: %v", err)
	}
	smallSpillPath := filepath.Join(reuseDir, "bucket_small.spill")
	smallBucket := makeBucket(64)
	smallOrder := make([]uint32, smallBucket.rows)
	for i := range smallOrder {
		smallOrder[i] = uint32(i)
	}
	if err := writeSortedExternalRunFile(smallSpillPath, smallBucket, smallOrder, smallBucket.rows, &encScratch); err != nil {
		t.Fatalf("write small spill bucket: %v", err)
	}
	reuseWS := newGlobalSortBucketWorkerState(cols)
	// First bucket grows reuseWS.curBucket retained capacity.
	if err := processSpillBucketBounded(
		context.Background(),
		bigSpillPath,
		reuseDir,
		0,
		cols,
		nil,
		[]int{0},
		[]ColumnSortDirection{ColumnSortAscending},
		2048,
		10000,
		16<<20,
		bigBucket.rows,
		4,
		nil,
		false,
		reuseWS,
		func(*compactBucketRowView, *compactBucketBatchScratch) error { return nil },
	); err != nil {
		t.Fatalf("process big spill bucket: %v", err)
	}
	retainedAfterBig := reuseWS.curBucket.capacityBytes()
	smallEmit := estimateCompactSortBucketEmitStagingBytes(smallBucket, smallBucket.rows, false)
	// Budget holds small estimatedBytes()+smallEmit, but NOT retainedAfterBig+smallEmit.
	if retainedAfterBig <= smallBucket.estimatedBytes() {
		t.Fatalf("expected retained capacity %d > small estimatedBytes %d", retainedAfterBig, smallBucket.estimatedBytes())
	}
	capTightBudget := retainedAfterBig + smallEmit/2
	var smallSpilled bool
	var smallEmittedRows int
	if err := processSpillBucketBounded(
		context.Background(),
		smallSpillPath,
		reuseDir,
		1,
		cols,
		nil,
		[]int{0},
		[]ColumnSortDirection{ColumnSortAscending},
		64,
		10000,
		capTightBudget,
		smallBucket.rows,
		4,
		nil,
		false,
		reuseWS,
		func(view *compactBucketRowView, _ *compactBucketBatchScratch) error {
			smallEmittedRows += view.Len()
			if view.bucket != reuseWS.curBucket || view.order != nil {
				smallSpilled = true
			}
			return nil
		},
	); err != nil {
		t.Fatalf("process small spill bucket: %v", err)
	}
	if smallEmittedRows != smallBucket.rows {
		t.Fatalf("smallEmittedRows=%d want %d", smallEmittedRows, smallBucket.rows)
	}
	if !smallSpilled {
		t.Fatalf("expected small bucket with large retained curBucket capacity (%d) to spill under budget %d", retainedAfterBig, capTightBudget)
	}
	if reuseWS.curBucket != nil {
		t.Fatalf("expected curBucket to be released before entering external merge")
	}

	// 7. mergeSortedExternalRunsToParts flushes early when outBucket+emitScratch approaches memBudget.
	mergeDir := t.TempDir()
	mergeRunPath := filepath.Join(mergeDir, "run_0000.spill")
	if err := writeSortedExternalRunFile(mergeRunPath, srcBucket, order, srcBucket.rows, &encScratch); err != nil {
		t.Fatalf("write merge run: %v", err)
	}
	var mergeCleanup []string
	var mergeBatches int
	var mergeTotalRows int
	mergeWS := newGlobalSortBucketWorkerState(cols)
	// Choose a budget well below targetRows (512) with declared output staging enabled.
	if err := mergeSortedExternalRunsToParts(
		context.Background(),
		[]string{mergeRunPath},
		&mergeCleanup,
		mergeDir,
		0,
		cols,
		nil,
		[]int{0},
		[]ColumnSortDirection{ColumnSortAscending},
		512,
		512,
		20<<10, // forces multiple smaller batches when declared emit staging is charged
		4,
		nil,
		true,
		mergeWS,
		func(view *compactBucketRowView, _ *compactBucketBatchScratch) error {
			mergeBatches++
			mergeTotalRows += view.Len()
			return nil
		},
	); err != nil {
		t.Fatalf("mergeSortedExternalRunsToParts: %v", err)
	}
	if mergeTotalRows != srcBucket.rows {
		t.Fatalf("mergeTotalRows=%d want %d", mergeTotalRows, srcBucket.rows)
	}
	if mergeBatches < 2 {
		t.Fatalf("expected external merge to flush early into >=2 batches under tight declared-emit budget, got %d", mergeBatches)
	}

	// 8. When merge cursors alone fill memBudget, final merge still batches output
	// (does NOT degenerate into emitting 1 part per row).
	satDir := t.TempDir()
	var satRuns []string
	for r := 0; r < 2; r++ {
		rp := filepath.Join(satDir, fmt.Sprintf("sat_%d.spill", r))
		if err := writeSortedExternalRunFile(rp, srcBucket, order, 128, &encScratch); err != nil {
			t.Fatalf("write sat run %d: %v", r, err)
		}
		satRuns = append(satRuns, rp)
	}
	var satCleanup []string
	var satBatches int
	var satTotalRows int
	satWS := newGlobalSortBucketWorkerState(cols)
	if err := mergeSortedExternalRunsToParts(
		context.Background(),
		satRuns,
		&satCleanup,
		satDir,
		0,
		cols,
		nil,
		[]int{0},
		[]ColumnSortDirection{ColumnSortAscending},
		512,
		128,
		16<<10, // holds >64 rows' outEst, yet far below cursor reader buffers (~2 MiB+)
		4,
		nil,
		true,
		satWS,
		func(view *compactBucketRowView, _ *compactBucketBatchScratch) error {
			satBatches++
			satTotalRows += view.Len()
			return nil
		},
	); err != nil {
		t.Fatalf("saturated mergeSortedExternalRunsToParts: %v", err)
	}
	if satTotalRows != 2*srcBucket.rows {
		t.Fatalf("satTotalRows=%d want %d", satTotalRows, 2*srcBucket.rows)
	}
	// Must NOT emit 1 row per part (would be 1024 batches); minUsefulBatchRows=64 bounds this.
	if satBatches > 2*(srcBucket.rows/64+1) {
		t.Fatalf("saturated merge emitted too many tiny parts: satBatches=%d for %d rows", satBatches, satTotalRows)
	}

	// 9. Declared emission charges repeated per-row string copies and rounded slab capacities.
	repBucket := newCompactSortBucket(strCols, 64)
	repBucket.cols[0].strDict.init()
	longRepeated := strings.Repeat("r", 8<<10)
	repCode, _, err := repBucket.cols[0].strDict.intern([]byte(longRepeated))
	if err != nil {
		t.Fatalf("intern repeated string: %v", err)
	}
	for i := 0; i < 64; i++ {
		if len(repBucket.idOffsets) == 0 {
			repBucket.idOffsets = append(repBucket.idOffsets, 0)
		}
		id := fmt.Sprintf("r-%03d", i)
		repBucket.idArena = append(repBucket.idArena, id...)
		repBucket.idOffsets = append(repBucket.idOffsets, uint32(len(repBucket.idArena)))
		repBucket.cols[0].codes = append(repBucket.cols[0].codes, repCode)
		repBucket.rows++
	}
	repBucket.recomputeEstimatedBytes()
	repBucket.recomputeDeclaredStrCopyBytes()
	repDeclared := estimateCompactSortBucketEmitStagingBytes(repBucket, repBucket.rows, true)
	if repDeclared < int64(64*(8<<10)) {
		t.Fatalf("repeated declared string emitEst=%d want >= %d", repDeclared, int64(64*(8<<10)))
	}

	// High-cardinality typed string emission charges sort entries and both packed payload copies.
	highCardEst := estimateCompactSortBucketEmitStagingBytes(skewBucket, skewBucket.rows, false)
	minHighCard := int64(len(skewBucket.cols[0].strDict.arena))*2 +
		int64(skewBucket.cols[0].strDict.count())*(17+int64(unsafe.Sizeof(compactDictSortEntry{})))
	if highCardEst < minHighCard {
		t.Fatalf("highCard typed emitEst=%d want >= %d (2x arena + remap + sort entries)", highCardEst, minHighCard)
	}

	// Small numeric-only declared emission charges pooled slab rounding (min 256 values).
	tinyNum := makeBucket(1)
	tinyBase := estimateCompactSortBucketEmitStagingBytes(tinyNum, 1, false)
	tinyDeclared := estimateCompactSortBucketEmitStagingBytes(tinyNum, 1, true)
	minSlabRound := int64(unsafe.Sizeof(columnDeclaredRow{})) +
		int64(columnDeclaredValueSlabAllocCap(1))*int64(unsafe.Sizeof(columnDeclaredValue{}))
	if tinyDeclared-tinyBase != minSlabRound {
		t.Fatalf("tiny declared overhead=%d want exact rounded slab %d", tinyDeclared-tinyBase, minSlabRound)
	}

	// 10. externalRunCursor.retainedBytes counts retained decodeScratch.remap capacity.
	rc := &externalRunCursor{}
	rc.decodeScratch.ensureRemap(1024)
	beforeShrink := rc.retainedBytes()
	rc.decodeScratch.ensureRemap(16)
	afterShrink := rc.retainedBytes()
	if beforeShrink < 4096 || afterShrink != beforeShrink {
		t.Fatalf("cursor remap retainedBytes before=%d after=%d, want both >= 4096 and equal", beforeShrink, afterShrink)
	}
}

func TestGlobalSortMergeMemoryAwareFanInAndCurKeyAccounting(t *testing.T) {
	// 1. Memory-aware fan-in and per-cursor frame budget share the same half-budget cursor pool.
	// At 16 MiB (8 MiB pool), 6 cursors * (1 MiB reader + 3*111 KiB frame/comp/decode) fits inside 8 MiB.
	if got := resolveGlobalSortMergeMemoryAwareFanIn(64, 16<<20); got != 6 {
		t.Fatalf("fanIn(fd=64, mem=16MiB)=%d want 6", got)
	}
	if got := resolveGlobalSortMergeMemoryAwareFanIn(64, 256<<10); got != 2 {
		t.Fatalf("fanIn(fd=64, mem=256KiB)=%d want floor 2", got)
	}
	if got := resolveGlobalSortMergeMemoryAwareFanIn(16, 0); got != 16 {
		t.Fatalf("fanIn(fd=16, unbounded)=%d want 16", got)
	}
	if got := resolveGlobalSortMergeMemoryAwareFanIn(4, 256<<20); got != 4 {
		t.Fatalf("fanIn(fd=4, mem=256MiB)=%d want fd cap 4", got)
	}

	// 2. Per-cursor frame allowance shares half the worker budget across active fan-in (min 64 KiB)
	// after reserving each cursor's reader buffer and multiplier for compressed/decoded state.
	fan16 := resolveGlobalSortMergeMemoryAwareFanIn(64, 16<<20)
	frame16 := resolveGlobalSortPerCursorFrameBudget(16<<20, fan16)
	startup16 := int64(fan16) * (int64(globalSortSpillReadBufBytes) + globalSortPerCursorFrameMultiplier*frame16)
	if startup16 > (16<<20)/2 {
		t.Fatalf("16MiB startup cursor budget=%d exceeds half budget %d (fanIn=%d frame=%d)", startup16, (16<<20)/2, fan16, frame16)
	}
	if frame16 < globalSortMinCursorFrameBytes {
		t.Fatalf("frame16=%d < min %d", frame16, globalSortMinCursorFrameBytes)
	}
	if got := resolveGlobalSortPerCursorFrameBudget(256<<10, 8); got != 64<<10 {
		t.Fatalf("frameBudget(256KiB, fanIn=8)=%d want floor 64 KiB", got)
	}

	// 3. Single oversize row larger than frame allowance still writes and reads back intact.
	cols := []ColumnStoreColumn{{Name: "s", Path: "s", ValueType: ColumnStoreValueString}}
	src := newCompactSortBucket(cols, 1)
	src.cols[0].strDict.init()
	bigVal := strings.Repeat("z", 128<<10)
	code, _, err := src.cols[0].strDict.intern([]byte(bigVal))
	if err != nil {
		t.Fatalf("intern bigVal: %v", err)
	}
	src.idOffsets = append(src.idOffsets[:0], 0, 2)
	src.idArena = append(src.idArena[:0], "k0"...)
	src.cols[0].codes = append(src.cols[0].codes, code)
	src.rows = 1
	src.recomputeEstimatedBytes()
	// recomputeEstimatedBytes must not populate declaredStrCopyBytes (avoids O(N^2) rescans).
	if src.recomputeDeclaredStrCopyBytes() != int64(len(bigVal)) {
		t.Fatalf("declaredStrCopyBytes=%d want %d", src.declaredStrCopyBytes, len(bigVal))
	}

	dir := t.TempDir()
	runPath := filepath.Join(dir, "oversize_row.spill")
	var enc globalSortSpillEncodeScratch
	if err := writeSortedExternalRunFileWithMaxFrame(runPath, src, []uint32{0}, 16, 64<<10, &enc); err != nil {
		t.Fatalf("write oversize row run: %v", err)
	}

	// 4. Incremental declaredStrCopyBytes tracks appendRowFrom, is charged once across
	// multiple string columns, handles known zero-byte buckets, and resets cleanly.
	dst := newCompactSortBucket(cols, 2)
	if err := dst.appendRowFrom(src, 0); err != nil {
		t.Fatalf("appendRowFrom 0: %v", err)
	}
	if err := dst.appendRowFrom(src, 0); err != nil {
		t.Fatalf("appendRowFrom 1: %v", err)
	}
	if !dst.declaredStrCopyBytesValid || dst.declaredStrCopyBytes != int64(2*len(bigVal)) {
		t.Fatalf("dst declaredStrCopyBytes=%d valid=%v want %d true", dst.declaredStrCopyBytes, dst.declaredStrCopyBytesValid, 2*len(bigVal))
	}
	dst.reset(0)
	if !dst.declaredStrCopyBytesValid || dst.declaredStrCopyBytes != 0 {
		t.Fatalf("after reset declaredStrCopyBytes=%d valid=%v want 0 true", dst.declaredStrCopyBytes, dst.declaredStrCopyBytesValid)
	}

	multiCols := []ColumnStoreColumn{
		{Name: "s0", Path: "s0", ValueType: ColumnStoreValueString},
		{Name: "s1", Path: "s1", ValueType: ColumnStoreValueString},
		{Name: "s2", Path: "s2", ValueType: ColumnStoreValueString},
		{Name: "s3", Path: "s3", ValueType: ColumnStoreValueString},
	}
	multiSrc := newCompactSortBucket(multiCols, 1)
	multiSrc.idOffsets = append(multiSrc.idOffsets[:0], 0, 2)
	multiSrc.idArena = append(multiSrc.idArena[:0], "m0"...)
	val4 := strings.Repeat("q", 4096)
	for i := range multiSrc.cols {
		multiSrc.cols[i].strDict.init()
		c, _, iErr := multiSrc.cols[i].strDict.intern([]byte(val4))
		if iErr != nil {
			t.Fatalf("intern multi col %d: %v", i, iErr)
		}
		multiSrc.cols[i].codes = append(multiSrc.cols[i].codes, c)
	}
	multiSrc.rows = 1
	multiSrc.recomputeEstimatedBytes()
	multiSrc.recomputeDeclaredStrCopyBytes()
	multiDst := newCompactSortBucket(multiCols, 1)
	if err := multiDst.appendRowFrom(multiSrc, 0); err != nil {
		t.Fatalf("multiDst appendRowFrom: %v", err)
	}
	wantTotalStr := int64(4 * len(val4))
	if !multiDst.declaredStrCopyBytesValid || multiDst.declaredStrCopyBytes != wantTotalStr {
		t.Fatalf("multiDst declaredStrCopyBytes=%d valid=%v want %d true", multiDst.declaredStrCopyBytes, multiDst.declaredStrCopyBytesValid, wantTotalStr)
	}
	cachedEst := estimateCompactSortBucketEmitStagingBytes(multiDst, multiDst.rows, true)
	multiDst.declaredStrCopyBytesValid = false
	scannedEst := estimateCompactSortBucketEmitStagingBytes(multiDst, multiDst.rows, true)
	if cachedEst != scannedEst {
		t.Fatalf("cached multi-col staging=%d != scanned=%d (bucket-wide sum must be added once)", cachedEst, scannedEst)
	}

	// Known zero-byte cached total agrees with uncached scan.
	zeroSrc := newCompactSortBucket(multiCols, 1)
	zeroSrc.idOffsets = append(zeroSrc.idOffsets[:0], 0, 2)
	zeroSrc.idArena = append(zeroSrc.idArena[:0], "z0"...)
	for i := range zeroSrc.cols {
		zeroSrc.cols[i].strDict.init()
		c, _, iErr := zeroSrc.cols[i].strDict.intern(nil)
		if iErr != nil {
			t.Fatalf("intern empty %d: %v", i, iErr)
		}
		zeroSrc.cols[i].codes = append(zeroSrc.cols[i].codes, c)
	}
	zeroSrc.rows = 1
	zeroSrc.recomputeEstimatedBytes()
	zeroSrc.recomputeDeclaredStrCopyBytes()
	zeroCached := estimateCompactSortBucketEmitStagingBytes(zeroSrc, zeroSrc.rows, true)
	zeroSrc.declaredStrCopyBytesValid = false
	zeroScanned := estimateCompactSortBucketEmitStagingBytes(zeroSrc, zeroSrc.rows, true)
	if zeroCached != zeroScanned {
		t.Fatalf("zero cached staging=%d != scanned=%d", zeroCached, zeroScanned)
	}

	// 4b. mergeSortedExternalRunsToParts keeps batching when inputBaseline < memBudget
	// leaves less than one minimum pooled declared slab of headroom.
	headroomCols := []ColumnStoreColumn{{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64}}
	headroomSrc := newCompactSortBucket(headroomCols, 128)
	for i := 0; i < 128; i++ {
		if len(headroomSrc.idOffsets) == 0 {
			headroomSrc.idOffsets = append(headroomSrc.idOffsets, 0)
		}
		id := fmt.Sprintf("h-%04d", i)
		headroomSrc.idArena = append(headroomSrc.idArena, id...)
		headroomSrc.idOffsets = append(headroomSrc.idOffsets, uint32(len(headroomSrc.idArena)))
		headroomSrc.cols[0].i64 = append(headroomSrc.cols[0].i64, int64(i))
		headroomSrc.rows++
	}
	headroomSrc.recomputeEstimatedBytes()
	headroomOrder := make([]uint32, headroomSrc.rows)
	for i := range headroomOrder {
		headroomOrder[i] = uint32(i)
	}
	hrPath := filepath.Join(dir, "headroom.spill")
	if err := writeSortedExternalRunFile(hrPath, headroomSrc, headroomOrder, 64, &enc); err != nil {
		t.Fatalf("write headroom run: %v", err)
	}
	// Set memBudget slightly above the cursor baseline (reader + chunk + key) by less than minSlabBytes.
	hrWS := newGlobalSortBucketWorkerState(headroomCols)
	hrWS.curBucket = newCompactSortBucket(headroomCols, 0)
	hrMinSlab := int64(columnDeclaredValueSlabAllocCap(len(headroomCols))) * int64(unsafe.Sizeof(columnDeclaredValue{}))
	// Measure baseline with one cursor open, then give it half a slab of headroom.
	hrRS, err := openGlobalSortSpillStream(hrPath)
	if err != nil {
		t.Fatalf("open headroom spill: %v", err)
	}
	hrRC := &externalRunCursor{path: hrPath, stream: hrRS, cols: headroomCols, pos: -1}
	if _, err := hrRC.advance([]int{0}); err != nil {
		t.Fatalf("advance headroom cursor: %v", err)
	}
	hrBaseline := hrRC.retainedBytes() + hrRC.curKeyBytes()
	_ = hrRC.stream.close()
	hrRC.stream.releaseBuffers()
	hrBudget := hrBaseline + hrMinSlab/2
	var hrCleanup []string
	var hrBatches, hrTotal int
	if err := mergeSortedExternalRunsToParts(
		context.Background(),
		[]string{hrPath},
		&hrCleanup,
		dir,
		0,
		headroomCols,
		nil,
		[]int{0},
		[]ColumnSortDirection{ColumnSortAscending},
		128,
		128,
		hrBudget,
		4,
		nil,
		true,
		hrWS,
		func(view *compactBucketRowView, _ *compactBucketBatchScratch) error {
			hrBatches++
			hrTotal += view.Len()
			return nil
		},
	); err != nil {
		t.Fatalf("headroom mergeSortedExternalRunsToParts: %v", err)
	}
	if hrTotal != 128 || hrBatches > 2 {
		t.Fatalf("headroom merge emitted hrBatches=%d for hrTotal=%d rows (want <= 2, no 1-row L1 parts)", hrBatches, hrTotal)
	}

	// 4c. Intermediate tail batch sizes frames for downstreamMaxFanIn, not len(batchPaths).
	tailFrameBudget := resolveGlobalSortPerCursorFrameBudget(16<<20, 6)
	wideFrameBudget := resolveGlobalSortPerCursorFrameBudget(16<<20, 2)
	if tailFrameBudget >= wideFrameBudget {
		t.Fatalf("expected fanIn=6 frame budget (%d) < fanIn=2 frame budget (%d)", tailFrameBudget, wideFrameBudget)
	}
	tailSrc := newCompactSortBucket(cols, 16)
	tailSrc.cols[0].strDict.init()
	tailVal := strings.Repeat("t", 20<<10)
	for i := 0; i < 16; i++ {
		id := fmt.Sprintf("t-%03d", i)
		rowVal := id + "-" + tailVal
		tc, _, iErr := tailSrc.cols[0].strDict.intern([]byte(rowVal))
		if iErr != nil {
			t.Fatalf("intern tailVal %d: %v", i, iErr)
		}
		tailSrc.idArena = append(tailSrc.idArena, id...)
		tailSrc.idOffsets = append(tailSrc.idOffsets, uint32(len(tailSrc.idArena)))
		tailSrc.cols[0].codes = append(tailSrc.cols[0].codes, tc)
		tailSrc.rows++
	}
	tailSrc.recomputeEstimatedBytes()
	tailOrder := make([]uint32, tailSrc.rows)
	for i := range tailOrder {
		tailOrder[i] = uint32(i)
	}
	tailA := filepath.Join(dir, "tail_a.spill")
	tailB := filepath.Join(dir, "tail_b.spill")
	tailOut := filepath.Join(dir, "tail_merged.spill")
	if err := writeSortedExternalRunFileWithMaxFrame(tailA, tailSrc, tailOrder, 16, tailFrameBudget, &enc); err != nil {
		t.Fatalf("write tailA: %v", err)
	}
	if err := writeSortedExternalRunFileWithMaxFrame(tailB, tailSrc, tailOrder, 16, tailFrameBudget, &enc); err != nil {
		t.Fatalf("write tailB: %v", err)
	}
	if err := mergeExternalRunBatchToRunFile(context.Background(), []string{tailA, tailB}, tailOut, cols, []int{0}, []ColumnSortDirection{ColumnSortAscending}, 64, 16<<20, 6); err != nil {
		t.Fatalf("merge tail batch: %v", err)
	}
	tailStream, err := openGlobalSortSpillStream(tailOut)
	if err != nil {
		t.Fatalf("open tailOut: %v", err)
	}
	defer func() { _ = tailStream.close() }()
	tailFrames := 0
	for {
		raw, ok, err := tailStream.nextChunk()
		if err != nil {
			t.Fatalf("nextChunk tailOut: %v", err)
		}
		if !ok {
			break
		}
		tailFrames++
		if int64(len(raw)) > tailFrameBudget {
			t.Fatalf("tail batch frame payload=%d exceeds downstream fanIn=6 budget=%d", len(raw), tailFrameBudget)
		}
	}
	if tailFrames < 2 {
		t.Fatalf("expected tail batch to split into >= 2 frames under fanIn=6 budget, got %d", tailFrames)
	}

	// 5. externalRunCursor.curKeyBytes tracks copied string key bytes and clears on EOF.
	rs, err := openGlobalSortSpillStream(runPath)
	if err != nil {
		t.Fatalf("open spill stream: %v", err)
	}
	rc := &externalRunCursor{path: runPath, stream: rs, cols: cols, pos: -1}
	hasRow, err := rc.advance([]int{0})
	if err != nil || !hasRow {
		t.Fatalf("advance first row: hasRow=%v err=%v", hasRow, err)
	}
	if got := rc.curKeyBytes(); got != int64(len(bigVal)) {
		t.Fatalf("curKeyBytes=%d want %d", got, len(bigVal))
	}
	hasMore, err := rc.advance([]int{0})
	if err != nil || hasMore {
		t.Fatalf("advance EOF: hasMore=%v err=%v", hasMore, err)
	}
	if rc.curKey != nil || rc.curKeyBytes() != 0 {
		t.Fatalf("expected curKey cleared at EOF, got len=%d bytes=%d", len(rc.curKey), rc.curKeyBytes())
	}
}

func TestResolveAutoTargetMergedPartRows_CoreAndWideStringScaling(t *testing.T) {
	makeSchema := func(totalCols, strCols, strListCols int) []ColumnStoreColumn {
		cols := make([]ColumnStoreColumn, totalCols)
		for i := 0; i < totalCols; i++ {
			var vt ColumnStoreValueType
			switch {
			case i < strCols:
				vt = ColumnStoreValueString
			case i < strCols+strListCols:
				vt = ColumnStoreValueStringList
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
				Name:       fmt.Sprintf("col_%03d", i),
				Path:       fmt.Sprintf("col_%03d", i),
				ValueType:  vt,
				Dictionary: vt == ColumnStoreValueString,
				Owner:      TypedStorageOwnerColumnPart,
			}
		}
		return cols
	}

	// 1. CPU-core-aware desiredParts curve (floor=32, cap=128, overflow-safe).
	desiredCases := []struct {
		maxProcs int
		want     int64
	}{
		{-1, 32},
		{0, 32},
		{2, 32},
		{16, 32},
		{32, 32},
		{48, 32},
		{64, 42},
		{96, 64},
		{128, 85},
		{192, 128},
		{256, 128},
		{math.MaxInt, 128},
	}
	for _, tc := range desiredCases {
		if got := resolveGlobalSortAutoTargetDesiredParts(tc.maxProcs); got != tc.want {
			t.Fatalf("resolveGlobalSortAutoTargetDesiredParts(%d)=%d want %d", tc.maxProcs, got, tc.want)
		}
	}

	// 2. Narrow schema (0 string cols) scales desiredParts from 32 (16c) to 128 (192c),
	// while keeping the full 4,096,000 ceiling on very large tables.
	narrowCols := makeSchema(8, 0, 0)
	const rows100M = 100_000_000
	narrow16c := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, narrowCols, 0, 96<<30, 16)
	narrow192c := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, narrowCols, 0, 96<<30, 192)
	wantNarrow16c := (((rows100M-1)/32 + 1) / globalSortAutoTargetGranuleAlignRows) * globalSortAutoTargetGranuleAlignRows
	wantNarrow192c := (((rows100M-1)/128 + 1) / globalSortAutoTargetGranuleAlignRows) * globalSortAutoTargetGranuleAlignRows
	if narrow16c != wantNarrow16c {
		t.Fatalf("narrow 16c 100M target=%d want %d", narrow16c, wantNarrow16c)
	}
	if narrow192c != wantNarrow192c {
		t.Fatalf("narrow 192c 100M target=%d want %d", narrow192c, wantNarrow192c)
	}
	if narrow16c%globalSortAutoTargetGranuleAlignRows != 0 || narrow192c%globalSortAutoTargetGranuleAlignRows != 0 {
		t.Fatalf("narrow targets not granule-aligned: 16c=%d 192c=%d", narrow16c, narrow192c)
	}
	if narrow1B := resolveAutoTargetMergedPartRowsWithInputsAndProcs(1_000_000_000, narrowCols, 0, 96<<30, 192); narrow1B != globalSortAutoTargetMaxRows {
		t.Fatalf("narrow 192c 1B target=%d want %d", narrow1B, globalSortAutoTargetMaxRows)
	}

	// 3. Medium string schema (8..15 string cols, including string_list) caps at 1,048,576.
	medCols := makeSchema(24, 6, 2) // 8 string-like cols
	med16c := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, medCols, 0, 96<<30, 16)
	if med16c != globalSortAutoTargetMediumStringMaxRows {
		t.Fatalf("medium string schema 16c target=%d want %d", med16c, globalSortAutoTargetMediumStringMaxRows)
	}
	if med16c%globalSortAutoTargetGranuleAlignRows != 0 {
		t.Fatalf("medium target=%d not granule-aligned", med16c)
	}
	med192c := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, medCols, 0, 96<<30, 192)
	if med192c != wantNarrow192c {
		t.Fatalf("medium string schema 192c 100M target=%d want %d", med192c, wantNarrow192c)
	}
	if med1B := resolveAutoTargetMergedPartRowsWithInputsAndProcs(1_000_000_000, medCols, 0, 96<<30, 192); med1B != globalSortAutoTargetMediumStringMaxRows {
		t.Fatalf("medium string schema 192c 1B target=%d want %d", med1B, globalSortAutoTargetMediumStringMaxRows)
	}

	// 4. Wide string-heavy schema (105 cols, 33 string cols) across host sizes:
	//    - 16c / 32 GiB: <= 786,432 (protects 256 MiB dict cap & ZSTD/FSST)
	//    - 192c / 377 GiB: <= 786,432 (~128 parts -> saturates 192 cores)
	//    - 2c / 2 GiB: <= 512,000 (and == DefaultTargetMergedPartRows for wide schema)
	wide33Cols := makeSchema(105, 33, 0)
	wide33_16c32G := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, wide33Cols, 0, 8<<30, 16)
	wide33_192c377G := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, wide33Cols, 0, (377<<30)/4, 192)
	wide33_2c2G := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, wide33Cols, 0, 512<<20, 2)

	if wide33_16c32G <= DefaultTargetMergedPartRows || wide33_16c32G > globalSortAutoTargetWideStringMaxRows {
		t.Fatalf("wide33 16c/32GiB target=%d want in (%d, %d]", wide33_16c32G, DefaultTargetMergedPartRows, globalSortAutoTargetWideStringMaxRows)
	}
	if wide33_16c32G%globalSortAutoTargetGranuleAlignRows != 0 {
		t.Fatalf("wide33 16c/32GiB target=%d not granule-aligned", wide33_16c32G)
	}
	if wide33_192c377G <= DefaultTargetMergedPartRows || wide33_192c377G > globalSortAutoTargetWideStringMaxRows {
		t.Fatalf("wide33 192c/377GiB target=%d want in (%d, %d]", wide33_192c377G, DefaultTargetMergedPartRows, globalSortAutoTargetWideStringMaxRows)
	}
	if wide33_192c377G%globalSortAutoTargetGranuleAlignRows != 0 {
		t.Fatalf("wide33 192c/377GiB target=%d not granule-aligned", wide33_192c377G)
	}
	if wide33_2c2G > globalSortAutoTargetLowRAMMaxRows || wide33_2c2G != DefaultTargetMergedPartRows {
		t.Fatalf("wide33 2c/2GiB target=%d want %d (<= %d)", wide33_2c2G, DefaultTargetMergedPartRows, globalSortAutoTargetLowRAMMaxRows)
	}
	// Verify low-RAM narrow schema stays capped at <= 512,000 and granule-aligned.
	narrow2c2G := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, narrowCols, 0, 512<<20, 2)
	if narrow2c2G > globalSortAutoTargetLowRAMMaxRows {
		t.Fatalf("narrow 2c/2GiB target=%d exceeds low-RAM cap %d", narrow2c2G, globalSortAutoTargetLowRAMMaxRows)
	}
	if narrow2c2G > DefaultTargetMergedPartRows && narrow2c2G%globalSortAutoTargetGranuleAlignRows != 0 {
		t.Fatalf("narrow 2c/2GiB target=%d not granule-aligned", narrow2c2G)
	}

	// 5. Phase-3 worker/budget check on 192c / 377 GiB and 16c / 32 GiB for wide33:
	//    192c/377GiB must run >= 8 concurrent bucket workers with perWorkerBudget
	//    >= 1.5x base working set (covering splitThreshold skew without EBS spill).
	raw377G := int64(377<<30) / 4
	estParts192c := (rows100M + wide33_192c377G - 1) / wide33_192c377G
	if estParts192c < 127 || estParts192c > 132 {
		t.Fatalf("wide33 192c/377GiB estParts=%d want in [127, 132]", estParts192c)
	}
	w192, perW192 := resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
		0, estParts192c, 192, 0, raw377G, wide33Cols, wide33_192c377G,
	)
	baseWorking192 := int64(wide33_192c377G) * estimateGlobalSortAutoTargetRowWorkingBytes(wide33Cols)
	skewWorking192 := baseWorking192 + baseWorking192/2
	phase3_377G := resolveGlobalSortPhase3AutoTotalBudgetBytes(raw377G)
	if w192 < 8 || w192 > 16 {
		t.Fatalf("wide33 192c/377GiB Phase-3 workers=%d want in [8, 16]", w192)
	}
	if perW192 < skewWorking192 {
		t.Fatalf("wide33 192c/377GiB perWorkerBudget=%d MiB < 1.5x working set=%d MiB", perW192>>20, skewWorking192>>20)
	}
	if int64(w192)*perW192 > phase3_377G {
		t.Fatalf("wide33 192c/377GiB aggregate Phase-3 budget exceeded: %d * %d > %d", w192, perW192, phase3_377G)
	}

	// 16c / 32 GiB Phase-3 check: perWorkerBudget must cover base working set.
	estParts16c := (rows100M + wide33_16c32G - 1) / wide33_16c32G
	w16, perW16 := resolveGlobalSortMergeBucketWorkersAndBudgetForSchemaWithInputs(
		0, estParts16c, 16, 0, 8<<30, wide33Cols, wide33_16c32G,
	)
	baseWorking16 := int64(wide33_16c32G) * estimateGlobalSortAutoTargetRowWorkingBytes(wide33Cols)
	if w16 < 1 || w16 > 4 {
		t.Fatalf("wide33 16c/32GiB Phase-3 workers=%d want in [1, 4]", w16)
	}
	if perW16 < baseWorking16 {
		t.Fatalf("wide33 16c/32GiB perWorkerBudget=%d MiB < base working set=%d MiB", perW16>>20, baseWorking16>>20)
	}

	// 6. Edge case: target in (DefaultTargetMergedPartRows, 131072) must round
	//    down cleanly to DefaultTargetMergedPartRows instead of returning an
	//    unaligned value.
	wide20Cols := makeSchema(105, 20, 0)
	edgeBudget := 2 * int64(DefaultTargetMergedPartRows+1500) * estimateGlobalSortAutoTargetRowWorkingBytes(wide20Cols)
	edgeTarget := resolveAutoTargetMergedPartRowsWithInputsAndProcs(rows100M, wide20Cols, edgeBudget, 0, 16)
	if edgeTarget != DefaultTargetMergedPartRows {
		t.Fatalf("edge target in (128000, 131072) got=%d want %d (granule-safe floor)", edgeTarget, DefaultTargetMergedPartRows)
	}
}
