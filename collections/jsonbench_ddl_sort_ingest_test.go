package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"unsafe"

	backenddb "treedb.dev/engine/db"
)

func openJSONBenchSortTestManager(tb testing.TB, dir string) (*backenddb.DB, *CollectionManager) {
	tb.Helper()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		tb.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		Durability:             backenddb.DurabilityDurable,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		tb.Fatalf("backenddb.Open: %v", err)
	}
	return d, NewCollectionManager(d)
}

func createAndOpenJSONBenchTestCollection(tb testing.TB, mgr *CollectionManager, meta *CollectionMeta) *Collection {
	tb.Helper()
	if _, err := mgr.CreateCollection(meta); err != nil {
		tb.Fatalf("CreateCollection(%s): %v", meta.Name, err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		tb.Fatalf("OpenCollection(%s): %v", meta.Name, err)
	}
	return col
}

func blueskyEnginePresetConfig() EnginePresetConfig {
	return EnginePresetConfig{
		DocumentFormat:      DocumentFormatJSON,
		RetainedPayload:     ColumnRetainedPayloadNonColumn,
		OmitPrimaryKeyIndex: true,
		Columns: []ColumnStoreColumn{
			{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Nullable: false, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
			{Name: "operation", Path: "commit.operation", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
			{Name: "collection", Path: "commit.collection", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
			{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Nullable: false, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
			{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Nullable: false, Owner: TypedStorageOwnerColumnPart},
		},
		SortKey: []ColumnSortKey{
			{Column: "kind"},
			{Column: "operation"},
			{Column: "collection"},
			{Column: "did"},
			{Column: "time_us"},
		},
	}
}

func buildShuffledBlueskyDocs(seed int64, total int) ([][]byte, [][]byte, int64, int64) {
	rng := rand.New(rand.NewSource(seed))
	ids := make([][]byte, total)
	docs := make([][]byte, total)
	collectionsList := []string{
		"app.bsky.feed.like",
		"app.bsky.feed.post",
		"app.bsky.feed.repost",
		"app.bsky.graph.follow",
		"app.bsky.graph.block",
	}
	var wantCreatePost int64
	var wantNullOperation int64

	for i := 0; i < total; i++ {
		ids[i] = []byte(fmt.Sprintf("ev-%08d", i))
		did := fmt.Sprintf("did:plc:user%04d", rng.Intn(400))
		ts := int64(1730000000000000) + int64(rng.Intn(1_000_000))
		bucket := rng.Intn(20)
		switch {
		case bucket == 0:
			// account event without commit object -> operation=NULL, collection=NULL
			wantNullOperation++
			docs[i] = []byte(fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"account","account":{"active":true}}`, did, ts))
		case bucket == 1:
			// identity event without commit object -> operation=NULL, collection=NULL
			wantNullOperation++
			docs[i] = []byte(fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"identity","identity":{"handle":"u.bsky.social"}}`, did, ts))
		case bucket == 2:
			// commit event with explicit null operation & collection
			wantNullOperation++
			docs[i] = []byte(fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"commit","commit":{"rev":"r0","operation":null,"collection":null}}`, did, ts))
		default:
			op := "create"
			if bucket%4 == 0 {
				op = "delete"
			} else if bucket%7 == 0 {
				op = "update"
			}
			coll := collectionsList[bucket%len(collectionsList)]
			if op == "create" && coll == "app.bsky.feed.post" {
				wantCreatePost++
			}
			docs[i] = []byte(fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"commit","commit":{"rev":"r1","operation":%q,"collection":%q,"record":{"text":"payload-%d"}}}`, did, ts, op, coll, i%17))
		}
	}
	rng.Shuffle(total, func(i, j int) {
		ids[i], ids[j] = ids[j], ids[i]
		docs[i], docs[j] = docs[j], docs[i]
	})
	return ids, docs, wantCreatePost, wantNullOperation
}

func decodeProjectedStringAt(col *ProjectedColumnSlice, r int) (string, bool) {
	if col.Valid != nil && !col.Valid[r] {
		return "", false
	}
	if col.DictBytes != nil || col.Dict != nil || len(col.DictOffsets) > 1 {
		var code int64
		if len(col.DictCodesU32) > r {
			code = int64(col.DictCodesU32[r])
		} else {
			code = col.DictCodes[r]
		}
		if col.DictBytes != nil {
			return string(col.DictBytes[code]), true
		}
		if col.Dict != nil {
			return col.Dict[code], true
		}
		return string(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]]), true
	}
	return col.Strings[r], true
}

func TestGlobalSortMerge_NullableSortKeyNullsLastAndZonePruning(t *testing.T) {
	dir := t.TempDir()
	d, mgr := openJSONBenchSortTestManager(t, dir)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	opts, err := CollectionOptionsForEngine(EngineColumn, blueskyEnginePresetConfig())
	if err != nil {
		t.Fatalf("CollectionOptionsForEngine: %v", err)
	}
	col := createAndOpenJSONBenchTestCollection(t, mgr, &CollectionMeta{Name: "bluesky", Options: opts})

	const (
		totalRows = 48_000
		numParts  = 6
		batchRows = totalRows / numParts
	)
	ids, docs, wantCreatePost, wantNullOperation := buildShuffledBlueskyDocs(42, totalRows)
	for p := 0; p < numParts; p++ {
		start := p * batchRows
		end := start + batchRows
		if _, err := col.InsertBatch(ids[start:end], docs[start:end]); err != nil {
			t.Fatalf("InsertBatch(%d): %v", p, err)
		}
	}

	ctx := context.Background()
	preds := []ColumnZonePredicate{
		{Column: "kind", Op: ColumnZoneOpEq, IsString: true, StrVal: "commit"},
		{Column: "operation", Op: ColumnZoneOpEq, IsString: true, StrVal: "create"},
		{Column: "collection", Op: ColumnZoneOpEq, IsString: true, StrVal: "app.bsky.feed.post"},
	}

	countMatchingCreatePosts := func(requireNoNulls bool) (int64, ColumnarBatchScanStats) {
		t.Helper()
		zp := make([]ColumnZonePredicate, len(preds))
		copy(zp, preds)
		if requireNoNulls {
			for i := range zp {
				zp[i].RequireNoNullsToPrune = true
			}
		}
		var matched atomic.Int64
		stats, err := col.ScanProjectedColumnsParallel(
			ctx,
			[]string{"kind", "operation", "collection", "time_us"},
			ColumnarBatchScanOptions{
				Workers:        4,
				ZonePredicates: zp,
			},
			func(_ int, batch *ProjectedColumnBatch) error {
				var local int64
				for r := 0; r < batch.Rows; r++ {
					if batch.Visible != nil && !batch.Visible[r] {
						continue
					}
					k, kOK := decodeProjectedStringAt(&batch.Columns[0], r)
					op, opOK := decodeProjectedStringAt(&batch.Columns[1], r)
					cl, clOK := decodeProjectedStringAt(&batch.Columns[2], r)
					if kOK && opOK && clOK && k == "commit" && op == "create" && cl == "app.bsky.feed.post" {
						local++
					}
				}
				matched.Add(local)
				return nil
			},
		)
		if err != nil {
			t.Fatalf("ScanProjectedColumnsParallel(requireNoNulls=%v): %v", requireNoNulls, err)
		}
		return matched.Load(), stats
	}

	gotBefore, statsBefore := countMatchingCreatePosts(false)
	if gotBefore != wantCreatePost {
		t.Fatalf("before compaction matched = %d, want %d", gotBefore, wantCreatePost)
	}
	if statsBefore.PartsPruned != 0 {
		t.Fatalf("unsorted L0 PartsPruned = %d, want 0 before GlobalSortMerge", statsBefore.PartsPruned)
	}

	compactStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		GlobalSortMerge:      true,
		TargetMergedPartRows: 8_192 * 2, // 16,384 rows/part -> 3 sorted parts, 2 granules/part
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(GlobalSortMerge): %v", err)
	}
	if compactStats.PartsBefore != numParts || compactStats.PartsAfter < 2 {
		t.Fatalf("compactStats = %+v, want PartsBefore=%d PartsAfter>=2", compactStats, numParts)
	}

	// Verify 100% global sort order across all output parts and granules with NULLS LAST!
	type blueskyTuple struct {
		kind     string
		op       string
		opValid  bool
		col      string
		colValid bool
		did      string
		timeUS   int64
	}
	cmpNullableAsc := func(a string, aOK bool, b string, bOK bool) int {
		if !aOK || !bOK {
			if !aOK && !bOK {
				return 0
			}
			if !aOK {
				return 1 // NULLS LAST
			}
			return -1
		}
		return strings.Compare(a, b)
	}
	cmpTuple := func(a, b blueskyTuple) int {
		if c := strings.Compare(a.kind, b.kind); c != 0 {
			return c
		}
		if c := cmpNullableAsc(a.op, a.opValid, b.op, b.opValid); c != 0 {
			return c
		}
		if c := cmpNullableAsc(a.col, a.colValid, b.col, b.colValid); c != 0 {
			return c
		}
		if c := strings.Compare(a.did, b.did); c != 0 {
			return c
		}
		if a.timeUS < b.timeUS {
			return -1
		}
		if a.timeUS > b.timeUS {
			return 1
		}
		return 0
	}

	type partRange struct {
		gen                uint64
		rows               int64
		minKey             blueskyTuple
		maxKey             blueskyTuple
		commitNullSeen     bool
		commitNonNullAfter bool
	}
	var (
		totalVerified int64
		nullOpsSeen   int64
		partRanges    []partRange
	)
	_, err = col.ScanProjectedColumnsParallel(
		ctx,
		[]string{"kind", "operation", "collection", "did", "time_us"},
		ColumnarBatchScanOptions{Workers: 1},
		func(_ int, batch *ProjectedColumnBatch) error {
			if batch.Rows == 0 {
				return nil
			}
			var pr partRange
			pr.gen = batch.Generation
			var prev blueskyTuple
			for r := 0; r < batch.Rows; r++ {
				k, _ := decodeProjectedStringAt(&batch.Columns[0], r)
				op, opOK := decodeProjectedStringAt(&batch.Columns[1], r)
				cl, clOK := decodeProjectedStringAt(&batch.Columns[2], r)
				did, _ := decodeProjectedStringAt(&batch.Columns[3], r)
				ts := batch.Columns[4].Int64s[r]
				cur := blueskyTuple{
					kind:     k,
					op:       op,
					opValid:  opOK,
					col:      cl,
					colValid: clOK,
					did:      did,
					timeUS:   ts,
				}
				if !opOK {
					nullOpsSeen++
					if k == "commit" {
						pr.commitNullSeen = true
					}
				} else if k == "commit" && pr.commitNullSeen {
					pr.commitNonNullAfter = true
				}
				if r == 0 {
					pr.minKey = cur
				} else if cmpTuple(prev, cur) > 0 {
					return fmt.Errorf("in-part sort order violation in gen=%d at row %d: prev=%+v > cur=%+v", batch.Generation, r, prev, cur)
				}
				prev = cur
				pr.maxKey = cur
				pr.rows++
				totalVerified++
			}
			partRanges = append(partRanges, pr)
			return nil
		},
	)
	if err != nil {
		t.Fatalf("verify global sort order: %v", err)
	}
	if totalVerified != totalRows {
		t.Fatalf("verified rows = %d, want %d", totalVerified, totalRows)
	}
	if nullOpsSeen != wantNullOperation {
		t.Fatalf("null operation rows = %d, want %d", nullOpsSeen, wantNullOperation)
	}
	sort.Slice(partRanges, func(i, j int) bool {
		if c := cmpTuple(partRanges[i].minKey, partRanges[j].minKey); c != 0 {
			return c < 0
		}
		return cmpTuple(partRanges[i].maxKey, partRanges[j].maxKey) < 0
	})
	anyCommitNull := false
	seenCommitNullPart := false
	for i, pr := range partRanges {
		if pr.commitNonNullAfter {
			t.Fatalf("part gen=%d had non-null commit operation after NULL operation", pr.gen)
		}
		if seenCommitNullPart && pr.minKey.kind == "commit" && pr.minKey.opValid {
			t.Fatalf("part gen=%d had non-null commit operation after earlier commit-NULL part", pr.gen)
		}
		if pr.commitNullSeen {
			anyCommitNull = true
			seenCommitNullPart = true
		}
		if i > 0 && cmpTuple(partRanges[i-1].maxKey, pr.minKey) > 0 {
			t.Fatalf("overlapping output parts after GlobalSortMerge: part[%d](gen=%d max=%+v) > part[%d](gen=%d min=%+v)",
				i-1, partRanges[i-1].gen, partRanges[i-1].maxKey, i, pr.gen, pr.minKey)
		}
	}
	if !anyCommitNull {
		t.Fatalf("expected commit rows with NULL operation in fixture")
	}

	// Verify multi-part AND multi-granule zone pruning activates on selective Bluesky predicate!
	gotAfter, statsAfter := countMatchingCreatePosts(false)
	if gotAfter != wantCreatePost {
		t.Fatalf("after compaction matched = %d, want %d", gotAfter, wantCreatePost)
	}
	if statsAfter.PartsPruned <= 0 && statsAfter.GranulesPruned <= 0 {
		t.Fatalf("expected zone pruning after GlobalSortMerge, got stats=%+v", statsAfter)
	}
	if statsAfter.PartsPruned <= 0 {
		t.Fatalf("expected PartsPruned > 0 after multi-part GlobalSortMerge, got stats=%+v", statsAfter)
	}
	if statsAfter.GranulesPruned <= 0 {
		t.Fatalf("expected GranulesPruned > 0 after GlobalSortMerge, got stats=%+v", statsAfter)
	}

	// Verify RequireNoNullsToPrune 3VL soundness: must still return exact matches
	// and never unsoundly drop rows when evaluating fallible residual predicates.
	gotReqNoNulls, _ := countMatchingCreatePosts(true)
	if gotReqNoNulls != wantCreatePost {
		t.Fatalf("RequireNoNullsToPrune matched = %d, want %d", gotReqNoNulls, wantCreatePost)
	}
}

func TestGlobalSortMerge_AllNullableScalarTypesAscDescSpillAndSinglePartIdempotency(t *testing.T) {
	t.Run("all_nullable_scalar_types_asc_desc_and_spill", func(t *testing.T) {
		for _, includeNullableUintRowAsset := range []bool{false, true} {
			for _, dirMode := range []ColumnSortDirection{ColumnSortAscending, ColumnSortDescending} {
				for _, forceSpill := range []bool{false, true} {
					name := fmt.Sprintf("rowAssetUint=%v_dir=%s_spill=%v", includeNullableUintRowAsset, dirMode, forceSpill)
					t.Run(name, func(t *testing.T) {
						dir := t.TempDir()
						d, mgr := openJSONBenchSortTestManager(t, dir)
						defer func() {
							_ = mgr.Close()
							_ = d.Close()
						}()

						cols := []ColumnStoreColumn{
							{Name: "s", Path: "s", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
							{Name: "i", Path: "i", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
							{Name: "u_nn", Path: "u_nn", ValueType: ColumnStoreValueUint64, Nullable: false, Owner: TypedStorageOwnerColumnPart},
							{Name: "f", Path: "f", ValueType: ColumnStoreValueDouble, Nullable: true, Owner: TypedStorageOwnerColumnPart},
							{Name: "b", Path: "b", ValueType: ColumnStoreValueBool, Nullable: true, Owner: TypedStorageOwnerColumnPart},
							{Name: "extra_payload", Path: "extra_payload", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
						}
						sortKey := []ColumnSortKey{
							{Column: "b", Direction: dirMode},
							{Column: "i", Direction: dirMode},
							{Column: "u_nn", Direction: dirMode},
							{Column: "f", Direction: dirMode},
							{Column: "s", Direction: dirMode},
						}
						if includeNullableUintRowAsset {
							cols = append(cols, ColumnStoreColumn{
								Name: "u", Path: "u", ValueType: ColumnStoreValueUint64, Nullable: true, Owner: TypedStorageOwnerRowAsset,
							})
							sortKey = append(sortKey, ColumnSortKey{Column: "u", Direction: dirMode})
						}
						col := createAndOpenJSONBenchTestCollection(t, mgr, &CollectionMeta{
							Name: "all_types",
							Options: CollectionOptions{
								Engine:         EngineColumn,
								DocumentFormat: DocumentFormatJSON,
								PrimaryLayout:  PrimaryLayoutColumnShredded,
								ColumnStore: &ColumnStoreConfig{
									Enabled:         true,
									Columns:         cols,
									SortKey:         sortKey,
									RetainedPayload: ColumnRetainedPayloadNonColumn,
								},
							},
						})

						rng := rand.New(rand.NewSource(99))
						intChoices := []*int64{nil}
						for _, v := range []int64{math.MinInt64, -100, 0, 100, math.MaxInt64} {
							vv := v
							intChoices = append(intChoices, &vv)
						}
						uintChoices := []*uint64{nil}
						for _, v := range []uint64{0, 1, uint64(1) << 63, math.MaxUint64} {
							vv := v
							uintChoices = append(uintChoices, &vv)
						}
						uintNNChoices := []uint64{0, 7, uint64(1) << 63, math.MaxUint64}
						fltChoices := []*float64{nil}
						for _, v := range []float64{-1e9, -0.0, 0.0, 3.25, 1e9} {
							vv := v
							fltChoices = append(fltChoices, &vv)
						}
						boolChoices := []*bool{nil}
						for _, v := range []bool{false, true} {
							vv := v
							boolChoices = append(boolChoices, &vv)
						}
						strChoices := []*string{nil}
						for _, v := range []string{"", "alpha", "omega"} {
							vv := v
							strChoices = append(strChoices, &vv)
						}

						const total = 240
						for batch := 0; batch < 4; batch++ {
							var bIDs, bDocs [][]byte
							for r := 0; r < total/4; r++ {
								idx := batch*(total/4) + r
								id := []byte(fmt.Sprintf("k-%04d", idx))
								m := map[string]any{
									"u_nn":          uintNNChoices[rng.Intn(len(uintNNChoices))],
									"extra_payload": fmt.Sprintf("extra-%d", idx%7),
								}
								if p := intChoices[rng.Intn(len(intChoices))]; p != nil {
									m["i"] = *p
								} else if idx%2 == 0 {
									m["i"] = nil
								}
								if includeNullableUintRowAsset {
									if p := uintChoices[rng.Intn(len(uintChoices))]; p != nil {
										m["u"] = *p
									}
								}
								if p := fltChoices[rng.Intn(len(fltChoices))]; p != nil {
									m["f"] = *p
								}
								if p := boolChoices[rng.Intn(len(boolChoices))]; p != nil {
									m["b"] = *p
								}
								if p := strChoices[rng.Intn(len(strChoices))]; p != nil {
									m["s"] = *p
								}
								raw, err := json.Marshal(m)
								if err != nil {
									t.Fatalf("Marshal: %v", err)
								}
								bIDs = append(bIDs, id)
								bDocs = append(bDocs, raw)
							}
							if _, err := col.InsertBatch(bIDs, bDocs); err != nil {
								t.Fatalf("InsertBatch(%d): %v", batch, err)
							}
						}

						compactOpts := ColumnStoreCompactOptions{
							MergeInsertOnlyParts: true,
							GlobalSortMerge:      true,
							TargetMergedPartRows: 50,
						}
						if forceSpill {
							compactOpts.GlobalSortMergeMemoryBudgetBytes = 64 << 10
						}
						if _, err := col.ColumnStoreCompact(context.Background(), compactOpts); err != nil {
							t.Fatalf("ColumnStoreCompact: %v", err)
						}

						// Collect row IDs (and optional rowAsset column "u") per generation.
						type rowAssetEntry struct {
							id   string
							uVal columnDeclaredValue
						}
						byGen := make(map[uint64][]rowAssetEntry)
						_, err := col.scanColumnPhysicalRows(columnPhysicalScanRequest{
							Visitor: func(row columnPhysicalScanRowView) error {
								var entry rowAssetEntry
								entry.id = string(row.ID)
								if includeNullableUintRowAsset && len(row.Values) == 1 {
									cloneColumnDeclaredValueInto(&entry.uVal, row.Values[0])
								}
								byGen[row.Generation] = append(byGen[row.Generation], entry)
								return nil
							},
						})
						if err != nil {
							t.Fatalf("scanColumnPhysicalRows: %v", err)
						}

						view, closeView, err := col.prepareColumnPhysicalScanSnapshotView()
						if err != nil {
							t.Fatalf("prepareColumnPhysicalScanSnapshotView: %v", err)
						}
						defer closeView()

						typedRefsByGen, err := typedColumnPhysicalQueryRefsByGeneration(view)
						if err != nil {
							t.Fatalf("typedColumnPhysicalQueryRefsByGeneration: %v", err)
						}
						typedFields := columnStoreTypedColumnPartFields(view.FullConfig)
						rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(d.ColumnAssetRootDir(), view.FullConfig.AssetManager.Namespace, "")
						if err != nil {
							t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
						}
						defer func() { _ = rc.close() }()
						adapterOpts := typedColumnAdapterOptions{
							Fields:          typedFields,
							SchemaVersion:   uint32(view.FullConfig.SchemaHash),
							DictionaryModes: typedColumnValuesByCodeDictionaryModes(typedFields),
						}
						var partBuf globalSortTypedPartBuffer
						defer partBuf.resetRefs()
						var rawScratch []byte

						dirs := make([]ColumnSortDirection, len(sortKey))
						for i := range dirs {
							dirs[i] = dirMode
						}
						// Order of typed columns in typedFields: s(0), i(1), u_nn(2), f(3), b(4).
						// Order in sortKey: b(4), i(1), u_nn(2), f(3), s(0) [, u(rowAsset 0)].
						typedOrder := []int{4, 1, 2, 3, 0}

						type partKeyBounds struct {
							gen    uint64
							minKey []globalSortKeyAtom
							maxKey []globalSortKeyAtom
						}
						var bounds []partKeyBounds
						seen := 0
						for _, ar := range view.AssetRefs {
							if ar.Reason == ColumnPublishOperationDelete {
								continue
							}
							gen := ar.Ref.Generation
							ra := byGen[gen]
							tref, ok := typedRefsByGen[gen]
							if !ok {
								t.Fatalf("missing typed_column_part for gen=%d", gen)
							}
							raw, err := rc.read(tref.Ref, rawScratch)
							if err != nil {
								t.Fatalf("read typed_column_part gen=%d: %v", gen, err)
							}
							rawScratch = raw
							part, rowCount, _, err := typedColumnAdapterParseProjectedPartWithLocators(adapterOpts, raw, true)
							if err != nil {
								t.Fatalf("parse typed_column_part gen=%d: %v", gen, err)
							}
							if len(ra) != rowCount {
								t.Fatalf("gen=%d rowAsset rows=%d != typed part rows=%d", gen, len(ra), rowCount)
							}
							if rowCount == 0 {
								continue
							}
							if err := partBuf.decodeFromPart(part); err != nil {
								t.Fatalf("decodeFromPart gen=%d: %v", gen, err)
							}
							var prevKey []globalSortKeyAtom
							var prevID string
							var minK, maxK []globalSortKeyAtom
							for r := 0; r < rowCount; r++ {
								curKey := make([]globalSortKeyAtom, len(sortKey))
								for ci, tIdx := range typedOrder {
									atom, aErr := partBuf.sortAtomAt(tIdx, r)
									if aErr != nil {
										t.Fatalf("sortAtomAt gen=%d row=%d col=%d: %v", gen, r, tIdx, aErr)
									}
									curKey[ci] = atom
								}
								if includeNullableUintRowAsset {
									atom, aErr := globalSortAtomFromDeclaredValue(ra[r].uVal)
									if aErr != nil {
										t.Fatalf("rowAsset sortAtom gen=%d row=%d: %v", gen, r, aErr)
									}
									curKey[5] = atom
								}
								curID := ra[r].id
								if r == 0 {
									minK = curKey
								} else {
									cmp := compareGlobalSortKey(prevKey, curKey, dirs)
									if cmp > 0 || (cmp == 0 && prevID > curID) {
										t.Fatalf("gen=%d row %d out of order: prevKey=%+v prevID=%q curKey=%+v curID=%q", gen, r, prevKey, prevID, curKey, curID)
									}
								}
								prevKey = curKey
								prevID = curID
								maxK = curKey
								seen++
							}
							partBuf.resetRefs()
							bounds = append(bounds, partKeyBounds{gen: gen, minKey: minK, maxKey: maxK})
						}
						if seen != total {
							t.Fatalf("seen rows = %d, want %d", seen, total)
						}
						sort.Slice(bounds, func(i, j int) bool {
							if c := compareGlobalSortKey(bounds[i].minKey, bounds[j].minKey, dirs); c != 0 {
								return c < 0
							}
							return compareGlobalSortKey(bounds[i].maxKey, bounds[j].maxKey, dirs) < 0
						})
						for i := 1; i < len(bounds); i++ {
							if compareGlobalSortKey(bounds[i-1].maxKey, bounds[i].minKey, dirs) > 0 {
								t.Fatalf("overlapping output parts: part[%d](gen=%d max=%+v) > part[%d](gen=%d min=%+v)",
									i-1, bounds[i-1].gen, bounds[i-1].maxKey, i, bounds[i].gen, bounds[i].minKey)
							}
						}
					})
				}
			}
		}
	})

	t.Run("single_part_unsorted_compacts_then_is_idempotent", func(t *testing.T) {
		dir := t.TempDir()
		d, mgr := openJSONBenchSortTestManager(t, dir)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
		}()

		opts, err := CollectionOptionsForEngine(EngineColumn, blueskyEnginePresetConfig())
		if err != nil {
			t.Fatalf("CollectionOptionsForEngine: %v", err)
		}
		col := createAndOpenJSONBenchTestCollection(t, mgr, &CollectionMeta{Name: "single_part", Options: opts})

		// Insert a single unsorted batch where IDs are ascending ("a", "b", "c", "d")
		// while SortKey (kind, operation, ...) is out of order (NULL operation first!).
		ids := [][]byte{[]byte("id-1"), []byte("id-2"), []byte("id-3"), []byte("id-4")}
		docs := [][]byte{
			[]byte(`{"did":"did:1","time_us":40,"kind":"commit"}`), // operation=NULL (must move AFTER "create" and "delete"!)
			[]byte(`{"did":"did:2","time_us":30,"kind":"commit","commit":{"operation":"delete","collection":"app.bsky.feed.post"}}`),
			[]byte(`{"did":"did:3","time_us":20,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`),
			[]byte(`{"did":"did:4","time_us":10,"kind":"account"}`), // kind="account" (must move FIRST!)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		genBefore := col.Meta().Options.ColumnStore.ActiveManifest.Generation

		ctx := context.Background()
		_, err = col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			GlobalSortMerge:      true,
		})
		if err != nil {
			t.Fatalf("first ColumnStoreCompact: %v", err)
		}
		genAfterFirst := col.Meta().Options.ColumnStore.ActiveManifest.Generation
		if genAfterFirst <= genBefore {
			t.Fatalf("expected first single-part GlobalSortMerge to rewrite unsorted L0 part (genBefore=%d genAfterFirst=%d)", genBefore, genAfterFirst)
		}

		// Verify physical row order is now: account(NULL), commit(create), commit(delete), commit(NULL).
		var gotKinds []string
		var gotOps []string
		_, err = col.ScanProjectedColumnsParallel(ctx, []string{"kind", "operation"}, ColumnarBatchScanOptions{Workers: 1}, func(_ int, batch *ProjectedColumnBatch) error {
			for r := 0; r < batch.Rows; r++ {
				k, _ := decodeProjectedStringAt(&batch.Columns[0], r)
				op, ok := decodeProjectedStringAt(&batch.Columns[1], r)
				if !ok {
					op = "<NULL>"
				}
				gotKinds = append(gotKinds, k)
				gotOps = append(gotOps, op)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("ScanProjectedColumnsParallel: %v", err)
		}
		wantKinds := []string{"account", "commit", "commit", "commit"}
		wantOps := []string{"<NULL>", "create", "delete", "<NULL>"}
		if fmt.Sprint(gotKinds) != fmt.Sprint(wantKinds) || fmt.Sprint(gotOps) != fmt.Sprint(wantOps) {
			t.Fatalf("got kinds=%v ops=%v, want kinds=%v ops=%v", gotKinds, gotOps, wantKinds, wantOps)
		}

		// Second call on already-sorted single generation must be an idempotent no-op!
		if _, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts: true,
			GlobalSortMerge:      true,
		}); err != nil {
			t.Fatalf("second ColumnStoreCompact: %v", err)
		}
		genAfterSecond := col.Meta().Options.ColumnStore.ActiveManifest.Generation
		if genAfterSecond != genAfterFirst {
			t.Fatalf("expected second single-part GlobalSortMerge to be idempotent no-op, gen advanced %d -> %d", genAfterFirst, genAfterSecond)
		}
		// Also verify single-part uint64 sort key (> MaxInt64) + extra non-key typed column
		// compacts cleanly and is idempotent on a second call.
		u64Col := createAndOpenJSONBenchTestCollection(t, mgr, &CollectionMeta{
			Name: "single_part_u64_extra",
			Options: CollectionOptions{
				Engine:         EngineColumn,
				DocumentFormat: DocumentFormatJSON,
				PrimaryLayout:  PrimaryLayoutColumnShredded,
				ColumnStore: &ColumnStoreConfig{
					Enabled: true,
					Columns: []ColumnStoreColumn{
						{Name: "u_key", Path: "u_key", ValueType: ColumnStoreValueUint64, Nullable: false, Owner: TypedStorageOwnerColumnPart},
						{Name: "note", Path: "note", ValueType: ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
					},
					SortKey:         []ColumnSortKey{{Column: "u_key"}},
					RetainedPayload: ColumnRetainedPayloadNonColumn,
				},
			},
		})
		if _, err := u64Col.InsertBatch(
			[][]byte{[]byte("a"), []byte("b")},
			[][]byte{
				[]byte(fmt.Sprintf(`{"u_key":%d,"note":"max"}`, uint64(math.MaxUint64))),
				[]byte(fmt.Sprintf(`{"u_key":%d,"note":"high"}`, uint64(1)<<63)),
			},
		); err != nil {
			t.Fatalf("InsertBatch(u64Col): %v", err)
		}
		u64Gen0 := u64Col.Meta().Options.ColumnStore.ActiveManifest.Generation
		if _, err := u64Col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{MergeInsertOnlyParts: true, GlobalSortMerge: true}); err != nil {
			t.Fatalf("first u64Col ColumnStoreCompact: %v", err)
		}
		u64Gen1 := u64Col.Meta().Options.ColumnStore.ActiveManifest.Generation
		if u64Gen1 <= u64Gen0 {
			t.Fatalf("expected u64Col unsorted single part to compact (%d -> %d)", u64Gen0, u64Gen1)
		}
		if _, err := u64Col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{MergeInsertOnlyParts: true, GlobalSortMerge: true}); err != nil {
			t.Fatalf("second u64Col ColumnStoreCompact: %v", err)
		}
		if u64Gen2 := u64Col.Meta().Options.ColumnStore.ActiveManifest.Generation; u64Gen2 != u64Gen1 {
			t.Fatalf("expected second u64Col ColumnStoreCompact to be idempotent, gen %d -> %d", u64Gen1, u64Gen2)
		}
	})
}

func TestIngestFiles_OnErrorIgnore_RowLevelDeclaredCoercionFiltering(t *testing.T) {
	for _, fullRetained := range []bool{false, true} {
		name := "column_shredded_non_column"
		if fullRetained {
			name = "hybrid_full_retained"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d, mgr := openJSONBenchSortTestManager(t, dir)
			defer func() {
				_ = mgr.Close()
				_ = d.Close()
			}()

			var opts CollectionOptions
			var err error
			if !fullRetained {
				opts, err = CollectionOptionsForEngine(EngineColumn, blueskyEnginePresetConfig())
			} else {
				cfg := blueskyEnginePresetConfig()
				cfg.OmitPrimaryKeyIndex = false
				cfg.RetainedPayload = ColumnRetainedPayloadFull
				opts, err = CollectionOptionsForEngine(EngineHybrid, cfg)
			}
			if err != nil {
				t.Fatalf("CollectionOptionsForEngine: %v", err)
			}
			col := createAndOpenJSONBenchTestCollection(t, mgr, &CollectionMeta{Name: "events", Options: opts})

			// File 1: ALL lines are syntactically valid JSON objects (so json.Valid(doc) skips 0!),
			// mixing 3 good Bluesky rows + 2 bad declared-type rows ("time_us": "invalid", missing NOT NULL "kind").
			ndjson1 := filepath.Join(t.TempDir(), "valid_json_bad_coercion.ndjson")
			lines1 := []string{
				`{"did":"did:1","time_us":100,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`,
				`{"did":"did:bad_time","time_us":"invalid","kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post"}}`,
				`{"did":"did:2","time_us":200,"kind":"identity"}`,
				`{"did":"did:missing_kind","time_us":300,"commit":{"operation":"create"}}`,
				`{"did":"did:3","time_us":400,"kind":"commit","commit":{"operation":"delete","collection":"app.bsky.feed.like"}}`,
			}
			if err := os.WriteFile(ndjson1, []byte(strings.Join(lines1, "\n")+"\n"), 0o644); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}

			// Under ON_ERROR stop, the bad coercion must still fail closed with ErrColumnDeclaredValueUnsupported!
			_, stopErr := col.IngestFiles(context.Background(), []string{ndjson1}, IngestFilesOptions{
				Format:    IngestFilesFormatNDJSON,
				OnError:   IngestFilesOnErrorStop,
				BatchSize: 16,
			})
			if !errors.Is(stopErr, ErrColumnDeclaredValueUnsupported) {
				t.Fatalf("IngestFiles(OnErrorStop) err = %v, want ErrColumnDeclaredValueUnsupported", stopErr)
			}

			// Under ON_ERROR ignore, only the 2 bad-coercion rows are skipped and the 3 valid rows commit!
			res1, err := col.IngestFiles(context.Background(), []string{ndjson1}, IngestFilesOptions{
				Format:    IngestFilesFormatNDJSON,
				OnError:   IngestFilesOnErrorIgnore,
				BatchSize: 16,
			})
			if err != nil {
				t.Fatalf("IngestFiles(OnErrorIgnore, valid JSON + bad coercion): %v", err)
			}
			if res1.RowsInserted != 3 || res1.RowsSkipped != 2 {
				t.Fatalf("res1 = %+v, want RowsInserted=3 RowsSkipped=2", res1)
			}

			// File 2: ALL lines in batch have bad declared types -> 0 inserted, all skipped, no error.
			ndjsonAllBad := filepath.Join(t.TempDir(), "all_bad_coercion.ndjson")
			allBadLines := []string{
				`{"did":"did:b1","time_us":"nan","kind":"commit"}`,
				`{"did":"did:b2","time_us":true,"kind":"commit"}`,
			}
			if err := os.WriteFile(ndjsonAllBad, []byte(strings.Join(allBadLines, "\n")+"\n"), 0o644); err != nil {
				t.Fatalf("WriteFile(allBad): %v", err)
			}
			res2, err := col.IngestFiles(context.Background(), []string{ndjsonAllBad}, IngestFilesOptions{
				Format:    IngestFilesFormatNDJSON,
				OnError:   IngestFilesOnErrorIgnore,
				BatchSize: 16,
			})
			if err != nil {
				t.Fatalf("IngestFiles(allBad): %v", err)
			}
			if res2.RowsInserted != 0 || res2.RowsSkipped != 2 {
				t.Fatalf("res2 = %+v, want RowsInserted=0 RowsSkipped=2", res2)
			}

			// File 3: Mixed malformed JSON + valid JSON with bad declared type in the SAME batch!
			ndjsonMixed := filepath.Join(t.TempDir(), "mixed_syntax_and_coercion.ndjson")
			mixedLines := []string{
				`{"did":"did:trunc","time_us":1`,
				`{"did":"did:bad_int","time_us":{"nested":1},"kind":"commit"}`,
				`{"did":"did:4","time_us":500,"kind":"account"}`,
			}
			if err := os.WriteFile(ndjsonMixed, []byte(strings.Join(mixedLines, "\n")+"\n"), 0o644); err != nil {
				t.Fatalf("WriteFile(mixed): %v", err)
			}
			res3, err := col.IngestFiles(context.Background(), []string{ndjsonMixed}, IngestFilesOptions{
				Format:    IngestFilesFormatNDJSON,
				OnError:   IngestFilesOnErrorIgnore,
				BatchSize: 16,
			})
			if err != nil {
				t.Fatalf("IngestFiles(mixed): %v", err)
			}
			if res3.RowsInserted != 1 || res3.RowsSkipped != 2 {
				t.Fatalf("res3 = %+v, want RowsInserted=1 RowsSkipped=2", res3)
			}
		})
	}
}

func TestEstimateCompactSortBucketSortScratchBytes_ReservesAtomSlabForNonCompactKeys(t *testing.T) {
	const rows = 1000
	var b compactSortBucket
	b.rows = rows
	b.cols = []compactBucketColumn{
		{
			spec:  ColumnStoreColumn{Name: "a", ValueType: ColumnStoreValueInt64, Nullable: true},
			i64:   make([]int64, rows),
			flags: make([]uint8, rows),
		},
		{
			spec: ColumnStoreColumn{Name: "b", ValueType: ColumnStoreValueInt64, Nullable: false},
			i64:  make([]int64, rows),
		},
	}
	estNonCompact := estimateCompactSortBucketSortScratchBytes(&b, []int{0, 1})
	wantMin := int64(rows) * (68 + 2*int64(unsafe.Sizeof(globalSortKeyAtom{})))
	if estNonCompact < wantMin {
		t.Fatalf("estimateCompactSortBucketSortScratchBytes(nullable int64) = %d, want >= %d", estNonCompact, wantMin)
	}
	b.cols[0].flags = nil
	estCompact := estimateCompactSortBucketSortScratchBytes(&b, []int{0, 1})
	if estCompact >= estNonCompact {
		t.Fatalf("expected compact int64 scratch estimate (%d) < nullable non-compact estimate (%d)", estCompact, estNonCompact)
	}
}

func BenchmarkJSONBenchNullableSortKeyZonePruning(b *testing.B) {
	dir := b.TempDir()
	d, mgr := openJSONBenchSortTestManager(b, dir)
	defer func() {
		_ = mgr.Close()
		_ = d.Close()
	}()

	opts, err := CollectionOptionsForEngine(EngineColumn, blueskyEnginePresetConfig())
	if err != nil {
		b.Fatalf("CollectionOptionsForEngine: %v", err)
	}
	col := createAndOpenJSONBenchTestCollection(b, mgr, &CollectionMeta{Name: "bluesky_bench", Options: opts})

	const (
		totalRows = 65_536
		numParts  = 8
		batchRows = totalRows / numParts
	)
	ids, docs, wantMatches, _ := buildShuffledBlueskyDocs(2026, totalRows)
	for p := 0; p < numParts; p++ {
		if _, err := col.InsertBatch(ids[p*batchRows:(p+1)*batchRows], docs[p*batchRows:(p+1)*batchRows]); err != nil {
			b.Fatalf("InsertBatch(%d): %v", p, err)
		}
	}

	ctx := context.Background()
	scanSelective := func() (int64, ColumnarBatchScanStats, error) {
		var matched atomic.Int64
		stats, err := col.ScanProjectedColumnsParallel(
			ctx,
			[]string{"kind", "operation", "collection", "did", "time_us"},
			ColumnarBatchScanOptions{
				Workers:                       4,
				FilterOnlyColumns:             []bool{true, true, true, false, false},
				AcceptDictCodesU32:            true,
				SkipStringDictMaterialization: true,
				ZonePredicates: []ColumnZonePredicate{
					{Column: "kind", Op: ColumnZoneOpEq, IsString: true, StrVal: "commit"},
					{Column: "operation", Op: ColumnZoneOpEq, IsString: true, StrVal: "create"},
					{Column: "collection", Op: ColumnZoneOpEq, IsString: true, StrVal: "app.bsky.feed.post"},
				},
			},
			func(_ int, batch *ProjectedColumnBatch) error {
				all0 := batch.IsZonePredicateAlwaysTrue(0)
				all1 := batch.IsZonePredicateAlwaysTrue(1)
				all2 := batch.IsZonePredicateAlwaysTrue(2)
				var sum int64
				for r := 0; r < batch.Rows; r++ {
					if !all0 {
						if k, ok := decodeProjectedStringAt(&batch.Columns[0], r); !ok || k != "commit" {
							continue
						}
					}
					if !all1 {
						if op, ok := decodeProjectedStringAt(&batch.Columns[1], r); !ok || op != "create" {
							continue
						}
					}
					if !all2 {
						if cl, ok := decodeProjectedStringAt(&batch.Columns[2], r); !ok || cl != "app.bsky.feed.post" {
							continue
						}
					}
					sum++
				}
				matched.Add(sum)
				return nil
			},
		)
		return matched.Load(), stats, err
	}

	b.Run("Before_UnsortedL0", func(b *testing.B) {
		b.ReportAllocs()
		var lastStats ColumnarBatchScanStats
		for i := 0; i < b.N; i++ {
			got, st, err := scanSelective()
			if err != nil {
				b.Fatalf("scanSelective: %v", err)
			}
			if got != wantMatches {
				b.Fatalf("got=%d want=%d", got, wantMatches)
			}
			lastStats = st
		}
		b.ReportMetric(float64(lastStats.PartsPruned), "parts_pruned")
		b.ReportMetric(float64(lastStats.GranulesPruned), "granules_pruned")
	})

	if _, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		GlobalSortMerge:      true,
		TargetMergedPartRows: 8_192,
	}); err != nil {
		b.Fatalf("ColumnStoreCompact(GlobalSortMerge): %v", err)
	}

	b.Run("After_GlobalSortMerge_NullableSortKey", func(b *testing.B) {
		b.ReportAllocs()
		var lastStats ColumnarBatchScanStats
		for i := 0; i < b.N; i++ {
			got, st, err := scanSelective()
			if err != nil {
				b.Fatalf("scanSelective: %v", err)
			}
			if got != wantMatches {
				b.Fatalf("got=%d want=%d", got, wantMatches)
			}
			lastStats = st
		}
		b.ReportMetric(float64(lastStats.PartsPruned), "parts_pruned")
		b.ReportMetric(float64(lastStats.GranulesPruned), "granules_pruned")
	})
}
