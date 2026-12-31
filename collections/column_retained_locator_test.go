package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"sync"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/typedcolumn"
)

func TestPackedSemanticStreamV2LocatorRoundTripAndBounds(t *testing.T) {
	cases := []struct {
		blockID uint64
		row     uint64
	}{
		{1, 0},
		{1, columnRetainedSemanticStreamV1BlockRows - 1},
		{2, 0},
		{42, 1337},
		{semanticStreamPackedLocatorMaxBlockID, 0},
		{semanticStreamPackedLocatorMaxBlockID, columnRetainedSemanticStreamV1BlockRows - 1},
	}
	for _, tc := range cases {
		packed, err := packSemanticStreamV2Locator(tc.blockID, tc.row)
		if err != nil {
			t.Fatalf("pack(%d, %d): %v", tc.blockID, tc.row, err)
		}
		if packed == 0 {
			t.Fatalf("pack(%d, %d) produced zero sentinel", tc.blockID, tc.row)
		}
		if int64(packed) <= 0 {
			t.Fatalf("pack(%d, %d) int64(%d) must be strictly positive", tc.blockID, tc.row, int64(packed))
		}
		gotBlock, gotRow, err := unpackSemanticStreamV2Locator(packed)
		if err != nil {
			t.Fatalf("unpack(%#x): %v", packed, err)
		}
		if gotBlock != tc.blockID || gotRow != tc.row {
			t.Fatalf("round-trip (%d, %d) got (%d, %d)", tc.blockID, tc.row, gotBlock, gotRow)
		}
	}

	// Verify contiguous +1 progression across a full block boundary for compression optimality.
	endOfBlock1, err := packSemanticStreamV2Locator(1, columnRetainedSemanticStreamV1BlockRows-1)
	if err != nil {
		t.Fatalf("pack endOfBlock1: %v", err)
	}
	startOfBlock2, err := packSemanticStreamV2Locator(2, 0)
	if err != nil {
		t.Fatalf("pack startOfBlock2: %v", err)
	}
	if startOfBlock2 != endOfBlock1+1 {
		t.Fatalf("expected contiguous +1 across full block boundary: block1_last=%d block2_first=%d", endOfBlock1, startOfBlock2)
	}

	// Fail-closed invalid inputs.
	if _, err := packSemanticStreamV2Locator(0, 0); err == nil {
		t.Fatal("expected error for zero blockID")
	}
	if _, err := packSemanticStreamV2Locator(semanticStreamPackedLocatorMaxBlockID+1, 0); err == nil {
		t.Fatal("expected error for overflowing blockID")
	}
	if _, err := packSemanticStreamV2Locator(1, columnRetainedSemanticStreamV1BlockRows); err == nil {
		t.Fatal("expected error for row == blockRows")
	}
	if _, _, err := unpackSemanticStreamV2Locator(0); err == nil {
		t.Fatal("expected error for packed == 0")
	}
	if bID, rowIdx, err := unpackSemanticStreamV2Locator(semanticStreamPackedLocatorEmptyObject); err != nil || bID != 0 || rowIdx != 0 {
		t.Fatalf("expected semanticStreamPackedLocatorEmptyObject to unpack cleanly to (0, 0), got (%d, %d, %v)", bID, rowIdx, err)
	}
	if _, _, err := unpackSemanticStreamV2Locator(1 << 63); err == nil {
		t.Fatal("expected error for sign-bit-set packed locator")
	}
	if _, _, err := unpackSemanticStreamV2Locator(5); err == nil {
		t.Fatal("expected error for zero blockID inside packed locator")
	}

	// Compact v2 locator bytes round-trip; SHA-256 v1 locator fails closed.
	key := columnRetainedSemanticStreamV2BlockKey(77)
	rawV2 := encodeColumnRetainedSemanticStreamV1Locator(key[:], 123)
	packedV2, err := packSemanticStreamV2LocatorFromRaw(rawV2)
	if err != nil {
		t.Fatalf("packSemanticStreamV2LocatorFromRaw(v2): %v", err)
	}
	gotBlock, gotRow, err := unpackSemanticStreamV2Locator(packedV2)
	if err != nil || gotBlock != 77 || gotRow != 123 {
		t.Fatalf("raw v2 round-trip got (%d, %d, %v)", gotBlock, gotRow, err)
	}
	shaKey := make([]byte, 32)
	shaKey[0] = 1
	rawV1 := encodeColumnRetainedSemanticStreamV1Locator(shaKey, 5)
	if _, err := packSemanticStreamV2LocatorFromRaw(rawV1); err == nil {
		t.Fatal("expected fail-closed error for 32-byte v1 SHA-256 locator")
	}
}

func decodeJSONObjectForEquivalence(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil {
		t.Fatalf("decode JSON %q: %v", string(raw), err)
	}
	return obj
}

func makeBlueskyGap1CFixtureDocs(n int) (ids [][]byte, docs [][]byte, byTime map[int64]map[string]any) {
	ids = make([][]byte, n)
	docs = make([][]byte, n)
	byTime = make(map[int64]map[string]any, n)
	ops := []string{"create", "update", "delete"}
	cols := []string{"app.bsky.feed.post", "app.bsky.feed.like", "app.bsky.graph.follow"}
	for i := 0; i < n; i++ {
		ts := int64(1700000000000000) + int64((i*7919)%n)*1000 + int64(i)
		did := fmt.Sprintf("did:plc:user%05d", i%313)
		ids[i] = []byte(fmt.Sprintf("doc-%06d", i))
		var doc string
		switch i % 7 {
		case 0:
			// identity event: commit object completely absent (nullable PATH columns missing).
			doc = fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"identity","identity":{"did":%q,"handle":"u%d.bsky.social","seq":%d}}`, did, ts, did, i, i*3)
		case 1:
			// account event: commit absent, nested booleans/arrays/null.
			doc = fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"account","account":{"active":true,"seq":%d,"status":null},"tags":["alpha","beta-%d"]}`, did, ts, i*5, i)
		case 2:
			// commit event with \u0000 and unicode inside undeclared commit.record.text.
			doc = fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"commit","commit":{"rev":"rev-%06d","operation":%q,"collection":%q,"rkey":"rk-%d","record":{"$type":"app.bsky.feed.post","text":"hello\u0000world 🚀 #%d","langs":["en","ja"],"meta":{"nested":{"depth":3,"flag":false}}}}}`,
				did, ts, i, ops[i%len(ops)], cols[i%len(cols)], i, i)
		case 3:
			// commit event with explicit null operation.
			doc = fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"commit","commit":{"rev":"rev-%06d","operation":null,"collection":%q,"cid":"bafy-%d"}}`,
				did, ts, i, cols[i%len(cols)], i)
		default:
			// standard commit event with undeclared rev, rkey, cid, record.
			doc = fmt.Sprintf(`{"did":%q,"time_us":%d,"kind":"commit","commit":{"rev":"rev-%06d","operation":%q,"collection":%q,"rkey":"rk-%d","cid":"cid-%d","record":{"text":"post body %d","replyCount":%d}}}`,
				did, ts, i, ops[i%len(ops)], cols[i%len(cols)], i, i, i, i%19)
		}
		docs[i] = []byte(doc)
		dec := json.NewDecoder(bytes.NewReader(docs[i]))
		dec.UseNumber()
		var obj map[string]any
		if err := dec.Decode(&obj); err != nil {
			panic(err)
		}
		byTime[ts] = obj
	}
	return ids, docs, byTime
}

func blueskyGap1CColumnStoreConfig(omitPK bool, retained ColumnRetainedPayloadPolicy) *ColumnStoreConfig {
	cfg := &ColumnStoreConfig{
		Enabled:             true,
		OmitPrimaryKeyIndex: omitPK,
		RetainedPayload:     retained,
		Columns: []ColumnStoreColumn{
			{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
			{Name: "operation", Path: "commit.operation", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Nullable: true, Dictionary: true},
			{Name: "collection", Path: "commit.collection", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Nullable: true, Dictionary: true},
			{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
			{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		},
		SortKey: []ColumnSortKey{
			{Column: "kind"},
			{Column: "operation"},
			{Column: "collection"},
			{Column: "did"},
			{Column: "time_us"},
		},
	}
	if retained == ColumnRetainedPayloadNonColumn {
		cfg.RetainedPayloadEncoding = ColumnRetainedPayloadEncodingSemanticStreamV1
	}
	return cfg
}

func verifyReconstructedDocsMatchExact(t *testing.T, label string, col *Collection, wantByTime map[int64]map[string]any) {
	t.Helper()
	ctx := context.Background()

	checkSet := func(scanName string, gotDocs [][]byte) {
		t.Helper()
		if len(gotDocs) != len(wantByTime) {
			t.Fatalf("%s [%s]: got %d docs want %d", label, scanName, len(gotDocs), len(wantByTime))
		}
		seen := make(map[int64]bool, len(gotDocs))
		for _, raw := range gotDocs {
			obj := decodeJSONObjectForEquivalence(t, raw)
			tsNum, ok := obj["time_us"].(json.Number)
			if !ok {
				t.Fatalf("%s [%s]: missing time_us in %s", label, scanName, string(raw))
			}
			ts, err := tsNum.Int64()
			if err != nil {
				t.Fatalf("%s [%s]: parse time_us: %v", label, scanName, err)
			}
			if seen[ts] {
				t.Fatalf("%s [%s]: duplicate time_us=%d", label, scanName, ts)
			}
			seen[ts] = true
			want, ok := wantByTime[ts]
			if !ok {
				t.Fatalf("%s [%s]: unexpected time_us=%d doc=%s", label, scanName, ts, string(raw))
			}
			if !reflect.DeepEqual(obj, want) {
				gotJSON, _ := json.Marshal(obj)
				wantJSON, _ := json.Marshal(want)
				t.Fatalf("%s [%s]: semantic mismatch for time_us=%d\n got: %s\nwant: %s", label, scanName, ts, string(gotJSON), string(wantJSON))
			}
		}
	}

	// 1. ScanBorrowedDocumentsFunc (full + truncated).
	var borrowed [][]byte
	trunc, err := col.ScanBorrowedDocumentsFunc(len(wantByTime)+10, func(rec BorrowedDocumentRecord) (bool, error) {
		borrowed = append(borrowed, bytes.Clone(rec.Document))
		return true, nil
	})
	if err != nil || trunc {
		t.Fatalf("%s ScanBorrowedDocumentsFunc: trunc=%v err=%v", label, trunc, err)
	}
	checkSet("ScanBorrowedDocumentsFunc", borrowed)

	var limited int
	trunc, err = col.ScanBorrowedDocumentsFunc(5, func(rec BorrowedDocumentRecord) (bool, error) {
		limited++
		return true, nil
	})
	if err != nil || !trunc || limited != 5 {
		t.Fatalf("%s ScanBorrowedDocumentsFunc(5): limited=%d trunc=%v err=%v", label, limited, trunc, err)
	}

	// 2. ScanBorrowedDocumentsRangeFuncContext (forward works; reverse fails closed).
	var fwd [][]byte
	if _, err := col.ScanBorrowedDocumentsRangeFuncContext(ctx, PrimaryKeyRangeScanOptions{}, len(wantByTime)+10, func(rec BorrowedDocumentRecord) (bool, error) {
		fwd = append(fwd, bytes.Clone(rec.Document))
		return true, nil
	}); err != nil {
		t.Fatalf("%s ScanBorrowedDocumentsRangeFuncContext(fwd): %v", label, err)
	}
	checkSet("RangeFwd", fwd)

	if _, err := col.ScanBorrowedDocumentsRangeFuncContext(ctx, PrimaryKeyRangeScanOptions{Reverse: true}, 10, func(rec BorrowedDocumentRecord) (bool, error) {
		return true, nil
	}); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("%s ScanBorrowedDocumentsRangeFuncContext(rev) err=%v want ErrPrimaryKeyIndexOmitted", label, err)
	}

	// 2b. ScanBorrowedDocumentsParallelPartitions (full scan + early stop).
	var partDocs [][]byte
	if err := col.ScanBorrowedDocumentsParallelPartitions(ctx, ParallelRowScanOptions{Workers: 2}, func(partID, numParts int, next func() (BorrowedDocumentRecord, bool, error)) error {
		for {
			rec, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			partDocs = append(partDocs, bytes.Clone(rec.Document))
		}
	}); err != nil {
		t.Fatalf("%s ScanBorrowedDocumentsParallelPartitions: %v", label, err)
	}
	checkSet("ParallelPartitions", partDocs)

	partStopCount := 0
	if err := col.ScanBorrowedDocumentsParallelPartitions(ctx, ParallelRowScanOptions{Workers: 2}, func(partID, numParts int, next func() (BorrowedDocumentRecord, bool, error)) error {
		for {
			_, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			partStopCount++
			if partStopCount >= 3 {
				return ErrStopParallelPartitionScan
			}
		}
	}); err != nil {
		t.Fatalf("%s ScanBorrowedDocumentsParallelPartitions(stop): %v", label, err)
	}
	if partStopCount != 3 {
		t.Fatalf("%s ScanBorrowedDocumentsParallelPartitions(stop) count=%d want 3", label, partStopCount)
	}

	// 3. ScanBorrowedDocumentsParallel (4 workers).
	var parMu sync.Mutex
	var par [][]byte
	if err := col.ScanBorrowedDocumentsParallel(ctx, ParallelRowScanOptions{Workers: 4}, func(_ int, next func() (BorrowedDocumentRecord, bool, error)) error {
		var local [][]byte
		for {
			rec, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			local = append(local, bytes.Clone(rec.Document))
		}
		parMu.Lock()
		par = append(par, local...)
		parMu.Unlock()
		return nil
	}); err != nil {
		t.Fatalf("%s ScanBorrowedDocumentsParallel: %v", label, err)
	}
	checkSet("Parallel", par)

	// 4. ScanDocuments.
	recs, trunc, err := col.ScanDocuments(len(wantByTime) + 10)
	if err != nil || trunc {
		t.Fatalf("%s ScanDocuments: trunc=%v err=%v", label, trunc, err)
	}
	ownedDocs := make([][]byte, len(recs))
	for i, r := range recs {
		ownedDocs[i] = r.Document
	}
	checkSet("ScanDocuments", ownedDocs)

	// 5. ScanDocumentsByFilter on undeclared field path!
	filtered, _, err := col.ScanDocumentsByFilter(ctx, DocumentFilter{
		Predicates: []FieldPredicate{{Field: "commit.rev", Op: FilterOpEq, Value: FieldValue{Kind: FieldValueString, Str: "rev-000002"}}},
	}, 10, 0)
	if err != nil {
		t.Fatalf("%s ScanDocumentsByFilter(commit.rev): %v", label, err)
	}
	if len(filtered) != 1 {
		t.Fatalf("%s ScanDocumentsByFilter(commit.rev='rev-000002') got %d docs want 1", label, len(filtered))
	}

	// 6. Fail-closed primary-key operations must STILL return ErrPrimaryKeyIndexOmitted.
	if _, err := col.ScanBorrowedDocumentsAfterFunc([]byte("doc-000000"), 10, func(BorrowedDocumentRecord) (bool, error) { return true, nil }); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("%s ScanBorrowedDocumentsAfterFunc err=%v want ErrPrimaryKeyIndexOmitted", label, err)
	}
	if _, err := col.ScanBorrowedDocumentsRangeFunc(PrimaryKeyRangeScanOptions{HasStart: true, Start: []byte("a")}, 10, func(BorrowedDocumentRecord) (bool, error) { return true, nil }); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("%s bounded ScanBorrowedDocumentsRangeFunc err=%v want ErrPrimaryKeyIndexOmitted", label, err)
	}
	if err := col.ScanBorrowedDocumentsParallel(ctx, ParallelRowScanOptions{StartID: []byte("a")}, func(int, func() (BorrowedDocumentRecord, bool, error)) error { return nil }); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("%s bounded ScanBorrowedDocumentsParallel err=%v want ErrPrimaryKeyIndexOmitted", label, err)
	}
	view, err := col.OpenCollectionReadView()
	if err != nil {
		t.Fatalf("%s OpenCollectionReadView: %v", label, err)
	}
	defer func() { _ = view.Close() }()
	if _, _, _, err := view.GetIntoWithFormat([]byte("doc-000000"), nil); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
		t.Fatalf("%s GetIntoWithFormat err=%v want ErrPrimaryKeyIndexOmitted", label, err)
	}
}

func openGap1CTestDB(t testing.TB, dir string, initFormat bool) *backenddb.DB {
	t.Helper()
	if initFormat {
		if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
			RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
		}); err != nil {
			t.Fatalf("SaveFormatConfig: %v", err)
		}
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	return d
}

func TestOmitPKRetainedLocator_PreCompact_GlobalSort_Reclaim_Reopen(t *testing.T) {
	for _, forceDiskSpill := range []bool{false, true} {
		name := "InMemGlobalSort"
		if forceDiskSpill {
			name = "DiskSpillGlobalSort"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			openDB := func() (*backenddb.DB, *CollectionManager, *Collection) {
				d := openGap1CTestDB(t, dir, false)
				mgr := NewCollectionManager(d)
				col, err := mgr.OpenCollection("bluesky")
				if err != nil {
					_ = mgr.Close()
					_ = d.Close()
					t.Fatalf("OpenCollection: %v", err)
				}
				return d, mgr, col
			}

			d := openGap1CTestDB(t, dir, true)
			mgr := NewCollectionManager(d)
			_, err := mgr.CreateCollection(&CollectionMeta{
				Name: "bluesky",
				Options: CollectionOptions{
					Engine:         EngineColumn,
					DocumentFormat: DocumentFormatJSON,
					PrimaryLayout:  PrimaryLayoutColumnShredded,
					ColumnStore:    blueskyGap1CColumnStoreConfig(true, ColumnRetainedPayloadNonColumn),
				},
			})
			if err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("bluesky")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// Insert across 5 batches spanning multiple semantic-stream blocks (>2048 rows total).
			const totalRows = 2600
			ids, docs, wantByTime := makeBlueskyGap1CFixtureDocs(totalRows)
			for start := 0; start < totalRows; start += 520 {
				end := min(start+520, totalRows)
				if _, err := col.InsertBatch(ids[start:end], docs[start:end]); err != nil {
					t.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
				}
			}

			// 1. Verify BEFORE compaction (multi-part L0).
			verifyReconstructedDocsMatchExact(t, "pre-compact", col, wantByTime)

			// 2. Run GlobalSortMerge compaction + ReclaimSupersededColumnAssets.
			compactOpts := ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				GlobalSortMerge:      true,
				TargetMergedPartRows: 1000,
			}
			if forceDiskSpill {
				// Force external disk-spill frames + K-way merge to test spill chunk locator codec.
				compactOpts.GlobalSortMergeMemoryBudgetBytes = 64 << 10
			}
			ctx := context.Background()
			stats, err := col.ColumnStoreCompact(ctx, compactOpts)
			if err != nil {
				t.Fatalf("ColumnStoreCompact(GlobalSortMerge): %v", err)
			}
			if len(stats.SupersededRefs) > 0 {
				if _, err := col.ReclaimSupersededColumnAssets(ctx, stats.SupersededRefs); err != nil {
					t.Fatalf("ReclaimSupersededColumnAssets: %v", err)
				}
			}
			verifyReconstructedDocsMatchExact(t, "post-global-sort-reclaim", col, wantByTime)

			// 3. Also test insert-only merge (non-GlobalSortMerge) + Force compaction.
			extraIDs := [][]byte{[]byte("extra-1"), []byte("extra-2")}
			extraDocs := [][]byte{
				[]byte(`{"did":"did:plc:extra1","time_us":1799999999000001,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rev":"rev-extra-1","record":{"text":"after global sort"}}}`),
				[]byte(`{"did":"did:plc:extra2","time_us":1799999999000002,"kind":"identity","identity":{"handle":"extra2.bsky.social"}}`),
			}
			if _, err := col.InsertBatch(extraIDs, extraDocs); err != nil {
				t.Fatalf("InsertBatch(extra): %v", err)
			}
			wantByTime[1799999999000001] = decodeJSONObjectForEquivalence(t, extraDocs[0])
			wantByTime[1799999999000002] = decodeJSONObjectForEquivalence(t, extraDocs[1])

			if _, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{Force: true}); err != nil {
				t.Fatalf("ColumnStoreCompact(Force): %v", err)
			}
			verifyReconstructedDocsMatchExact(t, "post-force-compact", col, wantByTime)

			// 4. Checkpoint, Close, and Reopen!
			if err := d.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			if err := mgr.Close(); err != nil {
				t.Fatalf("mgr.Close: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("d.Close: %v", err)
			}

			d2, mgr2, col2 := openDB()
			defer func() {
				_ = mgr2.Close()
				_ = d2.Close()
			}()
			verifyReconstructedDocsMatchExact(t, "post-reopen", col2, wantByTime)
		})
	}
}

func TestOmitPKRetainedLocator_NativeCOWBeforeAndAfterCheckpoint(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	database, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	backend, err := database.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()

	_, err = mgr.CreateCollection(&CollectionMeta{
		Name: "native_bluesky",
		Options: CollectionOptions{
			PrimaryLayout: PrimaryLayoutColumnShredded,
			ColumnStore: &ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     true,
				RetainedPayload:         ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
				Columns: []ColumnStoreColumn{
					{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "did", Path: "did", ValueType: ColumnStoreValueString, Owner: TypedStorageOwnerColumnPart, Dictionary: true},
					{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("native_bluesky")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	ids, docs, wantByTime := makeBlueskyGap1CFixtureDocs(12)
	if _, err := col.InsertBatch(ids[:6], docs[:6]); err != nil {
		t.Fatalf("InsertBatch(1): %v", err)
	}
	if _, err := col.InsertBatch(ids[6:], docs[6:]); err != nil {
		t.Fatalf("InsertBatch(2): %v", err)
	}

	// Before checkpoint (unmaterialized in-memory deltas).
	verifyReconstructedDocsMatchExact(t, "native-pre-checkpoint", col, wantByTime)

	// After checkpoint (persisted .tca parts + semantic-stream-v1 blocks).
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	verifyReconstructedDocsMatchExact(t, "native-post-checkpoint", col, wantByTime)

	// Verify caller cancellation in native parallel scan returns context.Canceled (never clean EOF).
	cancelCtx, cancel := context.WithCancel(context.Background())
	err = col.ScanBorrowedDocumentsParallel(cancelCtx, ParallelRowScanOptions{Workers: 2}, func(_ int, next func() (BorrowedDocumentRecord, bool, error)) error {
		_, ok, err := next()
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("unexpected immediate EOF")
		}
		cancel()
		for {
			_, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
		}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("native parallel scan cancel err=%v want context.Canceled", err)
	}
}

func TestOmitPKRetainedLocator_RLSEnforcementAndByteBoundedCache(t *testing.T) {
	d := openGap1CTestDB(t, t.TempDir(), true)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	_, err := mgr.CreateCollection(&CollectionMeta{
		Name: "rls_bluesky",
		Options: CollectionOptions{
			Engine:         EngineColumn,
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore:    blueskyGap1CColumnStoreConfig(true, ColumnRetainedPayloadNonColumn),
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("rls_bluesky")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	col.SetRLSPolicy(RLSPolicy{Enabled: true, TenantField: "did"})

	adminCtx := WithPrincipal(context.Background(), Principal{SubjectID: "sys", AllowBypass: true})
	tenantACtx := WithPrincipal(context.Background(), Principal{TenantID: "did:plc:tenantA", SubjectID: "alice"})
	tenantBCtx := WithPrincipal(context.Background(), Principal{TenantID: "did:plc:tenantB", SubjectID: "bob"})

	docs := [][]byte{
		[]byte(`{"did":"did:plc:tenantA","time_us":1,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rev":"a1"}}`),
		[]byte(`{"did":"did:plc:tenantB","time_us":2,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rev":"b1"}}`),
		[]byte(`{"did":"did:plc:tenantA","time_us":3,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rev":"a2"}}`),
		[]byte(`{"did":"did:plc:tenantB","time_us":4,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rev":"b2"}}`),
		[]byte(`{"did":"did:plc:tenantA","time_us":5,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rev":"a3"}}`),
	}
	ids := [][]byte{[]byte("r1"), []byte("r2"), []byte("r3"), []byte("r4"), []byte("r5")}
	if _, err := col.InsertBatchContext(adminCtx, ids, docs); err != nil {
		t.Fatalf("InsertBatchContext: %v", err)
	}

	// Non-bypass ScanDocumentsAfterFuncContext must resolve captured RLS policy and filter strictly to tenantA.
	var gotA []string
	trunc, err := col.ScanDocumentsAfterFuncContext(tenantACtx, nil, 10, func(rec DocumentRecord) (bool, error) {
		obj := decodeJSONObjectForEquivalence(t, rec.Document)
		if obj["did"] != "did:plc:tenantA" {
			return false, fmt.Errorf("RLS leak: tenantA saw did=%v", obj["did"])
		}
		gotA = append(gotA, string(rec.ID))
		return true, nil
	})
	if err != nil || trunc || len(gotA) != 3 {
		t.Fatalf("ScanDocumentsAfterFuncContext(tenantA): len=%d trunc=%v err=%v want 3, false, nil", len(gotA), trunc, err)
	}

	// Limit=2 on tenantA must return 2 tenantA docs with truncated=true (tenantB rows must not consume limit).
	var gotALim int
	trunc, err = col.ScanDocumentsAfterFuncContext(tenantACtx, nil, 2, func(rec DocumentRecord) (bool, error) {
		gotALim++
		return true, nil
	})
	if err != nil || !trunc || gotALim != 2 {
		t.Fatalf("ScanDocumentsAfterFuncContext(tenantA, limit=2): count=%d trunc=%v err=%v want 2, true, nil", gotALim, trunc, err)
	}

	// Missing principal must fail closed with ErrRLSMissingPrincipal.
	if _, err := col.ScanDocumentsAfterFuncContext(context.Background(), nil, 10, func(DocumentRecord) (bool, error) { return true, nil }); !errors.Is(err, ErrRLSMissingPrincipal) {
		t.Fatalf("ScanDocumentsAfterFuncContext(no principal) err=%v want ErrRLSMissingPrincipal", err)
	}

	// TenantB via ScanBorrowedDocumentsParallelPartitions must only see 2 tenantB docs.
	var gotB int
	if err := col.ScanBorrowedDocumentsParallelPartitions(tenantBCtx, ParallelRowScanOptions{Workers: 2}, func(_, _ int, next func() (BorrowedDocumentRecord, bool, error)) error {
		for {
			rec, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			obj := decodeJSONObjectForEquivalence(t, rec.Document)
			if obj["did"] != "did:plc:tenantB" {
				return fmt.Errorf("RLS leak: tenantB saw did=%v", obj["did"])
			}
			gotB++
		}
	}); err != nil {
		t.Fatalf("ScanBorrowedDocumentsParallelPartitions(tenantB): %v", err)
	}
	if gotB != 2 {
		t.Fatalf("tenantB parallel partition scan count=%d want 2", gotB)
	}

	// Verify byte-bounded block cache evicts and skips oversized blocks cleanly.
	snap := d.AcquireSnapshot()
	defer func() { _ = snap.Close() }()
	cat, err := col.catalogForSnapshotWithAccess(snap, false, true, true)
	if err != nil || cat == nil {
		t.Fatalf("catalogForSnapshotWithAccess: %v", err)
	}
	tinyCache := newSemanticStreamRetainedBlockReaderWithBudget(snap, cat, 8, 16)
	defer tinyCache.close()
	loc1, _ := packSemanticStreamV2Locator(1, 0)
	if _, err := tinyCache.decodeRowObject(loc1); err != nil {
		t.Fatalf("tinyCache.decodeRowObject: %v", err)
	}
	if tinyCache.cachedBytes > tinyCache.maxBytes {
		t.Fatalf("tinyCache exceeded byte budget: cached=%d max=%d", tinyCache.cachedBytes, tinyCache.maxBytes)
	}
}

func inspectActiveTypedColumnNamesAndLocatorBytes(t *testing.T, d *backenddb.DB, col *Collection) (colNames []string, totalRows int, locatorBytes int64) {
	t.Helper()
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()
	catalog, err := col.catalogForSnapshot(snap)
	if err != nil || catalog == nil {
		t.Fatalf("catalogForSnapshot: %v", err)
	}
	cfg := *catalog.meta.Options.ColumnStore
	manifestRoot := catalog.rootID(collectionColumnManifestRootName(catalog.meta.Name))
	records, err := loadColumnManifestRecordsFromRoot(snap, manifestRoot)
	if err != nil {
		t.Fatalf("loadColumnManifestRecordsFromRoot: %v", err)
	}
	rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(d.ColumnAssetRootDir(), cfg.AssetManager.Namespace, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("newColumnPhysicalAssetReadCacheWithIntegrity: %v", err)
	}
	defer func() { _ = rc.close() }()

	nameSet := make(map[string]struct{})
	for _, rec := range records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		partRec, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			t.Fatalf("decodeColumnManifestPartRecord: %v", err)
		}
		if partRec.AssetRef.Kind != ColumnAssetKindTCS1TypedColumnPart || partRec.AssetRef.PartID != typedColumnPartAssetPartID {
			continue
		}
		raw, err := rc.read(partRec.AssetRef, nil)
		if err != nil {
			t.Fatalf("read typed_column_part: %v", err)
		}
		img, err := typedcolumn.ParseColumnPartImage(raw)
		if err != nil {
			t.Fatalf("ParseColumnPartImage: %v", err)
		}
		cp, err := typedcolumn.ColumnPartFromImageWithOptions(img, typedcolumn.ColumnPartImageReadOptions{})
		if err != nil {
			t.Fatalf("ColumnPartFromImageWithOptions: %v", err)
		}
		totalRows += cp.Descriptor.RowCount
		for name := range cp.Columns {
			nameSet[name] = struct{}{}
		}
		for _, sec := range img.Sections {
			if sec.Kind == typedcolumn.ColumnPartImageSectionColumnData && sec.Column == typedColumnAdapterRetainedLocatorColumn {
				locatorBytes += int64(sec.Length)
			}
		}
	}
	colNames = make([]string, 0, len(nameSet))
	for name := range nameSet {
		colNames = append(colNames, name)
	}
	sort.Strings(colNames)
	return colNames, totalRows, locatorBytes
}

func TestOmitPKRetainedLocator_ZeroOverheadWhenInactive(t *testing.T) {
	cases := []struct {
		name     string
		omitPK   bool
		retained ColumnRetainedPayloadPolicy
	}{
		{name: "OmitPK_RetainedNone", omitPK: true, retained: ColumnRetainedPayloadNone},
		{name: "WithPK_RetainedNonColumn", omitPK: false, retained: ColumnRetainedPayloadNonColumn},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := openGap1CTestDB(t, t.TempDir(), true)
			defer func() { _ = d.Close() }()
			mgr := NewCollectionManager(d)
			defer func() { _ = mgr.Close() }()

			var err error
			_, err = mgr.CreateCollection(&CollectionMeta{
				Name: "t",
				Options: CollectionOptions{
					Engine:         EngineColumn,
					DocumentFormat: DocumentFormatJSON,
					PrimaryLayout:  PrimaryLayoutColumnShredded,
					ColumnStore:    blueskyGap1CColumnStoreConfig(tc.omitPK, tc.retained),
				},
			})
			if err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection("t")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			ids, docs, _ := makeBlueskyGap1CFixtureDocs(100)
			if _, err := col.InsertBatch(ids[:50], docs[:50]); err != nil {
				t.Fatalf("InsertBatch(1): %v", err)
			}
			if _, err := col.InsertBatch(ids[50:], docs[50:]); err != nil {
				t.Fatalf("InsertBatch(2): %v", err)
			}

			names, rows, locBytes := inspectActiveTypedColumnNamesAndLocatorBytes(t, d, col)
			if rows != 100 || locBytes != 0 {
				t.Fatalf("pre-compact rows=%d locBytes=%d want 100, 0 (cols=%v)", rows, locBytes, names)
			}
			for _, name := range names {
				if name == typedColumnAdapterRetainedLocatorColumn {
					t.Fatalf("unexpected %q column when omitPK=%v retained=%q", typedColumnAdapterRetainedLocatorColumn, tc.omitPK, tc.retained)
				}
			}

			if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
				MergeInsertOnlyParts: true,
				GlobalSortMerge:      true,
			}); err != nil {
				t.Fatalf("ColumnStoreCompact: %v", err)
			}
			names, rows, locBytes = inspectActiveTypedColumnNamesAndLocatorBytes(t, d, col)
			if rows != 100 || locBytes != 0 {
				t.Fatalf("post-compact rows=%d locBytes=%d want 100, 0 (cols=%v)", rows, locBytes, names)
			}
			for _, name := range names {
				if name == typedColumnAdapterRetainedLocatorColumn {
					t.Fatalf("unexpected %q column post-compact when omitPK=%v retained=%q", typedColumnAdapterRetainedLocatorColumn, tc.omitPK, tc.retained)
				}
			}

			if tc.omitPK && tc.retained == ColumnRetainedPayloadNone {
				if _, err := col.ScanBorrowedDocumentsFunc(10, func(BorrowedDocumentRecord) (bool, error) { return true, nil }); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
					t.Fatalf("ScanBorrowedDocumentsFunc err=%v want ErrPrimaryKeyIndexOmitted", err)
				}
				if err := col.ScanBorrowedDocumentsParallel(context.Background(), ParallelRowScanOptions{}, func(int, func() (BorrowedDocumentRecord, bool, error)) error { return nil }); !errors.Is(err, ErrPrimaryKeyIndexOmitted) {
					t.Fatalf("ScanBorrowedDocumentsParallel err=%v want ErrPrimaryKeyIndexOmitted", err)
				}
			}
		})
	}
}

func TestOmitPKRetainedLocator_ByteOverhead100KBluesky(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 100K-row overhead measurement in -short mode")
	}
	d := openGap1CTestDB(t, t.TempDir(), true)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	_, err := mgr.CreateCollection(&CollectionMeta{
		Name: "bluesky_100k",
		Options: CollectionOptions{
			Engine:         EngineColumn,
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore:    blueskyGap1CColumnStoreConfig(true, ColumnRetainedPayloadNonColumn),
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bluesky_100k")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const totalRows = 100000
	const batchRows = 10000
	ids, docs, _ := makeBlueskyGap1CFixtureDocs(totalRows)
	for start := 0; start < totalRows; start += batchRows {
		end := min(start+batchRows, totalRows)
		if _, err := col.InsertBatch(ids[start:end], docs[start:end]); err != nil {
			t.Fatalf("InsertBatch[%d:%d]: %v", start, end, err)
		}
	}

	_, l0Rows, l0LocBytes := inspectActiveTypedColumnNamesAndLocatorBytes(t, d, col)
	if l0Rows != totalRows || l0LocBytes <= 0 {
		t.Fatalf("L0 rows=%d locBytes=%d", l0Rows, l0LocBytes)
	}
	t.Logf("100K Bluesky L0 __treedb_retained_locator: %d bytes (%.3f B/row)", l0LocBytes, float64(l0LocBytes)/float64(l0Rows))

	stats, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		GlobalSortMerge:      true,
		TargetMergedPartRows: totalRows,
	})
	if err != nil {
		t.Fatalf("ColumnStoreCompact(GlobalSortMerge): %v", err)
	}
	if len(stats.SupersededRefs) > 0 {
		if _, err := col.ReclaimSupersededColumnAssets(context.Background(), stats.SupersededRefs); err != nil {
			t.Fatalf("ReclaimSupersededColumnAssets: %v", err)
		}
	}
	_, l1Rows, l1LocBytes := inspectActiveTypedColumnNamesAndLocatorBytes(t, d, col)
	if l1Rows != totalRows || l1LocBytes <= 0 {
		t.Fatalf("L1 rows=%d locBytes=%d", l1Rows, l1LocBytes)
	}
	t.Logf("100K Bluesky L1 (GlobalSortMerge) __treedb_retained_locator: %d bytes (%.3f B/row)", l1LocBytes, float64(l1LocBytes)/float64(l1Rows))

	// Sanity check reconstructed sample rows after 100K GlobalSortMerge.
	var checked int
	if _, err := col.ScanBorrowedDocumentsFunc(20, func(rec BorrowedDocumentRecord) (bool, error) {
		if !json.Valid(rec.Document) {
			return false, fmt.Errorf("invalid reconstructed JSON: %q", string(rec.Document))
		}
		checked++
		return true, nil
	}); err != nil {
		t.Fatalf("ScanBorrowedDocumentsFunc(20): %v", err)
	}
	if checked != 20 {
		t.Fatalf("checked=%d want 20", checked)
	}
}

func TestOmitPKRetainedLocator_FailClosedCorruptSpillAndMissingBlock(t *testing.T) {
	// 1. Corrupt trailing spill tag fails closed.
	bucket := newCompactSortBucket([]ColumnStoreColumn{
		{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}, 2)
	bucket.idArena = append(bucket.idArena, 'a', 'b')
	bucket.idOffsets = append(bucket.idOffsets, 1, 2)
	bucket.cols[0].i64 = append(bucket.cols[0].i64, 10, 20)
	loc0, _ := packSemanticStreamV2Locator(1, 0)
	loc1, _ := packSemanticStreamV2Locator(1, 1)
	bucket.retainedLocators = append(bucket.retainedLocators, loc0, loc1)
	bucket.rows = 2

	encoded := encodeCompactBucketSpillChunk(nil, bucket, []uint32{0, 1}, nil)
	// Round-trip valid spill chunk.
	dst := newCompactSortBucket(bucket.colsSpec(), 2)
	if err := decodeGlobalSortSpillChunkIntoBucket(encoded, dst, nil); err != nil {
		t.Fatalf("decodeGlobalSortSpillChunkIntoBucket(valid): %v", err)
	}
	if len(dst.retainedLocators) != 2 || dst.retainedLocators[0] != loc0 || dst.retainedLocators[1] != loc1 {
		t.Fatalf("decoded retainedLocators=%v want [%d %d]", dst.retainedLocators, loc0, loc1)
	}

	// Corrupt tag byte -> fail closed.
	badTag := bytes.Clone(encoded)
	badTag[len(badTag)-1-2*8] ^= 0xff
	dstBad := newCompactSortBucket(bucket.colsSpec(), 2)
	if err := decodeGlobalSortSpillChunkIntoBucket(badTag, dstBad, nil); err == nil {
		t.Fatal("expected fail-closed error for corrupt spill locator tag")
	}

	// Truncated locator payload -> fail closed.
	truncated := bytes.Clone(encoded[:len(encoded)-4])
	dstTrunc := newCompactSortBucket(bucket.colsSpec(), 2)
	if err := decodeGlobalSortSpillChunkIntoBucket(truncated, dstTrunc, nil); err == nil {
		t.Fatal("expected fail-closed error for truncated spill locator payload")
	}

	// 2. Missing semantic-stream block in snapshot fails closed.
	d := openGap1CTestDB(t, t.TempDir(), true)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	_, err := mgr.CreateCollection(&CollectionMeta{
		Name: "missing_blk",
		Options: CollectionOptions{
			Engine:         EngineColumn,
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore:    blueskyGap1CColumnStoreConfig(true, ColumnRetainedPayloadNonColumn),
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("missing_blk")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	ids, docs, _ := makeBlueskyGap1CFixtureDocs(4)
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	snap := d.AcquireSnapshot()
	defer func() { _ = snap.Close() }()
	cat, err := col.catalogForSnapshot(snap)
	if err != nil || cat == nil {
		t.Fatalf("catalogForSnapshot: %v", err)
	}
	reader := newSemanticStreamRetainedBlockReader(snap, cat, 4)
	defer reader.close()
	bogusLoc, err := packSemanticStreamV2Locator(999999, 0)
	if err != nil {
		t.Fatalf("packSemanticStreamV2Locator: %v", err)
	}
	if _, err := reader.decodeRowObject(bogusLoc); err == nil {
		t.Fatal("expected fail-closed error when semantic-stream block is missing")
	}
}

func (b *compactSortBucket) colsSpec() []ColumnStoreColumn {
	specs := make([]ColumnStoreColumn, len(b.cols))
	for i := range b.cols {
		specs[i] = b.cols[i].spec
	}
	return specs
}

func TestOmitPKRetainedLocator_NativeBlockReaderAdmissionAndCompactionAccounting(t *testing.T) {
	// 1. Verify GlobalSortMerge part-buffer byte estimator accounts for both
	// retainedLocators and scanDst[typedColumnAdapterRetainedLocatorColumn].
	const n = 128000
	partBuf := &globalSortTypedPartBuffer{
		retainedLocators: make([]uint64, 0, n),
		scanDst: map[string][]int64{
			typedColumnAdapterRetainedLocatorColumn: make([]int64, 0, n),
		},
	}
	if got, want := estimateGlobalSortTypedPartBufferBytes(partBuf), int64(2*n*8); got != want {
		t.Fatalf("estimateGlobalSortTypedPartBufferBytes=%d want %d", got, want)
	}

	// 2. Verify native semanticStreamRetainedBlockReader admits decoded block
	// memory before decompression, holds leases across cache residency,
	// releases leases on eviction and close, and fails closed on ErrCOWCapacity.
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 1 << 30
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	database, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = database.Close() }()
	d, err := database.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	_, err = mgr.CreateCollection(&CollectionMeta{
		Name: "native_admit",
		Options: CollectionOptions{
			Engine:         EngineColumn,
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore:    blueskyGap1CColumnStoreConfig(true, ColumnRetainedPayloadNonColumn),
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("native_admit")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	ids, docs, _ := makeBlueskyGap1CFixtureDocs(6)
	// Insert two separate batches and flush after each so two distinct
	// semantic-stream blocks (1 and 2) are materialized in the native domain.
	if _, err := col.InsertBatch(ids[:3], docs[:3]); err != nil {
		t.Fatalf("InsertBatch(1): %v", err)
	}
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(1): %v", err)
	}
	if _, err := col.InsertBatch(ids[3:], docs[3:]); err != nil {
		t.Fatalf("InsertBatch(2): %v", err)
	}
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(2): %v", err)
	}

	read, err := col.nativeJSON.captureWithPrivateLeaseAndRLS(col.name, col.privateStagingLease, true)
	if err != nil {
		t.Fatalf("captureWithPrivateLeaseAndRLS: %v", err)
	}
	defer func() { _ = read.Close() }()

	isoBudget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
	if err != nil {
		t.Fatalf("NewCOWBudget: %v", err)
	}
	defer isoBudget.Close()

	countingAlloc := &w10_1_countingAllAllocator{budget: isoBudget}
	origCapture := read.capture
	read.capture = &w10_1_wrappedCapture{NativeSemanticCapture: origCapture, alloc: countingAlloc}
	defer func() { read.capture = origCapture }()

	if _, err := read.physicalScratch(); err != nil {
		t.Fatalf("physicalScratch: %v", err)
	}
	baseStats := isoBudget.Stats()

	reader, err := newNativeSemanticStreamRetainedBlockReader(read, 1)
	if err != nil {
		t.Fatalf("newNativeSemanticStreamRetainedBlockReader: %v", err)
	}

	loc1, err := packSemanticStreamV2Locator(1, 0)
	if err != nil {
		t.Fatalf("pack(1,0): %v", err)
	}
	loc2, err := packSemanticStreamV2Locator(2, 0)
	if err != nil {
		t.Fatalf("pack(2,0): %v", err)
	}

	if _, err := reader.decodeRowObject(loc1); err != nil {
		t.Fatalf("decodeRowObject(block 1): %v", err)
	}
	if countingAlloc.admitCalls.Load() == 0 {
		t.Fatal("expected native allocator admission during block 1 decode")
	}
	stAfterBlock1 := isoBudget.Stats()
	if stAfterBlock1.ExternalLeases-baseStats.ExternalLeases != 1 || stAfterBlock1.ExternalBytes <= baseStats.ExternalBytes {
		t.Fatalf("expected +1 retained cache lease after block 1, base=%+v after=%+v", baseStats, stAfterBlock1)
	}

	// Block 2 must evict block 1 (maxBlocks=1) and release its lease before/after caching block 2.
	if _, err := reader.decodeRowObject(loc2); err != nil {
		t.Fatalf("decodeRowObject(block 2): %v", err)
	}
	stAfterBlock2 := isoBudget.Stats()
	if stAfterBlock2.ExternalLeases-baseStats.ExternalLeases != 1 || stAfterBlock2.ExternalBytes <= baseStats.ExternalBytes {
		t.Fatalf("expected +1 retained cache lease after evicting block 1 for block 2, base=%+v after=%+v", baseStats, stAfterBlock2)
	}

	// Fail closed when native admission fails on next cache miss (block 1 was evicted).
	countingAlloc.failNextAdmit.Store(true)
	if _, err := reader.decodeRowObject(loc1); !errors.Is(err, memtable.ErrCOWCapacity) {
		t.Fatalf("decodeRowObject(block 1, injected ErrCOWCapacity) err=%v want ErrCOWCapacity", err)
	}

	// Closing reader must release every remaining cached lease cleanly.
	reader.close()
	stAfterClose := isoBudget.Stats()
	if stAfterClose.ExternalLeases != baseStats.ExternalLeases || stAfterClose.ExternalBytes != baseStats.ExternalBytes {
		t.Fatalf("expected cache leases released on reader.close(), base=%+v after=%+v", baseStats, stAfterClose)
	}
	if err := read.Close(); err != nil {
		t.Fatalf("read.Close: %v", err)
	}
	read.capture = origCapture
	w10_1_assertBudgetZero(t, "after reader.close and read.Close", isoBudget)
}

func TestOmitPKRetainedLocator_ParallelWorkerErrorPreserved(t *testing.T) {
	d := openGap1CTestDB(t, t.TempDir(), true)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	_, err := mgr.CreateCollection(&CollectionMeta{
		Name: "par_err_preserve",
		Options: CollectionOptions{
			Engine:         EngineColumn,
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore:    blueskyGap1CColumnStoreConfig(true, ColumnRetainedPayloadNonColumn),
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("par_err_preserve")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	ids, docs, _ := makeBlueskyGap1CFixtureDocs(64)
	for start := 0; start < len(ids); start += 16 {
		if _, err := col.InsertBatch(ids[start:start+16], docs[start:start+16]); err != nil {
			t.Fatalf("InsertBatch[%d]: %v", start, err)
		}
	}

	wantErr := errors.New("injected parallel worker failure")
	gotErr := col.ScanBorrowedDocumentsParallel(context.Background(), ParallelRowScanOptions{Workers: 4}, func(workerID int, next func() (BorrowedDocumentRecord, bool, error)) error {
		if workerID == 0 {
			return wantErr
		}
		for {
			_, ok, err := next()
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
		}
	})
	if !errors.Is(gotErr, wantErr) {
		t.Fatalf("ScanBorrowedDocumentsParallel err=%v want %v", gotErr, wantErr)
	}
}

func TestOmitPKRetainedLocator_FailClosedWhenCapturedCutRequiresRLS(t *testing.T) {
	runCase := func(t *testing.T, native bool) {
		var (
			d       *backenddb.DB
			closeFn func()
		)
		if native {
			opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
			opts.MemtableMode = "cow_btree"
			opts.FlushThreshold = 1 << 30
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			database, err := treedb.Open(opts)
			if err != nil {
				t.Fatalf("treedb.Open: %v", err)
			}
			backend, err := database.NativeSemanticBackend()
			if err != nil {
				_ = database.Close()
				t.Fatalf("NativeSemanticBackend: %v", err)
			}
			d = backend
			closeFn = func() { _ = database.Close() }
		} else {
			d = openGap1CTestDB(t, t.TempDir(), true)
			closeFn = func() { _ = d.Close() }
		}
		defer closeFn()

		mgr := NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		mgr.SetCollectionRLSPolicy("rls_captured_cut", RLSPolicy{
			Enabled:     true,
			TenantField: "did",
		})
		_, err := mgr.CreateCollection(&CollectionMeta{
			Name:        "rls_captured_cut",
			RequiresRLS: true,
			Options: CollectionOptions{
				Engine:         EngineColumn,
				DocumentFormat: DocumentFormatJSON,
				PrimaryLayout:  PrimaryLayoutColumnShredded,
				ColumnStore:    blueskyGap1CColumnStoreConfig(true, ColumnRetainedPayloadNonColumn),
			},
		})
		if err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("rls_captured_cut")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}

		ids, docs, _ := makeBlueskyGap1CFixtureDocs(4)
		bypassCtx := WithPrincipal(context.Background(), Principal{AllowBypass: true})
		if _, err := col.InsertBatchContext(bypassCtx, ids, docs); err != nil {
			t.Fatalf("InsertBatchContext: %v", err)
		}

		// Simulate a stale handle whose pre-capture c.RLSEnabled() check sees
		// RequiresRLS == false even though the pinned snapshot / native cut has
		// RequiresRLS == true (TOCTOU window between public check and capture).
		mgr.SetCollectionRLSPolicy("rls_captured_cut", RLSPolicy{Enabled: false})
		staleMeta := col.currentMeta()
		staleMeta.RequiresRLS = false
		col.setMeta(staleMeta)
		if col.RLSEnabled() {
			t.Fatal("expected stale handle RLSEnabled() == false for TOCTOU test setup")
		}

		noPrincipalCtx := context.Background()
		if _, err := col.ScanBorrowedDocumentsRangeFuncContext(noPrincipalCtx, PrimaryKeyRangeScanOptions{}, 10, func(BorrowedDocumentRecord) (bool, error) {
			t.Fatal("unexpected callback invocation on RequiresRLS collection without principal")
			return true, nil
		}); !errors.Is(err, ErrRLSMissingPrincipal) {
			t.Fatalf("ScanBorrowedDocumentsRangeFuncContext err=%v want ErrRLSMissingPrincipal", err)
		}

		if err := col.ScanBorrowedDocumentsParallel(noPrincipalCtx, ParallelRowScanOptions{Workers: 2}, func(_ int, next func() (BorrowedDocumentRecord, bool, error)) error {
			for {
				_, ok, err := next()
				if err != nil {
					return err
				}
				if !ok {
					return nil
				}
				t.Fatal("unexpected parallel callback row on RequiresRLS collection without principal")
			}
		}); !errors.Is(err, ErrRLSMissingPrincipal) {
			t.Fatalf("ScanBorrowedDocumentsParallel err=%v want ErrRLSMissingPrincipal", err)
		}

		if err := col.ScanBorrowedDocumentsParallelPartitions(noPrincipalCtx, ParallelRowScanOptions{Workers: 2}, func(_, _ int, next func() (BorrowedDocumentRecord, bool, error)) error {
			for {
				_, ok, err := next()
				if err != nil {
					return err
				}
				if !ok {
					return nil
				}
				t.Fatal("unexpected partition callback row on RequiresRLS collection without principal")
			}
		}); !errors.Is(err, ErrRLSMissingPrincipal) {
			t.Fatalf("ScanBorrowedDocumentsParallelPartitions err=%v want ErrRLSMissingPrincipal", err)
		}
		if _, _, err := col.ScanDocumentsByFilter(noPrincipalCtx, DocumentFilter{}, 10, 100); !errors.Is(err, ErrRLSMissingPrincipal) {
			t.Fatalf("ScanDocumentsByFilter err=%v want ErrRLSMissingPrincipal", err)
		}

		// Re-enable policy and verify ScanBorrowedDocumentsRangeFuncContext
		// applies maxDocuments + truncated strictly after RLS filtering:
		// fixture rows have did:plc:user00000, user00001, user00002, user00003.
		mgr.SetCollectionRLSPolicy("rls_captured_cut", RLSPolicy{
			Enabled:     true,
			TenantField: "did",
		})
		lateTenantCtx := WithPrincipal(context.Background(), Principal{TenantID: "did:plc:user00003"})
		var gotDocs int
		trunc, err := col.ScanBorrowedDocumentsRangeFuncContext(lateTenantCtx, PrimaryKeyRangeScanOptions{}, 1, func(rec BorrowedDocumentRecord) (bool, error) {
			if !bytes.Contains(rec.Document, []byte("did:plc:user00003")) {
				t.Fatalf("unexpected unauthorized doc: %s", string(rec.Document))
			}
			gotDocs++
			return true, nil
		})
		if err != nil {
			t.Fatalf("ScanBorrowedDocumentsRangeFuncContext(lateTenant): %v", err)
		}
		if gotDocs != 1 || trunc {
			t.Fatalf("ScanBorrowedDocumentsRangeFuncContext(lateTenant): gotDocs=%d trunc=%v want 1, false", gotDocs, trunc)
		}
	}

	t.Run("Snapshot", func(t *testing.T) { runCase(t, false) })
	t.Run("NativeCOW", func(t *testing.T) { runCase(t, true) })
}

func BenchmarkOmitPKRetainedLocator_ScanLimit10(b *testing.B) {
	d := openGap1CTestDB(b, b.TempDir(), true)
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()
	_, err := mgr.CreateCollection(&CollectionMeta{
		Name: "bluesky_bench",
		Options: CollectionOptions{
			Engine:         EngineColumn,
			DocumentFormat: DocumentFormatJSON,
			PrimaryLayout:  PrimaryLayoutColumnShredded,
			ColumnStore:    blueskyGap1CColumnStoreConfig(true, ColumnRetainedPayloadNonColumn),
		},
	})
	if err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bluesky_bench")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	const totalRows = 10000
	ids, docs, _ := makeBlueskyGap1CFixtureDocs(totalRows)
	if _, err := col.InsertBatch(ids, docs); err != nil {
		b.Fatalf("InsertBatch: %v", err)
	}
	if _, err := col.ColumnStoreCompact(context.Background(), ColumnStoreCompactOptions{
		MergeInsertOnlyParts: true,
		GlobalSortMerge:      true,
		TargetMergedPartRows: totalRows,
	}); err != nil {
		b.Fatalf("ColumnStoreCompact: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		count := 0
		_, err := col.ScanBorrowedDocumentsFunc(10, func(rec BorrowedDocumentRecord) (bool, error) {
			count++
			return true, nil
		})
		if err != nil || count != 10 {
			b.Fatalf("ScanBorrowedDocumentsFunc(10): count=%d err=%v", count, err)
		}
	}
}
