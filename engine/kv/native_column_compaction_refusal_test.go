package kv

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
)

func TestNativeColumnStoreCompactUnsupportedPreservesFrontier(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	database, err := Open(indexedSliceOptions(ProfileCommandWALDurable, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	handle, err := database.NativeSemanticBackend()
	if err != nil {
		_ = database.Close()
		t.Fatal(err)
	}
	manager := collections.NewCollectionManager(handle)
	cache, pins := database.cached, handle.ValueLogIdentityPinRegistry()
	t.Cleanup(func() {
		if err := manager.Close(); err != nil {
			t.Error(err)
		}
		if err := database.Close(); err != nil {
			t.Error(err)
		}
		requirePublicCOWFinalZero(t, cache)
		if s := pins.Stats(); s.ActivePins != 0 || s.ActiveIdentities != 0 || s.ActiveStableNamespaceLinks != 0 || pins.CleanupError() != nil {
			t.Fatalf("closed compaction refusal resources=%+v", s)
		}
	})
	if _, err := manager.CreateCollection(&collections.CollectionMeta{Name: "plain"}); err != nil {
		t.Fatal(err)
	}
	col, err := manager.OpenCollection("plain")
	if err != nil {
		t.Fatal(err)
	}
	want := []byte(`{"value":"pending"}`)
	if _, err := col.InsertBatch([][]byte{[]byte("a")}, [][]byte{want}); err != nil {
		t.Fatal(err)
	}
	before := cache.Stats()
	next := handle.CommandWALNextLSN()
	if _, err := col.ColumnStoreCompact(context.Background(), collections.ColumnStoreCompactOptions{}); !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
		t.Fatalf("unsupported compaction error=%v", err)
	}
	after := cache.Stats()
	for _, key := range []string{"treedb.cache.checkpoint.runs", "treedb.cache.cow.rollovers_total", "treedb.cache.cow.frozen_roots", "treedb.cache.cow.txn.logical_seq"} {
		if before[key] == "" || before[key] != after[key] {
			t.Fatalf("unsupported compaction changed %s: %q -> %q", key, before[key], after[key])
		}
	}
	if got := handle.CommandWALNextLSN(); got != next {
		t.Fatalf("unsupported compaction advanced command LSN: %d -> %d", next, got)
	}
	if got, err := col.Get([]byte("a")); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("pending document=%s want=%s: %v", got, want, err)
	}
}

func TestNativeColumnStoreCompactRejectsOmitPrimaryKeyIndexPreservesData(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	dir := t.TempDir()
	opts := indexedSliceOptions(ProfileCommandWALDurable, dir)
	database, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := database.NativeSemanticBackend()
	if err != nil {
		_ = database.Close()
		t.Fatal(err)
	}
	manager := collections.NewCollectionManager(handle)
	t.Cleanup(func() {
		if manager != nil {
			if err := manager.Close(); err != nil {
				t.Error(err)
			}
		}
		if database != nil {
			if err := database.Close(); err != nil {
				t.Error(err)
			}
		}
	})

	meta := &collections.CollectionMeta{
		Name: "events",
		Options: collections.CollectionOptions{
			PrimaryLayout: collections.PrimaryLayoutColumnShredded,
			ColumnStore: &collections.ColumnStoreConfig{
				Enabled:                 true,
				OmitPrimaryKeyIndex:     true,
				RetainedPayload:         collections.ColumnRetainedPayloadNonColumn,
				RetainedPayloadEncoding: collections.ColumnRetainedPayloadEncodingSemanticStreamV1,
				Columns: []collections.ColumnStoreColumn{
					{
						Name:      "tag",
						Path:      "tag",
						ValueType: collections.ColumnStoreValueString,
						Owner:     collections.TypedStorageOwnerColumnPart,
					},
				},
			},
		},
	}
	if _, err := manager.CreateCollection(meta); err != nil {
		t.Fatalf("native typed Create(OmitPrimaryKeyIndex): %v", err)
	}
	col, err := manager.OpenCollection("events")
	if err != nil {
		t.Fatal(err)
	}

	type testRow struct {
		id  string
		tag string
	}
	wantRows := map[string]string{
		"id-20": "val-20",
		"id-05": "val-05",
		"id-10": "val-10",
		"id-01": "val-01",
	}

	// Flush two generations with non-monotonic IDs.
	for genIdx, batch := range [][]testRow{
		{{id: "id-20", tag: "val-20"}, {id: "id-05", tag: "val-05"}},
		{{id: "id-10", tag: "val-10"}, {id: "id-01", tag: "val-01"}},
	} {
		ids := make([][]byte, len(batch))
		docs := make([][]byte, len(batch))
		for i, r := range batch {
			ids[i] = []byte(r.id)
			docs[i] = []byte(`{"id":"` + r.id + `","tag":"` + r.tag + `"}`)
		}
		inserted, err := col.InsertBatch(ids, docs)
		if err != nil || len(inserted) != len(batch) {
			t.Fatalf("gen %d InsertBatch ids=%q: %v", genIdx+1, inserted, err)
		}
		if err := database.Checkpoint(); err != nil {
			t.Fatalf("gen %d Checkpoint: %v", genIdx+1, err)
		}
	}

	cfgBefore := col.Meta().Options.ColumnStore
	if cfgBefore == nil || cfgBefore.ActiveManifest == nil || cfgBefore.ActiveManifest.Generation < 2 {
		t.Fatalf("expected >=2 flushed generations before compaction, got %+v", cfgBefore)
	}
	activeGenBefore := cfgBefore.ActiveManifest.Generation
	cache, pins := database.cached, handle.ValueLogIdentityPinRegistry()
	before := cache.Stats()
	next := handle.CommandWALNextLSN()

	for _, compactOpts := range []collections.ColumnStoreCompactOptions{
		{Force: true},
		{MergeInsertOnlyParts: true},
	} {
		if _, err := col.ColumnStoreCompact(context.Background(), compactOpts); !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
			t.Fatalf("ColumnStoreCompact(%+v) err=%v want %v", compactOpts, err, backenddb.ErrNativeSemanticUnsupported)
		}
	}

	after := cache.Stats()
	for _, key := range []string{"treedb.cache.checkpoint.runs", "treedb.cache.cow.rollovers_total", "treedb.cache.cow.frozen_roots", "treedb.cache.cow.txn.logical_seq"} {
		if before[key] == "" || before[key] != after[key] {
			t.Fatalf("refused OmitPrimaryKeyIndex compaction changed %s: %q -> %q", key, before[key], after[key])
		}
	}
	if got := handle.CommandWALNextLSN(); got != next {
		t.Fatalf("refused OmitPrimaryKeyIndex compaction advanced command LSN: %d -> %d", next, got)
	}
	cfgAfter := col.Meta().Options.ColumnStore
	if cfgAfter == nil || cfgAfter.ActiveManifest == nil || cfgAfter.ActiveManifest.Generation != activeGenBefore {
		t.Fatalf("refused OmitPrimaryKeyIndex compaction changed active manifest generation: %+v want %d", cfgAfter, activeGenBefore)
	}

	verifyCount := func(c *collections.Collection, label string) {
		t.Helper()
		cnt, err := c.CountDocuments(context.Background(), collections.DocumentFilter{}, collections.CountOptions{})
		if err != nil {
			t.Fatalf("%s CountDocuments: %v", label, err)
		}
		if cnt.Count != int64(len(wantRows)) {
			t.Fatalf("%s CountDocuments=%d want %d", label, cnt.Count, len(wantRows))
		}
	}
	verifyCount(col, "before-reopen")

	// Close cleanly, verify every row and generation on disk via read-only
	// projected scan, then reopen with NativeSemanticBackend and verify parity.
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}
	manager = nil
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	database = nil
	requirePublicCOWFinalZero(t, cache)
	if s := pins.Stats(); s.ActivePins != 0 || s.ActiveIdentities != 0 || s.ActiveStableNamespaceLinks != 0 || pins.CleanupError() != nil {
		t.Fatalf("closed OmitPrimaryKeyIndex refusal resources=%+v", s)
	}

	roDB, err := backenddb.Open(backenddb.Options{
		Dir:                    dir,
		ReadOnly:               true,
		DisableBackgroundPrune: true,
		ResolvedProfile:        backenddb.ProfileCommandWALDurable,
	})
	if err != nil {
		t.Fatalf("read-only backenddb.Open: %v", err)
	}
	roMgr := collections.NewCollectionManager(roDB)
	roCol, err := roMgr.OpenCollection("events")
	if err != nil {
		_ = roMgr.Close()
		_ = roDB.Close()
		t.Fatalf("read-only OpenCollection: %v", err)
	}
	got := make(map[string]string, len(wantRows))
	gens := make(map[uint64]bool)
	_, err = roCol.ScanProjectedColumnsParallel(
		context.Background(),
		[]string{"tag"},
		collections.ColumnarBatchScanOptions{Workers: 1, IncludeDocIDs: true},
		func(_ int, batch *collections.ProjectedColumnBatch) error {
			gens[batch.Generation] = true
			colSlice := batch.Columns[0]
			for i := 0; i < batch.Rows; i++ {
				if batch.Visible != nil && !batch.Visible[i] {
					continue
				}
				id := string(batch.DocIDs[i])
				var val string
				if len(colSlice.Dict) > 0 {
					val = colSlice.Dict[colSlice.DictCodes[i]]
				} else {
					val = colSlice.Strings[i]
				}
				got[id] = val
			}
			return nil
		},
	)
	closeROErr := roMgr.Close()
	closeDBErr := roDB.Close()
	if err != nil {
		t.Fatalf("read-only ScanProjectedColumnsParallel: %v", err)
	}
	if closeROErr != nil {
		t.Fatalf("read-only roMgr.Close: %v", closeROErr)
	}
	if closeDBErr != nil {
		t.Fatalf("read-only roDB.Close: %v", closeDBErr)
	}
	if len(gens) < 2 {
		t.Fatalf("scanned %d generations, want >=2", len(gens))
	}
	if len(got) != len(wantRows) {
		t.Fatalf("scanned rows=%v want %v", got, wantRows)
	}
	for id, wantVal := range wantRows {
		if got[id] != wantVal {
			t.Fatalf("row %q=%q want %q", id, got[id], wantVal)
		}
	}

	database, err = Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	handle, err = database.NativeSemanticBackend()
	if err != nil {
		t.Fatal(err)
	}
	manager = collections.NewCollectionManager(handle)
	col, err = manager.OpenCollection("events")
	if err != nil {
		t.Fatal(err)
	}
	verifyCount(col, "after-reopen")
	if cfgReopen := col.Meta().Options.ColumnStore; cfgReopen == nil || cfgReopen.ActiveManifest == nil || cfgReopen.ActiveManifest.Generation != activeGenBefore {
		t.Fatalf("reopened active manifest generation=%+v want %d", cfgReopen, activeGenBefore)
	}
	cache, pins = database.cached, handle.ValueLogIdentityPinRegistry()
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}
	manager = nil
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	database = nil
	requirePublicCOWFinalZero(t, cache)
	if s := pins.Stats(); s.ActivePins != 0 || s.ActiveIdentities != 0 || s.ActiveStableNamespaceLinks != 0 || pins.CleanupError() != nil {
		t.Fatalf("reopened OmitPrimaryKeyIndex refusal resources=%+v", s)
	}
}

func TestNativeColumnStoreCompactRejectsGlobalSortMergeOptions(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	database, err := Open(indexedSliceOptions(ProfileCommandWALDurable, t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	handle, err := database.NativeSemanticBackend()
	if err != nil {
		_ = database.Close()
		t.Fatal(err)
	}
	manager := collections.NewCollectionManager(handle)
	cache, pins := database.cached, handle.ValueLogIdentityPinRegistry()
	t.Cleanup(func() {
		if err := manager.Close(); err != nil {
			t.Error(err)
		}
		if err := database.Close(); err != nil {
			t.Error(err)
		}
		requirePublicCOWFinalZero(t, cache)
		if s := pins.Stats(); s.ActivePins != 0 || s.ActiveIdentities != 0 || s.ActiveStableNamespaceLinks != 0 || pins.CleanupError() != nil {
			t.Fatalf("closed GlobalSortMerge refusal resources=%+v", s)
		}
	})

	const family = "string"
	fixture := nativeColumnPendingCaseFor(t, family)
	fixture.column.Owner = collections.TypedStorageOwnerRowAsset
	fixture.typedSeed = &collections.TypedColumnBatch{}
	if _, err := manager.CreateCollection(nativeColumnPendingMeta(fixture)); err != nil {
		t.Fatalf("native typed Create: %v", err)
	}
	col, err := manager.OpenCollection("events")
	if err != nil {
		t.Fatal(err)
	}
	a, b, c := nativeTypedOpsRows(family)
	ids, retained, columns := nativeTypedOpsInput(family, a, b, c)
	if inserted, stats, err := col.InsertTypedBatchWithStats(ids, retained, columns); err != nil || len(inserted) != 3 || stats.Documents != 3 {
		t.Fatalf("InsertTypedBatchWithStats ids=%q stats=%+v: %v", inserted, stats, err)
	}
	if err := database.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	cfgBefore := col.Meta().Options.ColumnStore
	if cfgBefore == nil || cfgBefore.ActiveManifest == nil {
		t.Fatalf("missing active manifest before GlobalSortMerge refusal test: %+v", cfgBefore)
	}
	activeGenBefore := cfgBefore.ActiveManifest.Generation
	before := cache.Stats()
	next := handle.CommandWALNextLSN()

	for _, compactOpts := range []collections.ColumnStoreCompactOptions{
		{GlobalSortMerge: true},
		{MergeInsertOnlyParts: true, GlobalSortMerge: true},
		{GlobalSortMergeMemoryBudgetBytes: 1 << 20},
		{GlobalSortMergeMemoryBudgetBytes: -1},
	} {
		if _, err := col.ColumnStoreCompact(context.Background(), compactOpts); !errors.Is(err, backenddb.ErrNativeSemanticUnsupported) {
			t.Fatalf("ColumnStoreCompact(%+v) err=%v want %v", compactOpts, err, backenddb.ErrNativeSemanticUnsupported)
		}
	}

	after := cache.Stats()
	for _, key := range []string{"treedb.cache.checkpoint.runs", "treedb.cache.cow.rollovers_total", "treedb.cache.cow.frozen_roots", "treedb.cache.cow.txn.logical_seq"} {
		if before[key] == "" || before[key] != after[key] {
			t.Fatalf("refused GlobalSortMerge compaction changed %s: %q -> %q", key, before[key], after[key])
		}
	}
	if got := handle.CommandWALNextLSN(); got != next {
		t.Fatalf("refused GlobalSortMerge compaction advanced command LSN: %d -> %d", next, got)
	}
	cfgAfter := col.Meta().Options.ColumnStore
	if cfgAfter == nil || cfgAfter.ActiveManifest == nil || cfgAfter.ActiveManifest.Generation != activeGenBefore {
		t.Fatalf("refused GlobalSortMerge compaction changed active manifest generation: %+v want %d", cfgAfter, activeGenBefore)
	}
	checkNativeTypedOpsCurrent(t, col, family, []nativeTypedOpsRow{a, b, c}, nil)
}
