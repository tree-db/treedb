package collections

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/compresspolicy"
)

func makeCP7CollectionDocs(n int) []commitlog.CollectionDocument {
	docs := make([]commitlog.CollectionDocument, n)
	pad := bytes.Repeat([]byte("cp7-collections-wal-propagation-payload-"), 16)
	for i := range docs {
		id := []byte(fmt.Sprintf("doc-%05d", i))
		doc := []byte(fmt.Sprintf(`{"_id":"doc-%05d","pad":"%s","seq":%d}`, i, pad, i))
		docs[i] = commitlog.CollectionDocument{ID: id, Document: doc}
	}
	return docs
}

func TestCollectionsCommandWAL_PropagatesDBGoalOffAndDenseToBulkAndPreparedInsert(t *testing.T) {
	docs := makeCP7CollectionDocs(256)

	for _, tc := range []struct {
		name           string
		opts           backenddb.ValueLogOptions
		wantGoalOff    bool
		wantZSTDBinary bool
	}{
		{
			name:        "goal_off",
			opts:        backenddb.ValueLogOptions{CompressionGoal: backenddb.CompressionGoalOff},
			wantGoalOff: true,
		},
		{
			name:        "vlog_compression_off",
			opts:        backenddb.ValueLogOptions{Compression: backenddb.ValueLogCompressionOff},
			wantGoalOff: true,
		},
		{
			name:           "storage_dense",
			opts:           backenddb.ValueLogOptions{CompressionGoal: backenddb.CompressionGoalStorageDense},
			wantZSTDBinary: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, err := backenddb.Open(backenddb.Options{
				Dir:        t.TempDir(),
				CommandWAL: true,
				Durability: backenddb.DurabilityDurable,
				ValueLog:   tc.opts,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = d.Close() }()

			mgr := NewCollectionManager(d)
			meta := &CollectionMeta{
				Name:    "cp7_items",
				Options: CollectionOptions{DocumentFormat: DocumentFormatJSON},
			}
			if _, err := mgr.CreateCollection(meta); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}
			col, err := mgr.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// 1. PreparedInsert path: reserve helper + encoder.
			entries := make([]noIndexBatchEntry, len(docs))
			var inputBytes int64
			for i := range docs {
				entries[i] = noIndexBatchEntry{id: docs[i].ID, document: docs[i].Document}
				inputBytes += int64(len(docs[i].ID) + len(docs[i].Document))
			}
			walIntent := d.CommandWALCompressionIntent()
			reserve := preparedCollectionWALReserveBytesForIntent(meta.Name, entries, inputBytes, walIntent)
			prepPayload, err := encodeCollectionInsertBatchWALWithStats(nil, d, meta.Name, docs, d.DurabilityMode())
			if err != nil {
				t.Fatalf("encodeCollectionInsertBatchWALWithStats: %v", err)
			}
			prepVer := binary.LittleEndian.Uint16(prepPayload[0:2])
			if tc.wantGoalOff {
				if walIntent.BalanceProfile != compresspolicy.BalanceOff || walIntent.Goal != compresspolicy.GoalOff {
					t.Fatalf("expected BalanceOff/GoalOff intent, got %+v", walIntent)
				}
				if prepVer != 1 {
					t.Fatalf("prepared WAL version=%d want 1 (raw) under %s", prepVer, tc.name)
				}
				if reserve != saturatingAddNonNegativeInt64(inputBytes, int64(len(entries))*64+4096) {
					t.Fatalf("expected zero compression workspace reserved under %s, got %d", tc.name, reserve)
				}
			} else if tc.wantZSTDBinary && prepVer != 4 && prepVer != 6 {
				t.Fatalf("prepared WAL version=%d want ZSTD (4 or 6) under %s", prepVer, tc.name)
			}

			// 2. InsertBatch command_wal.go path (both pooled and non-pooled).
			for _, pooled := range []bool{false, true} {
				intent, release, err := col.newCollectionInsertCommandWALIntentForMetaWithPool(*meta, docs, nil, nil, pooled)
				if err != nil {
					t.Fatalf("newCollectionInsertCommandWALIntentForMetaWithPool(pooled=%t): %v", pooled, err)
				}
				if release != nil {
					release()
				}
				if intent == nil {
					t.Fatal("expected non-nil WAL intent")
				}
			}

			// 3. NativeBulkInsert preimage path on a dedicated native-semantic DB (never silently skipped).
			nativeOpts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
			nativeOpts.MemtableMode = "cow_btree"
			nativeOpts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
			nativeOpts.BackgroundCheckpointInterval = -1
			nativeOpts.BackgroundCheckpointIdleDuration = -1
			nativeOpts.ValueLog = tc.opts
			nativeOwner, err := treedb.Open(nativeOpts)
			if err != nil {
				t.Fatalf("treedb.Open(nativeOpts): %v", err)
			}
			defer func() { _ = nativeOwner.Close() }()
			nativeDB, err := nativeOwner.NativeSemanticBackend()
			if err != nil {
				t.Fatalf("NativeSemanticBackend: %v", err)
			}
			nativeColMgr := NewCollectionManager(nativeDB)
			defer func() { _ = nativeColMgr.Close() }()
			if _, err := nativeColMgr.CreateCollection(meta); err != nil {
				t.Fatalf("nativeColMgr.CreateCollection: %v", err)
			}
			nativeCol, err := nativeColMgr.OpenCollection(meta.Name)
			if err != nil {
				t.Fatalf("nativeColMgr.OpenCollection: %v", err)
			}
			if nativeCol.nativeJSON == nil {
				t.Fatal("expected non-nil nativeJSON manager")
			}
			ids := make([][]byte, len(docs))
			rawDocs := make([][]byte, len(docs))
			for i := range docs {
				ids[i] = docs[i].ID
				rawDocs[i] = docs[i].Document
			}
			pre, preErr := prepareNativeBulkInsertPreimage(nativeCol.nativeJSON, meta.Name, ids, rawDocs, false, false)
			if preErr != nil {
				t.Fatalf("prepareNativeBulkInsertPreimage: %v", preErr)
			}
			if pre == nil {
				t.Fatal("expected non-nil nativeBulkInsertPreimage")
			}
			defer pre.Close()
			if len(pre.payload) >= 2 {
				bulkVer := binary.LittleEndian.Uint16(pre.payload[0:2])
				if tc.wantGoalOff && bulkVer != 1 {
					t.Fatalf("native bulk WAL version=%d want 1 (raw) under %s", bulkVer, tc.name)
				}
				if tc.wantZSTDBinary && bulkVer != 4 && bulkVer != 6 {
					t.Fatalf("native bulk WAL version=%d want ZSTD (4 or 6) under %s", bulkVer, tc.name)
				}
			}
			nativeSnap := nativeDB.CommandWALDecisionStats()
			if tc.wantGoalOff {
				if nativeSnap.SkipGoalOff == 0 || nativeSnap.WinnerRaw == 0 || nativeSnap.WinnerMinLZ != 0 || nativeSnap.WinnerZSTD != 0 || nativeSnap.WinnerBSONMinLZ != 0 || nativeSnap.WinnerBSONZSTD != 0 {
					t.Fatalf("%s (nativeDB): expected only raw/goal_off decisions, got %+v", tc.name, nativeSnap)
				}
			} else if tc.wantZSTDBinary {
				if nativeSnap.WinnerZSTD+nativeSnap.WinnerBSONZSTD == 0 {
					t.Fatalf("%s (nativeDB): expected ZSTD decisions, got %+v", tc.name, nativeSnap)
				}
			}

			// 4. Check DB CommandWAL decision counters across InsertBatch + PreparedInsert invocations.
			snap := d.CommandWALDecisionStats()
			if tc.wantGoalOff {
				if snap.SkipGoalOff == 0 || snap.WinnerRaw == 0 || snap.WinnerMinLZ != 0 || snap.WinnerZSTD != 0 || snap.WinnerBSONMinLZ != 0 || snap.WinnerBSONZSTD != 0 {
					t.Fatalf("%s: expected only raw/goal_off decisions, got %+v", tc.name, snap)
				}
			} else if tc.wantZSTDBinary {
				if snap.WinnerZSTD+snap.WinnerBSONZSTD == 0 {
					t.Fatalf("%s: expected ZSTD decisions, got %+v", tc.name, snap)
				}
			}
		})
	}
}

func TestCollectionsCommandWAL_PrepareInsertBatchOwned_HonorsDBGoalOff(t *testing.T) {
	dir := t.TempDir()
	enableColumnRetainedPlacementCommandWAL(t, dir)
	openOpts := backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
		ValueLog: backenddb.ValueLogOptions{
			CompressionGoal: backenddb.CompressionGoalOff,
		},
	}
	ConfigureRowGroupValueLog(&openOpts.ValueLog, 32<<10)
	d, err := backenddb.Open(openOpts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })

	cols := []ColumnStoreColumn{
		{Name: "row_id", Path: "row_id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}
	sidecarCfg := NewProjectedColumnSidecarConfig(
		cols,
		[]ColumnSortKey{{Column: "time_us", Direction: ColumnSortAscending}},
		nil,
	)
	sidecarCfg.TypedColumnCompression = TypedColumnCompressionMinLZ
	mgr := NewCollectionManager(d)
	meta := &CollectionMeta{
		Name: "cp7_prep_owned_off",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatJSON,
			ColumnStore:    sidecarCfg,
		},
	}
	if _, err := mgr.CreateCollection(meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const n = 256
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	pad := bytes.Repeat([]byte("cp7-prepared-owned-goal-off-"), 32)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("p-%05d", i))
		docs[i] = []byte(fmt.Sprintf(`{"row_id":%d,"kind":"evt_%02d","time_us":%d,"pad":"%s"}`, i, i%8, 1000+i, pad))
	}
	prep, err := col.PrepareInsertBatchOwned(ids, docs, 4<<30)
	if err != nil {
		t.Fatalf("PrepareInsertBatchOwned: %v", err)
	}
	defer prep.Abandon()

	snap := d.CommandWALDecisionStats()
	if snap.Total == 0 || snap.SkipGoalOff == 0 || snap.WinnerRaw == 0 || snap.WinnerMinLZ != 0 || snap.WinnerZSTD != 0 || snap.WinnerBSONMinLZ != 0 || snap.WinnerBSONZSTD != 0 {
		t.Fatalf("PrepareInsertBatchOwned under GoalOff expected only raw/goal_off decisions, got %+v", snap)
	}
}
