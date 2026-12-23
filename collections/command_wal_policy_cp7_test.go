package collections

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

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

			// 3. NativeBulkInsert preimage path (256 docs exercises async/sync WAL compression gating).
			ids := make([][]byte, len(docs))
			rawDocs := make([][]byte, len(docs))
			for i := range docs {
				ids[i] = docs[i].ID
				rawDocs[i] = docs[i].Document
			}
			nativeMgr, nmErr := NewNativeJSONManager(d)
			if nmErr == nil && nativeMgr != nil {
				pre, preErr := prepareNativeBulkInsertPreimage(nativeMgr, meta.Name, ids, rawDocs, false, false)
				if preErr != nil {
					t.Fatalf("prepareNativeBulkInsertPreimage: %v", preErr)
				}
				if pre != nil {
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
				}
			}

			// 4. Check DB CommandWAL decision counters across all invocations.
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
