package db

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"testing"
)

func TestSystemMetadataGC_ProtectsStagedHashOnlyDictReference(t *testing.T) {
	runCase := func(t *testing.T, name string, inFlight bool, publish func(d *DB) error) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			d, err := Open(Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = d.Close() }()

			dictBytes := bytes.Repeat([]byte("staged-hash-only-gc-protect-"), 16)
			sum := sha256.Sum256(dictBytes)
			dictID := binary.BigEndian.Uint64(sum[:8])
			encoded := append([]byte{SystemDictEncodingInline}, dictBytes...)
			// Write definition only (simulating a missing hash key to be repaired).
			if err := d.ApplySystemOps([]SystemKVOp{{Key: SystemDictBytesKey(dictID), Value: encoded}}, true); err != nil {
				t.Fatalf("ApplySystemOps(def): %v", err)
			}

			hashKey := append([]byte(nil), systemDictHashPrefix...)
			hashKey = append(hashKey, sum[:]...)
			val := make([]byte, 8)
			binary.BigEndian.PutUint64(val, dictID)
			hashOp := []SystemKVOp{{Key: hashKey, Value: val}}

			if inFlight {
				d.stagedSystemOpsMu.Lock()
				d.stagedSystemOpsInFlight = append(d.stagedSystemOpsInFlight, inFlightStagedSystemOps{
					batches: []stagedSystemOpBatch{{ops: hashOp}},
				})
				d.stagedSystemOpsInFlightCount.Add(1)
				d.stagedSystemOpsMu.Unlock()
			} else {
				if err := d.StageSystemOps(hashOp, nil); err != nil {
					t.Fatalf("StageSystemOps(hash): %v", err)
				}
			}

			stats, err := d.SystemMetadataGC(context.Background(), SystemMetadataGCOptions{
				Audit: SystemMetadataAuditOptions{KeepRecentPublishedDicts: -1},
			})
			if err != nil {
				t.Fatalf("SystemMetadataGC: %v", err)
			}
			if stats.DictsDeleted != 0 {
				t.Fatalf("SystemMetadataGC reclaimed dict %d protected by staged hash-only ref: %+v", dictID, stats)
			}
			if inFlight {
				d.stagedSystemOpsMu.Lock()
				d.stagedSystemOpsInFlight = nil
				d.stagedSystemOpsInFlightCount.Add(-1)
				d.stagedSystemOps = append(d.stagedSystemOps, stagedSystemOpBatch{ops: hashOp})
				d.stagedSystemOpsCount.Add(1)
				d.stagedSystemOpsMu.Unlock()
			}
			if err := publish(d); err != nil {
				t.Fatalf("publish: %v", err)
			}
			got, err := d.LookupSystemDictBytesUncached(dictID)
			if err != nil || !bytes.Equal(got, dictBytes) {
				t.Fatalf("LookupSystemDictBytesUncached(%d): len=%d want=%d err=%v", dictID, len(got), len(dictBytes), err)
			}
			hashVal, err := d.GetSystem(hashKey)
			if err != nil || len(hashVal) != 8 || binary.BigEndian.Uint64(hashVal) != dictID {
				t.Fatalf("hash key missing or corrupt after publish: val=%x err=%v", hashVal, err)
			}
		})
	}

	runCase(t, "queued_piggybacked_write", false, func(d *DB) error {
		b := d.NewBatch()
		defer func() { _ = b.Close() }()
		if err := b.Set([]byte("k"), []byte("v")); err != nil {
			return err
		}
		return b.WriteSync()
	})
	runCase(t, "inflight_explicit_flush", true, func(d *DB) error {
		return d.FlushStagedSystemOps(true)
	})
}
