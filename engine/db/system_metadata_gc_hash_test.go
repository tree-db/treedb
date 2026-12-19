package db

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"testing"

	"treedb.dev/internal/valuelog"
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

func TestStagedSystemOps_RejectsHashReferenceToDeletedDict(t *testing.T) {
	setup := func(t *testing.T) (*DB, uint64, []byte, []byte) {
		t.Helper()
		d, err := Open(Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		dictBytes := bytes.Repeat([]byte("staged-delete-plus-hash-"), 16)
		sum := sha256.Sum256(dictBytes)
		dictID := binary.BigEndian.Uint64(sum[:8])
		encoded := append([]byte{SystemDictEncodingInline}, dictBytes...)
		if err := d.ApplySystemOps([]SystemKVOp{{Key: SystemDictBytesKey(dictID), Value: encoded}}, true); err != nil {
			_ = d.Close()
			t.Fatalf("ApplySystemOps(def): %v", err)
		}
		hashKey := append([]byte(nil), systemDictHashPrefix...)
		hashKey = append(hashKey, sum[:]...)
		hashVal := make([]byte, 8)
		binary.BigEndian.PutUint64(hashVal, dictID)
		return d, dictID, hashKey, hashVal
	}

	t.Run("same_batch_stage_and_piggyback_reject", func(t *testing.T) {
		d, dictID, hashKey, hashVal := setup(t)
		defer func() { _ = d.Close() }()

		combined := []SystemKVOp{
			{Key: SystemDictBytesKey(dictID), Delete: true},
			{Key: hashKey, Value: hashVal},
		}
		if err := d.StageSystemOps(combined, nil); !errors.Is(err, valuelog.ErrMissingDict) {
			t.Fatalf("StageSystemOps(delete+hash) err=%v, want ErrMissingDict", err)
		}
		// Defense-in-depth: even if queued directly bypassing StageSystemOps,
		// piggybacked publication must validate combined ops and fail closed.
		d.stagedSystemOpsMu.Lock()
		d.stagedSystemOps = append(d.stagedSystemOps, stagedSystemOpBatch{ops: combined})
		d.updateStagedSystemOpsCountLocked()
		d.stagedSystemOpsMu.Unlock()

		b := d.NewBatch()
		defer func() { _ = b.Close() }()
		if err := b.Set([]byte("k"), []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := b.WriteSync(); !errors.Is(err, valuelog.ErrMissingDict) {
			t.Fatalf("piggybacked WriteSync(delete+hash) err=%v, want ErrMissingDict", err)
		}
		if got, err := d.GetSystem(hashKey); err != nil || len(got) != 0 {
			t.Fatalf("orphaned hash persisted after rejected piggyback: val=%x err=%v", got, err)
		}
	})

	t.Run("separate_queued_delete_then_hash_reject", func(t *testing.T) {
		d, dictID, hashKey, hashVal := setup(t)
		defer func() { _ = d.Close() }()

		delOp := []SystemKVOp{{Key: SystemDictBytesKey(dictID), Delete: true}}
		hashOp := []SystemKVOp{{Key: hashKey, Value: hashVal}}
		if err := d.StageSystemOps(delOp, nil); err != nil {
			t.Fatalf("StageSystemOps(delete): %v", err)
		}
		if err := d.StageSystemOps(hashOp, nil); !errors.Is(err, valuelog.ErrMissingDict) {
			t.Fatalf("StageSystemOps(hash after staged delete) err=%v, want ErrMissingDict", err)
		}
		// Defense-in-depth: directly queued separate batches also fail closed on piggyback.
		d.stagedSystemOpsMu.Lock()
		d.stagedSystemOps = append(d.stagedSystemOps, stagedSystemOpBatch{ops: hashOp})
		d.updateStagedSystemOpsCountLocked()
		d.stagedSystemOpsMu.Unlock()

		b := d.NewBatch()
		defer func() { _ = b.Close() }()
		if err := b.Set([]byte("k2"), []byte("v2")); err != nil {
			t.Fatal(err)
		}
		if err := b.WriteSync(); !errors.Is(err, valuelog.ErrMissingDict) {
			t.Fatalf("piggybacked WriteSync(separate delete+hash) err=%v, want ErrMissingDict", err)
		}
		if got, err := d.GetSystem(hashKey); err != nil || len(got) != 0 {
			t.Fatalf("orphaned hash persisted after rejected separate batches: val=%x err=%v", got, err)
		}
	})
}
