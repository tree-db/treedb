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

	t.Run("hash_then_delete_rejected_without_wedging_writes", func(t *testing.T) {
		d, dictID, hashKey, hashVal := setup(t)
		defer func() { _ = d.Close() }()

		hashOp := []SystemKVOp{{Key: hashKey, Value: hashVal}}
		delOp := []SystemKVOp{{Key: SystemDictBytesKey(dictID), Delete: true}}
		if err := d.StageSystemOps(hashOp, nil); err != nil {
			t.Fatalf("StageSystemOps(hash): %v", err)
		}
		if err := d.StageSystemOps(delOp, nil); !errors.Is(err, valuelog.ErrMissingDict) {
			t.Fatalf("StageSystemOps(delete after staged hash) err=%v, want ErrMissingDict", err)
		}
		// Ordinary user WriteSync must succeed cleanly (queue was not wedged!).
		b := d.NewBatch()
		defer func() { _ = b.Close() }()
		if err := b.Set([]byte("ok"), []byte("val")); err != nil {
			t.Fatal(err)
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("ordinary WriteSync failed (queue wedged): %v", err)
		}
		if got, err := d.Get([]byte("ok")); err != nil || string(got) != "val" {
			t.Fatalf("Get(ok): got=%q err=%v", got, err)
		}
		if got, err := d.GetSystem(hashKey); err != nil || len(got) != 8 || binary.BigEndian.Uint64(got) != dictID {
			t.Fatalf("expected valid hash key after piggyback publish: got=%x err=%v", got, err)
		}
		if got, err := d.LookupSystemDictBytesUncached(dictID); err != nil || len(got) == 0 {
			t.Fatalf("expected live dict definition after piggyback publish: len=%d err=%v", len(got), err)
		}
	})

	t.Run("staged_chunk_delete_blocks_chunked_dict_activation", func(t *testing.T) {
		d, err := Open(Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		dictBytes := bytes.Repeat([]byte("chunked-dict-staged-del-"), (SystemDictChunkSize/10)+16)
		sum := sha256.Sum256(dictBytes)
		dictID := binary.BigEndian.Uint64(sum[:8])
		chunkCount := uint32((len(dictBytes) + SystemDictChunkSize - 1) / SystemDictChunkSize)
		ops := make([]SystemKVOp, 0, 1+int(chunkCount))
		ops = append(ops, SystemKVOp{
			Key:   SystemDictBytesKey(dictID),
			Value: EncodeSystemDictChunkHeader(chunkCount, uint32(len(dictBytes)), sum),
		})
		for i := uint32(0); i < chunkCount; i++ {
			start := int(i) * SystemDictChunkSize
			end := start + SystemDictChunkSize
			if end > len(dictBytes) {
				end = len(dictBytes)
			}
			chunk := make([]byte, end-start)
			copy(chunk, dictBytes[start:end])
			ops = append(ops, SystemKVOp{Key: SystemDictChunkKey(dictID, i), Value: chunk})
		}
		if err := d.ApplySystemOps(ops, true); err != nil {
			t.Fatalf("ApplySystemOps(chunked dict): %v", err)
		}

		// Stage chunk-0 deletion; attempting to activate the broken chunked dict must fail closed.
		if err := d.StageSystemOps([]SystemKVOp{{Key: SystemDictChunkKey(dictID, 0), Delete: true}}, nil); err != nil {
			t.Fatalf("StageSystemOps(delete chunk 0): %v", err)
		}
		curVal := make([]byte, 8)
		binary.BigEndian.PutUint64(curVal, dictID)
		if err := d.StageSystemOps([]SystemKVOp{{Key: systemDictCurrentKey, Value: curVal}}, nil); !errors.Is(err, valuelog.ErrMissingDict) {
			t.Fatalf("StageSystemOps(activate chunked dict with staged chunk-0 delete) err=%v, want ErrMissingDict", err)
		}
		// Flush staged delete cleanly and verify current marker was NOT set.
		if err := d.FlushStagedSystemOps(true); err != nil {
			t.Fatalf("FlushStagedSystemOps: %v", err)
		}
		if got, err := d.GetSystem(systemDictCurrentKey); err != nil || len(got) != 0 {
			t.Fatalf("broken chunked dict became current: val=%x err=%v", got, err)
		}
	})
}
