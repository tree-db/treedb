package db

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"treedb.dev/engine/page"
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

	t.Run("direct_delete_blocked_by_staged_ref_without_wedging_writes", func(t *testing.T) {
		d, dictID, hashKey, hashVal := setup(t)
		defer func() { _ = d.Close() }()

		if err := d.StageSystemOps([]SystemKVOp{{Key: hashKey, Value: hashVal}}, nil); err != nil {
			t.Fatalf("StageSystemOps(hash): %v", err)
		}
		// Direct deletion of a dict referenced by queued StageSystemOps must fail closed.
		if err := d.ApplySystemOps([]SystemKVOp{{Key: SystemDictBytesKey(dictID), Delete: true}}, true); !errors.Is(err, valuelog.ErrMissingDict) {
			t.Fatalf("ApplySystemOps(delete while staged hash pending) err=%v, want ErrMissingDict", err)
		}
		// Ordinary WriteSync must succeed cleanly (piggyback not wedged).
		b := d.NewBatch()
		defer func() { _ = b.Close() }()
		if err := b.Set([]byte("ok"), []byte("val")); err != nil {
			t.Fatal(err)
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("ordinary WriteSync failed after blocked direct delete: %v", err)
		}
		if got, err := d.LookupSystemDictBytesUncached(dictID); err != nil || len(got) == 0 {
			t.Fatalf("expected live dict definition after WriteSync: len=%d err=%v", len(got), err)
		}
		if got, err := d.GetSystem(hashKey); err != nil || len(got) != 8 || binary.BigEndian.Uint64(got) != dictID {
			t.Fatalf("expected live hash key after WriteSync: val=%x err=%v", got, err)
		}
	})

	t.Run("staged_chunk_corrupt_inline_bytes_and_pointer_chunk_blocked", func(t *testing.T) {
		makeChunkedDB := func(t *testing.T) (*DB, uint64, []byte) {
			t.Helper()
			d, err := Open(Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			dictBytes := bytes.Repeat([]byte("chunked-dict-corrupt-test-"), (SystemDictChunkSize/10)+16)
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
				_ = d.Close()
				t.Fatalf("ApplySystemOps(chunked dict): %v", err)
			}
			return d, dictID, dictBytes
		}

		// Case 1: corrupted inline chunk bytes (same length, bad checksum).
		d1, dictID1, dictBytes1 := makeChunkedDB(t)
		defer func() { _ = d1.Close() }()
		corruptChunk := append([]byte(nil), dictBytes1[:SystemDictChunkSize]...)
		corruptChunk[0] ^= 0xff
		if err := d1.StageSystemOps([]SystemKVOp{{Key: SystemDictChunkKey(dictID1, 0), Value: corruptChunk}}, nil); err != nil {
			t.Fatalf("StageSystemOps(corrupt chunk): %v", err)
		}
		cur1 := make([]byte, 8)
		binary.BigEndian.PutUint64(cur1, dictID1)
		if err := d1.StageSystemOps([]SystemKVOp{{Key: systemDictCurrentKey, Value: cur1}}, nil); err == nil || !strings.Contains(err.Error(), "sha256 mismatch") {
			t.Fatalf("expected sha256 mismatch activating dict with corrupt staged chunk, got %v", err)
		}

		// Case 2: pointer-backed chunk mutation.
		d2, dictID2, _ := makeChunkedDB(t)
		defer func() { _ = d2.Close() }()
		if err := d2.StageSystemOps([]SystemKVOp{{Key: SystemDictChunkKey(dictID2, 0), IsPointer: true, ValuePtr: page.ValuePtr{FileID: 1, Offset: 4, Length: 16}}}, nil); err != nil {
			t.Fatalf("StageSystemOps(pointer chunk): %v", err)
		}
		cur2 := make([]byte, 8)
		binary.BigEndian.PutUint64(cur2, dictID2)
		if err := d2.StageSystemOps([]SystemKVOp{{Key: systemDictCurrentKey, Value: cur2}}, nil); err == nil || !strings.Contains(err.Error(), "invalid pointer flag") {
			t.Fatalf("expected invalid pointer flag activating dict with pointer-backed chunk, got %v", err)
		}
	})

	t.Run("concurrent_direct_delete_and_stage_serialized", func(t *testing.T) {
		d, dictID, hashKey, hashVal := setup(t)
		defer func() { _ = d.Close() }()

		enteredHook := make(chan struct{})
		releaseHook := make(chan struct{})
		d.testBeforeFinalizeCommitHook = func() {
			close(enteredHook)
			<-releaseHook
		}

		delErrCh := make(chan error, 1)
		go func() {
			delErrCh <- d.ApplySystemOps([]SystemKVOp{{Key: SystemDictBytesKey(dictID), Delete: true}}, true)
		}()

		<-enteredHook
		stageErrCh := make(chan error, 1)
		go func() {
			stageErrCh <- d.StageSystemOps([]SystemKVOp{{Key: hashKey, Value: hashVal}}, nil)
		}()

		// StageSystemOps must remain blocked while ApplySystemOps holds
		// systemMetaPublishMu across validation and root activation.
		select {
		case err := <-stageErrCh:
			close(releaseHook)
			t.Fatalf("StageSystemOps bypassed direct-delete serialization barrier (err=%v)", err)
		case <-time.After(75 * time.Millisecond):
		}

		close(releaseHook)
		if err := <-delErrCh; err != nil {
			t.Fatalf("ApplySystemOps(delete): %v", err)
		}
		if err := <-stageErrCh; !errors.Is(err, valuelog.ErrMissingDict) {
			t.Fatalf("StageSystemOps(hash after direct delete) err=%v, want ErrMissingDict", err)
		}
		if got, err := d.GetSystem(hashKey); err != nil || len(got) != 0 {
			t.Fatalf("orphaned hash persisted after concurrent delete+stage: val=%x err=%v", got, err)
		}
		// Ensure writes remain un-wedged.
		b := d.NewBatch()
		defer func() { _ = b.Close() }()
		if err := b.Set([]byte("after-race"), []byte("ok")); err != nil {
			t.Fatal(err)
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("WriteSync after concurrent delete+stage failed: %v", err)
		}
	})

	t.Run("staged_corrupt_inline_replacement_and_bad_tag_rejected", func(t *testing.T) {
		d, dictID, hashKey, hashVal := setup(t)
		defer func() { _ = d.Close() }()

		corruptPayload := bytes.Repeat([]byte("staged-delete-plus-hash-"), 16)
		corruptPayload[0] ^= 0xff
		corruptEncoded := append([]byte{SystemDictEncodingInline}, corruptPayload...)
		curVal := make([]byte, 8)
		binary.BigEndian.PutUint64(curVal, dictID)

		// Corrupt inline replacement fails closed on StageSystemOps.
		if err := d.StageSystemOps([]SystemKVOp{
			{Key: SystemDictBytesKey(dictID), Value: corruptEncoded},
			{Key: systemDictCurrentKey, Value: curVal},
		}, nil); err == nil || !strings.Contains(err.Error(), "inline sha256 mismatch") {
			t.Fatalf("expected inline sha256 mismatch on StageSystemOps, got %v", err)
		}

		// Unsupported encoding tag fails closed on StageSystemOps.
		badTag := append([]byte{0x7f}, corruptPayload...)
		if err := d.StageSystemOps([]SystemKVOp{
			{Key: SystemDictBytesKey(dictID), Value: badTag},
			{Key: hashKey, Value: hashVal},
		}, nil); err == nil || !strings.Contains(err.Error(), "unsupported encoding tag") {
			t.Fatalf("expected unsupported encoding tag on StageSystemOps, got %v", err)
		}

		// Defense-in-depth: bypassing StageSystemOps still fails closed on piggybacked WriteSync.
		d.stagedSystemOpsMu.Lock()
		d.stagedSystemOps = append(d.stagedSystemOps, stagedSystemOpBatch{
			ops: []SystemKVOp{
				{Key: SystemDictBytesKey(dictID), Value: corruptEncoded},
				{Key: hashKey, Value: hashVal},
			},
		})
		d.updateStagedSystemOpsCountLocked()
		d.stagedSystemOpsMu.Unlock()

		b := d.NewBatch()
		defer func() { _ = b.Close() }()
		if err := b.Set([]byte("piggy"), []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := b.WriteSync(); err == nil || !strings.Contains(err.Error(), "inline sha256 mismatch") {
			t.Fatalf("expected inline sha256 mismatch on piggybacked WriteSync, got %v", err)
		}
		if got, err := d.GetSystem(hashKey); err != nil || len(got) != 0 {
			t.Fatalf("hash persisted after corrupt inline replacement: val=%x err=%v", got, err)
		}
	})

	t.Run("persisted_corrupt_chunk_rejected_without_pending_chunk_ops", func(t *testing.T) {
		d, err := Open(Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		dictBytes := bytes.Repeat([]byte("persisted-corrupt-chunk-"), (SystemDictChunkSize/10)+16)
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

		// Corrupt chunk 0 in-place with same length via direct ApplySystemOps.
		corruptChunk := append([]byte(nil), dictBytes[:SystemDictChunkSize]...)
		corruptChunk[0] ^= 0xff
		if err := d.ApplySystemOps([]SystemKVOp{{Key: SystemDictChunkKey(dictID, 0), Value: corruptChunk}}, true); err != nil {
			t.Fatalf("ApplySystemOps(corrupt chunk 0): %v", err)
		}

		// Activating with ZERO pending chunk ops must still stream and verify all
		// persisted chunks and reject the corrupted dict.
		curVal := make([]byte, 8)
		binary.BigEndian.PutUint64(curVal, dictID)
		if err := d.StageSystemOps([]SystemKVOp{{Key: systemDictCurrentKey, Value: curVal}}, nil); err == nil || !strings.Contains(err.Error(), "sha256 mismatch") {
			t.Fatalf("expected sha256 mismatch activating dict with persisted corrupt chunk, got %v", err)
		}
		if got, err := d.GetSystem(systemDictCurrentKey); err != nil || len(got) != 0 {
			t.Fatalf("corrupted chunked dict became current: val=%x err=%v", got, err)
		}
	})

	t.Run("stage_non_metadata_ops_no_quadratic_allocs", func(t *testing.T) {
		measure := func(n int) uint64 {
			d, err := Open(Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = d.Close() }()

			val := []byte("4")
			keys := make([][]byte, n)
			for i := 0; i < n; i++ {
				keys[i] = []byte(fmt.Sprintf("dict/k/%06d", i))
			}
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			for i := 0; i < n; i++ {
				if err := d.StageSystemOps([]SystemKVOp{{Key: keys[i], Value: val}}, nil); err != nil {
					t.Fatalf("StageSystemOps(%d): %v", i, err)
				}
			}
			runtime.ReadMemStats(&after)
			return after.TotalAlloc - before.TotalAlloc
		}

		alloc500 := measure(500)
		alloc1000 := measure(1000)
		t.Logf("StageSetK TotalAlloc: n=500 -> %d B, n=1000 -> %d B", alloc500, alloc1000)
		if alloc500 > 2<<20 {
			t.Fatalf("StageSystemOps(500 non-metadata ops) allocated %d B (expected linear << 2 MiB, not quadratic 31 MB)", alloc500)
		}
		if alloc1000 > 4<<20 {
			t.Fatalf("StageSystemOps(1000 non-metadata ops) allocated %d B (expected linear << 4 MiB, not quadratic 121 MB)", alloc1000)
		}
	})

	t.Run("staged_pointer_dict_bad_checksum_rejected", func(t *testing.T) {
		d, err := Open(Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		goodBytes := bytes.Repeat([]byte("pointer-dict-good-bytes-"), 24)
		wrongBytes := bytes.Repeat([]byte("pointer-dict-WRONG-byte-"), 24)
		sum := sha256.Sum256(goodBytes)
		dictID := binary.BigEndian.Uint64(sum[:8])
		ptr, err := d.AppendRawSystemValueLog(dictID, wrongBytes)
		if err != nil {
			t.Fatalf("AppendRawSystemValueLog: %v", err)
		}
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}

		curVal := make([]byte, 8)
		binary.BigEndian.PutUint64(curVal, dictID)
		if err := d.StageSystemOps([]SystemKVOp{
			{Key: SystemDictBytesKey(dictID), ValuePtr: ptr, IsPointer: true},
			{Key: systemDictCurrentKey, Value: curVal},
		}, nil); err == nil || !strings.Contains(err.Error(), "pointer sha256 mismatch") {
			t.Fatalf("expected pointer sha256 mismatch on StageSystemOps, got %v", err)
		}

		// Also verify persisted pointer-backed dict with bad bytes fails closed on activation.
		if err := d.ApplySystemOps([]SystemKVOp{
			{Key: SystemDictBytesKey(dictID), ValuePtr: ptr, IsPointer: true},
		}, true); err != nil {
			t.Fatalf("ApplySystemOps(unreferenced pointer def): %v", err)
		}
		if err := d.StageSystemOps([]SystemKVOp{
			{Key: systemDictCurrentKey, Value: curVal},
		}, nil); err == nil || !strings.Contains(err.Error(), "pointer sha256 mismatch") {
			t.Fatalf("expected pointer sha256 mismatch activating persisted corrupt pointer dict, got %v", err)
		}
	})

	t.Run("direct_delete_of_committed_current_dict_rejected", func(t *testing.T) {
		d, dictID, _, _ := setup(t)
		defer func() { _ = d.Close() }()

		curVal := make([]byte, 8)
		binary.BigEndian.PutUint64(curVal, dictID)
		if err := d.ApplySystemOps([]SystemKVOp{{Key: systemDictCurrentKey, Value: curVal}}, true); err != nil {
			t.Fatalf("ApplySystemOps(set current): %v", err)
		}
		if err := d.ApplySystemOps([]SystemKVOp{{Key: SystemDictBytesKey(dictID), Delete: true}}, true); !errors.Is(err, valuelog.ErrMissingDict) {
			t.Fatalf("ApplySystemOps(delete committed current dict) err=%v, want ErrMissingDict", err)
		}
		if got, err := d.LookupSystemDictBytesUncached(dictID); err != nil || len(got) == 0 {
			t.Fatalf("committed current dict lost after rejected delete: len=%d err=%v", len(got), err)
		}
	})

	t.Run("direct_rotate_and_delete_respects_queued_current", func(t *testing.T) {
		d, dictA, _, _ := setup(t)
		defer func() { _ = d.Close() }()

		payloadB := bytes.Repeat([]byte("dict-b-rotate-payload-"), 16)
		sumB := sha256.Sum256(payloadB)
		dictB := binary.BigEndian.Uint64(sumB[:8])
		encodedB := append([]byte{SystemDictEncodingInline}, payloadB...)
		if err := d.ApplySystemOps([]SystemKVOp{
			{Key: SystemDictBytesKey(dictB), Value: encodedB},
		}, true); err != nil {
			t.Fatalf("ApplySystemOps(dictB): %v", err)
		}

		curA := make([]byte, 8)
		binary.BigEndian.PutUint64(curA, dictA)
		curB := make([]byte, 8)
		binary.BigEndian.PutUint64(curB, dictB)

		// Stage dict/current=A without committing yet.
		if err := d.StageSystemOps([]SystemKVOp{{Key: systemDictCurrentKey, Value: curA}}, nil); err != nil {
			t.Fatalf("StageSystemOps(current=A): %v", err)
		}
		// Actual commit order is direct -> inFlight -> queued, so direct
		// current=B + delete(A) must fail closed because queued current=A
		// would run afterward and reference deleted A.
		if err := d.ApplySystemOps([]SystemKVOp{
			{Key: systemDictCurrentKey, Value: curB},
			{Key: SystemDictBytesKey(dictA), Delete: true},
		}, true); !errors.Is(err, valuelog.ErrMissingDict) {
			t.Fatalf("ApplySystemOps(current=B + delete(A)) err=%v, want ErrMissingDict", err)
		}
		// Subsequent ordinary write piggybacks queued current=A cleanly.
		b := d.NewBatch()
		defer func() { _ = b.Close() }()
		if err := b.Set([]byte("after-direct-reject"), []byte("ok")); err != nil {
			t.Fatal(err)
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("WriteSync after rejected direct rotate+delete failed: %v", err)
		}
		gotCur, err := d.GetSystem(systemDictCurrentKey)
		if err != nil || !bytes.Equal(gotCur, curA) {
			t.Fatalf("dict/current=%x err=%v, want %x", gotCur, err, curA)
		}
		if got, err := d.LookupSystemDictBytesUncached(dictA); err != nil || len(got) == 0 {
			t.Fatalf("dictA missing after rejected delete: len=%d err=%v", len(got), err)
		}
	})

	t.Run("pointer_dict_current_and_hash_rejected", func(t *testing.T) {
		d, _, hashKey, _ := setup(t)
		defer func() { _ = d.Close() }()

		ptr := page.ValuePtr{FileID: 1, Offset: 4, Length: 8}
		keys := [][]byte{
			systemDictCurrentKey,
			append(append([]byte(nil), systemDictCurrentPrefix...), "default"...),
			hashKey,
		}
		for _, k := range keys {
			op := SystemKVOp{Key: k, ValuePtr: ptr, IsPointer: true}
			if err := d.StageSystemOps([]SystemKVOp{op}, nil); err == nil || !strings.Contains(err.Error(), "must be inline") {
				t.Fatalf("StageSystemOps(pointer %q) err=%v, want 'must be inline'", k, err)
			}
			if err := d.ApplySystemOps([]SystemKVOp{op}, true); err == nil || !strings.Contains(err.Error(), "must be inline") {
				t.Fatalf("ApplySystemOps(pointer %q) err=%v, want 'must be inline'", k, err)
			}
		}
	})

	t.Run("stage_template_def_additive_fast_path_linear_allocs", func(t *testing.T) {
		d, err := Open(Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		const count = 500
		keys := make([][]byte, count)
		vals := make([][]byte, count)
		for i := 0; i < count; i++ {
			keys[i] = SystemTemplateDefKey(uint64(i + 1))
			vals[i] = []byte(fmt.Sprintf("template-def-payload-%04d", i))
		}
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for i := 0; i < count; i++ {
			if err := d.StageSystemOps([]SystemKVOp{{Key: keys[i], Value: vals[i]}}, nil); err != nil {
				t.Fatalf("StageSystemOps(template %d): %v", i, err)
			}
		}
		runtime.ReadMemStats(&after)
		allocBytes := after.TotalAlloc - before.TotalAlloc
		t.Logf("StageSystemOps(%d additive template/def ops) TotalAlloc=%d bytes (%.2f KiB)", count, allocBytes, float64(allocBytes)/1024)
		// Previously O(N^2) queue validation allocated ~55.5 MB for 500 calls.
		const maxLinearAllocBytes = 8 << 20
		if allocBytes > maxLinearAllocBytes {
			t.Fatalf("StageSystemOps(%d additive template/def ops) allocated %d bytes (> %d)", count, allocBytes, maxLinearAllocBytes)
		}
	})
}
