package caching

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/valuelog"
)

func openProducerRegistrationTestDB(t *testing.T) (*DB, *backenddb.DB, string) {
	t.Helper()
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:                        dir,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("backend Open: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close() })

	db, err := Open(dir, backend, Options{
		DisableWAL:                               true,
		RelaxedSync:                              true,
		AllowUnsafe:                              true,
		IndexOuterLeavesInValueLog:               true,
		JournalLanes:                             1,
		FlushThreshold:                           4 << 20, // keep writes buffered in mutable memtables across small vlog rotations
		ValueLogPointerThreshold:                 256,
		ForceValueLogPointers:                    true,
		ValueLogCompression:                      uint8(vlogCompressionBlock),
		ValueLogBlockCodec:                       uint8(valuelog.BlockCodecLZ4),
		ValueLogGenerationPolicy:                 uint8(backenddb.ValueLogGenerationHotWarmCold),
		ValueLogGenerationHotSegmentTargetBytes:  64 << 10,
		ValueLogGenerationWarmSegmentTargetBytes: 64 << 10,
		ValueLogGenerationColdSegmentTargetBytes: 64 << 10,
		ValueLogGenerationLeafSegmentTargetBytes: 256 << 10,
	})
	if err != nil {
		t.Fatalf("caching Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, backend, dir
}

func makeProducerRegPayload(seed, version int) []byte {
	buf := make([]byte, 8192)
	x := uint64(seed+1)*0x9e3779b97f4a7c15 ^ uint64(version+1)*0xbf58476d1ce4e5b9 ^ 0x94d049bb133111eb
	for off := 0; off < len(buf); off += 8 {
		x ^= x >> 12
		x ^= x << 25
		x ^= x >> 27
		v := x * 0x2545f4914f6cdd1d
		for b := 0; b < 8 && off+b < len(buf); b++ {
			buf[off+b] = byte(v >> (8 * b))
		}
	}
	return buf
}

// TestCachedFlushSurvivesRotatedMutableValueLogPruneAndMaintenanceFence
// reproduces tree-db/treedb#399: value_vlog segments referenced by unflushed
// mutable or queued memtable pointers must stay protected in ValueLogInUsePaths
// after size-triggered or maintenance-fence lane rotation so retained prune and
// fenced CompactStorage cannot zombie them before flush publishes to backend.
func TestCachedFlushSurvivesRotatedMutableValueLogPruneAndMaintenanceFence(t *testing.T) {
	t.Run("size_rotation_while_mutable", func(t *testing.T) {
		db, _, _ := openProducerRegistrationTestDB(t)
		ctx := context.Background()

		// Write enough 8 KiB incompressible values to rotate 64 KiB value_vlog
		// segments multiple times while keeping the mutable memtable well below
		// FlushThreshold (4 MiB).
		expected := make(map[string][]byte, 32)
		for i := 0; i < 32; i++ {
			k := fmt.Sprintf("batch-k-%04d", i)
			v := makeProducerRegPayload(i, 1)
			b := db.NewBatch()
			if err := b.Set([]byte(k), v); err != nil {
				_ = b.Close()
				t.Fatalf("batch Set %s: %v", k, err)
			}
			if err := b.Write(); err != nil {
				_ = b.Close()
				t.Fatalf("batch Write %s: %v", k, err)
			}
			_ = b.Close()
			expected[k] = v
		}

		// Confirm multiple value_vlog segments were created and rotated while
		// entries remain buffered in mutable shards.
		if got := db.mutableBytes.Load(); got == 0 {
			t.Fatalf("expected non-empty mutable shards before prune, got mutableBytes=0")
		}
		if err := db.PruneRetainedValueLogsForMaintenanceContext(ctx); err != nil {
			t.Fatalf("PruneRetainedValueLogsForMaintenanceContext: %v", err)
		}

		// Flushing mutable memtables to backend must succeed without
		// "was not registered by its producer".
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint after prune failed: %v", err)
		}
		if bgErr := db.backgroundError(); bgErr != nil {
			t.Fatalf("unexpected background flush error: %v", bgErr)
		}

		for k, want := range expected {
			got, err := db.Get([]byte(k))
			if err != nil {
				t.Fatalf("Get(%q): %v", k, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("Get(%q) value mismatch", k)
			}
		}

		// Verify no retention leak: after flushing and overwriting all keys so
		// earlier segments are dead, maintenance prune can reclaim them.
		for round := 2; round <= 4; round++ {
			b := db.NewBatch()
			for i := 0; i < 32; i++ {
				k := fmt.Sprintf("batch-k-%04d", i)
				v := makeProducerRegPayload(i, round)
				if err := b.Set([]byte(k), v); err != nil {
					_ = b.Close()
					t.Fatalf("overwrite Set %s: %v", k, err)
				}
				expected[k] = v
			}
			if err := b.Write(); err != nil {
				_ = b.Close()
				t.Fatalf("overwrite Write round %d: %v", round, err)
			}
			_ = b.Close()
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint after overwrites: %v", err)
		}
		finishFence, err := db.BeginValueLogMaintenanceFence(ctx)
		if err != nil {
			t.Fatalf("BeginValueLogMaintenanceFence: %v", err)
		}
		defer finishFence()
		inUseAfterFlush := db.ValueLogInUsePaths()
		if len(inUseAfterFlush) != 1 {
			t.Fatalf("expected only current active segment in ValueLogInUsePaths after Checkpoint+fence, got %d: %v", len(inUseAfterFlush), inUseAfterFlush)
		}
	})

	t.Run("maintenance_fence_rotation_with_unflushed_mutable", func(t *testing.T) {
		db, _, _ := openProducerRegistrationTestDB(t)
		ctx := context.Background()

		// Seed + checkpoint + rotate once so the next write lands on a fresh
		// segment that is NOT yet referenced anywhere in the backend index.
		if err := db.Set([]byte("seed"), makeProducerRegPayload(999, 1)); err != nil {
			t.Fatalf("seed Set: %v", err)
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("initial Checkpoint: %v", err)
		}
		finishPreFence, err := db.BeginValueLogMaintenanceFence(ctx)
		if err != nil {
			t.Fatalf("pre-fence BeginValueLogMaintenanceFence: %v", err)
		}
		finishPreFence()

		// Simulate a concurrent write landing after CompactStorage's initial
		// Checkpoint and before BeginValueLogMaintenanceFence acquires writeMu.
		k := []byte("raced-key")
		want := makeProducerRegPayload(42, 1)
		b := db.NewBatch()
		if err := b.Set(k, want); err != nil {
			_ = b.Close()
			t.Fatalf("batch Set: %v", err)
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("batch Write: %v", err)
		}
		_ = b.Close()

		// BeginValueLogMaintenanceFence rotates lane 0 off the segment holding
		// raced-key's ValuePtr, while raced-key is still unflushed in mutableShards.
		finishFence, err := db.BeginValueLogMaintenanceFence(ctx)
		if err != nil {
			t.Fatalf("BeginValueLogMaintenanceFence: %v", err)
		}
		pruneErr := db.PruneRetainedValueLogsForMaintenanceContext(ctx)
		finishFence()
		if pruneErr != nil {
			t.Fatalf("PruneRetainedValueLogsForMaintenanceContext: %v", pruneErr)
		}

		// Subsequent Checkpoint flushes raced-key to backend.
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint after fenced prune failed: %v", err)
		}
		if bgErr := db.backgroundError(); bgErr != nil {
			t.Fatalf("unexpected background flush error: %v", bgErr)
		}
		got, err := db.Get(k)
		if err != nil {
			t.Fatalf("Get(%q): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) value mismatch", k)
		}
	})

	t.Run("single_key_set_rotation_and_queue_handoff", func(t *testing.T) {
		db, _, _ := openProducerRegistrationTestDB(t)
		ctx := context.Background()

		expected := make(map[string][]byte, 24)
		for i := 0; i < 24; i++ {
			k := fmt.Sprintf("set-k-%04d", i)
			v := makeProducerRegPayload(100+i, 1)
			if err := db.Set([]byte(k), v); err != nil {
				t.Fatalf("Set %s: %v", k, err)
			}
			expected[k] = v
		}

		// Rotate mutable shards into db.queue without triggering a flush so the
		// rotated-out value_vlog segments must survive the mutable->queue handoff.
		db.mu.Lock()
		rotErr := db.rotateMemtableLocked(false)
		db.mu.Unlock()
		if rotErr != nil {
			t.Fatalf("rotateMemtableLocked: %v", rotErr)
		}

		if err := db.PruneRetainedValueLogsForMaintenanceContext(ctx); err != nil {
			t.Fatalf("PruneRetainedValueLogsForMaintenanceContext: %v", err)
		}
		if err := db.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint after queued prune failed (err=%q): %v", err.Error(), err)
		}
		if bgErr := db.backgroundError(); bgErr != nil {
			if strings.Contains(bgErr.Error(), "was not registered by its producer") {
				t.Fatalf("reproduced #399 producer registration failure: %v", bgErr)
			}
			t.Fatalf("unexpected background flush error: %v", bgErr)
		}
		for k, want := range expected {
			got, err := db.Get([]byte(k))
			if err != nil {
				t.Fatalf("Get(%q): %v", k, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("Get(%q) value mismatch", k)
			}
		}
	})

	t.Run("in_flight_pin_protects_rotated_segment_before_shard_apply", func(t *testing.T) {
		db, _, _ := openProducerRegistrationTestDB(t)
		ctx := context.Background()

		l := &db.lanes[0]
		var pin inFlightValueLogPin
		ptr, retainPath, err := db.appendValueLogOneRawPinned(l, 0, nil, db.nextRID.Add(1), makeProducerRegPayload(77, 1), journalDurabilityNone, &pin)
		if err != nil {
			t.Fatalf("appendValueLogOneRawPinned: %v", err)
		}
		defer pin.Release()
		if retainPath != "" {
			db.markValueLogRetain(retainPath)
		}
		segPath := db.valueLogPathForFileID(ptr.FileID)
		if segPath == "" {
			t.Fatalf("expected non-empty segment path for fileID=%d", ptr.FileID)
		}

		// Rotate the lane away from segPath before the pointer is inserted into
		// any mutable shard (simulating a concurrent writer rotating the lane
		// while another writer is between appendValueLog and shard.mu.Lock()).
		l.vlogMu.Lock()
		rotErr := db.rotateValueLogMuHeld(l)
		l.vlogMu.Unlock()
		if rotErr != nil {
			t.Fatalf("rotateValueLogMuHeld: %v", rotErr)
		}

		found := false
		for _, p := range db.ValueLogInUsePaths() {
			if p == segPath {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected rotated in-flight segment %q in ValueLogInUsePaths(), got %v", segPath, db.ValueLogInUsePaths())
		}
		if err := db.PruneRetainedValueLogsForMaintenanceContext(ctx); err != nil {
			t.Fatalf("PruneRetainedValueLogsForMaintenanceContext: %v", err)
		}

		// Once released without referencing in a shard, segPath is no longer in-use.
		pin.Release()
		for _, p := range db.ValueLogInUsePaths() {
			if p == segPath {
				t.Fatalf("expected released in-flight segment %q to leave ValueLogInUsePaths()", segPath)
			}
		}
	})
}
