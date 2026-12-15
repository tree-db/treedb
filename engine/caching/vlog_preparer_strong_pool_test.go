package caching

import (
	"fmt"
	"runtime"
	"testing"

	"treedb.dev/internal/memtable"
	"treedb.dev/internal/valuelog"
)

func TestVlogFramePreparerStrongPool_ZeroAllocAcrossGCAndDrain(t *testing.T) {
	drainVlogFramePreparerStrongPool()
	t.Cleanup(func() { drainVlogFramePreparerStrongPool() })

	prep := getVlogFramePreparer()
	prep.SetBlockCompression(valuelog.BlockCodecLZ4, true)
	putVlogFramePreparer(prep)

	if got := vlogFramePreparerStrongCount.Load(); got != 1 {
		t.Fatalf("strong count=%d, want 1", got)
	}

	runtime.GC()
	runtime.GC()

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	reused := getVlogFramePreparer()
	runtime.ReadMemStats(&after)
	putVlogFramePreparer(reused)

	if after.Mallocs-before.Mallocs != 0 {
		t.Fatalf("first post-GC getVlogFramePreparer() mallocs=%d, want 0", after.Mallocs-before.Mallocs)
	}
	if reused != prep {
		t.Fatalf("expected post-GC getVlogFramePreparer() to reuse strong-pooled preparer")
	}

	// Bounded cap check: returning >max preparers must cap strong retention.
	const total = vlogFramePreparerStrongPoolMax * 2
	preps := make([]*valuelog.FramePreparer, total)
	for i := range preps {
		preps[i] = valuelog.NewFramePreparer()
	}
	for _, p := range preps {
		putVlogFramePreparer(p)
	}
	if got := vlogFramePreparerStrongCount.Load(); got > vlogFramePreparerStrongPoolMax {
		t.Fatalf("strong count=%d exceeds cap=%d", got, vlogFramePreparerStrongPoolMax)
	}

	drained := drainVlogFramePreparerStrongPool()
	if drained != vlogFramePreparerStrongPoolMax {
		t.Fatalf("drained=%d, want %d", drained, vlogFramePreparerStrongPoolMax)
	}
	if got := vlogFramePreparerStrongCount.Load(); got != 0 {
		t.Fatalf("strong count after drain=%d, want 0", got)
	}
}

func TestTrimSparseAppendOnlyMutableShards_SkipsActiveNonSparseShardAndAlignsPow2(t *testing.T) {
	t.Run("active_non_sparse_skipped_on_flush_trimmed_on_checkpoint", func(t *testing.T) {
		var db DB
		db.storeMemtableMode(memtable.ModeAppendOnly)
		db.memtableCap = 64 << 20
		db.mutableShards = make([]memShard, 1)

		// 32768-entry capacity with 6000 live entries (~5.4x < 8x): active shard,
		// must NOT be prematurely shrunk on non-checkpoint background flushes.
		mt := memtable.NewAppendOnlyWithCapacityEstimatedEntryBytes(32768*appendOnlyEstimatedBytesPerEntryDefault, appendOnlyEstimatedBytesPerEntryDefault)
		for i := 0; i < 6000; i++ {
			mt.Set([]byte(fmt.Sprintf("k-%06d", i)), []byte("v"))
		}
		before := mt.EntryBackingBytes()
		db.mutableShards[0].mem = mt

		db.trimRetainedArenasAfterFlush(false)
		if got := mt.EntryBackingBytes(); got != before {
			t.Fatalf("non-checkpoint flush trimmed active shard: before=%d after=%d", before, got)
		}

		// Checkpoint flush still trims the shard cleanly.
		db.trimRetainedArenasAfterFlush(true)
		if got := mt.EntryBackingBytes(); got >= before {
			t.Fatalf("checkpoint flush did not trim shard: before=%d after=%d", before, got)
		}
	})

	t.Run("sparse_target_aligned_to_pow2_pool_class", func(t *testing.T) {
		target := appendOnlySparseMutableTrimTargetEntries(1024, appendOnlyIdleMutableRetainCapacity, appendOnlyEstimatedBytesPerEntryDefault)
		if target != 8192 {
			t.Fatalf("target=%d, want pow2 class 8192", target)
		}
		if target*appendOnlyEntryStructBytes > appendOnlyIdleMutableRetainCapacity {
			t.Fatalf("target backing bytes=%d exceeds idle cap=%d", target*appendOnlyEntryStructBytes, appendOnlyIdleMutableRetainCapacity)
		}
		// When minTarget fits in retainCapacity in backing-byte units (8000+2000=10000
		// -> 480000 B <= 512 KiB) but next pow2 (16384 -> 768 KiB) exceeds it, keep exact target.
		exact := appendOnlySparseMutableTrimTargetEntries(8000, appendOnlyIdleMutableRetainCapacity, appendOnlyEstimatedBytesPerEntryDefault)
		if exact != 10000 {
			t.Fatalf("exact target=%d, want 10000 (within 512 KiB byte budget)", exact)
		}
		// Never round above the 131072-slot entry pool limit where reuse is impossible.
		abovePool := appendOnlySparseMutableTrimTargetEntries(104859, 0, appendOnlyEstimatedBytesPerEntryDefault)
		if abovePool != 131073 {
			t.Fatalf("above-pool target=%d, want exact 131073", abovePool)
		}
	})
}
