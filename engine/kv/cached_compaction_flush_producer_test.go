package kv

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func makeCachedCompactionProducerPayload(keyIdx, version uint64) []byte {
	buf := make([]byte, 4096)
	x := (keyIdx+1)*0x9e3779b97f4a7c15 ^ (version+1)*0xbf58476d1ce4e5b9 ^ 0x94d049bb133111eb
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

// The cache can join a single backend error with a nil refresh error.
// Never retry a multi-cause failure, even if one cause is a stale audit.
func onlyProducerAuditStale(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		causes := joined.Unwrap()
		return len(causes) == 1 && onlyProducerAuditStale(causes[0])
	}
	if inner := errors.Unwrap(err); inner != nil {
		return onlyProducerAuditStale(inner)
	}
	return err == ErrCompactStorageAuditStale
}

// A full audit can lose both revalidation attempts when a writer rotates
// segments. Require a successful strict pass. Each completed write batch
// permits at most one more attempt and cannot mask other maintenance errors.
func compactDuringProducerWrites(completed *atomic.Uint32, compact func() error) error {
	lastRetry := completed.Load()
	for {
		err := compact()
		if !onlyProducerAuditStale(err) {
			return err
		}
		progress := completed.Load()
		if progress == lastRetry {
			return err
		}
		lastRetry = progress
	}
}

func TestCompactDuringProducerWrites(t *testing.T) {
	mixed := errors.Join(ErrCompactStorageAuditStale, errors.New("producer registration failed"))
	for _, tc := range []struct {
		name   string
		first  error
		second error
		want   error
		calls  int
	}{
		{"fresh_audit", errors.Join(ErrCompactStorageAuditStale), nil, nil, 2},
		{"persistent_stale", ErrCompactStorageAuditStale, ErrCompactStorageAuditStale, ErrCompactStorageAuditStale, 2},
		{"mixed_error", mixed, nil, mixed, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var completed atomic.Uint32
			calls := 0
			err := compactDuringProducerWrites(&completed, func() error {
				calls++
				if calls == 1 {
					completed.Add(1)
					return tc.first
				}
				return tc.second
			})
			if err != tc.want || calls != tc.calls {
				t.Fatalf("got %v after %d calls, want %v after %d", err, calls, tc.want, tc.calls)
			}
		})
	}
}

// TestCachedCompactionConcurrentWritesFlushProducerRegistration reproduces the
// kv_cached_plain_continuous scenario from tree-db/treedb#399: continuous
// overwrite/delete batches with small rotated value_vlog segments running
// concurrently with background storage compaction and explicit CompactStorage.
func TestCachedCompactionConcurrentWritesFlushProducerRegistration(t *testing.T) {
	dir := t.TempDir()
	newOpts := func(forReopen bool) Options {
		opts := OptionsForEmbedded(ProfileCommandWALRelaxed, dir)
		opts.IndexOuterLeavesInValueLog = true
		opts.JournalLanes = 1
		opts.ChunkSize = 256 << 10
		opts.FlushThreshold = 256 << 10
		opts.WALMaxSegmentBytes = 256 << 10
		opts.CommandWALSegmentTargetBytes = 256 << 10
		opts.BackgroundIndexVacuumInterval = -1
		opts.ValueLog.PointerThreshold = 256
		opts.ValueLog.ForcePointers = true
		opts.ValueLog.Compression = ValueLogCompressionBlock
		opts.ValueLog.BlockCodec = ValueLogBlockLZ4
		opts.ValueLog.Generational.Policy = ValueLogGenerationHotWarmCold
		opts.ValueLog.Generational.LeafSegmentTargetBytes = 256 << 10
		opts.ValueLog.Generational.HotSegmentTargetBytes = 64 << 10
		opts.ValueLog.Generational.WarmSegmentTargetBytes = 64 << 10
		opts.ValueLog.Generational.ColdSegmentTargetBytes = 64 << 10
		if forReopen {
			opts.BackgroundStorageCompactionInterval = -1
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
		} else {
			opts.BackgroundStorageCompactionInterval = 100 * time.Millisecond
			opts.BackgroundCheckpointInterval = 250 * time.Millisecond
			opts.BackgroundCheckpointIdleDuration = 100 * time.Millisecond
		}
		return opts
	}

	db, err := Open(newOpts(false))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	const initialKeys = 192
	expected := make(map[string][]byte, initialKeys)
	rng := rand.New(rand.NewSource(399))

	// Seed initial keys across multiple rotated value_vlog segments.
	for start := 0; start < initialKeys; start += 24 {
		b := db.NewBatch()
		for i := start; i < start+24 && i < initialKeys; i++ {
			k := fmt.Sprintf("k-%05d", i)
			v := makeCachedCompactionProducerPayload(uint64(i), 1)
			if err := b.Set([]byte(k), v); err != nil {
				_ = b.Close()
				t.Fatalf("seed Set %s: %v", k, err)
			}
			expected[k] = v
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			t.Fatalf("seed Write: %v", err)
		}
		_ = b.Close()
	}

	// Run explicit CompactStorage passes concurrently with continuous
	// overwrite/delete batches so writes routinely race between
	// checkpointContextNoAutoVacuum and BeginValueLogMaintenanceFence AND
	// rotate value_vlog segments while buffered in mutable shards.
	var completed atomic.Uint32
	var stop atomic.Bool
	var compactErr atomic.Value
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ctx := context.Background()
		for i := 0; i < 6 && !stop.Load(); i++ {
			err := compactDuringProducerWrites(&completed, func() error {
				_, err := db.CompactStorage(ctx, CompactStorageOptions{Mode: CompactStorageFull})
				return err
			})
			if err != nil {
				compactErr.Store(err)
				stop.Store(true)
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
	}()

	var version uint64 = 2
	for round := 0; round < 36 && !stop.Load(); round++ {
		b := db.NewBatch()
		for j := 0; j < 20; j++ {
			idx := rng.Intn(initialKeys)
			k := fmt.Sprintf("k-%05d", idx)
			v := makeCachedCompactionProducerPayload(uint64(idx), version)
			version++
			if err := b.Set([]byte(k), v); err != nil {
				_ = b.Close()
				stop.Store(true)
				wg.Wait()
				t.Fatalf("round %d Set %s: %v", round, k, err)
			}
			expected[k] = v
		}
		for j := 0; j < 2; j++ {
			idx := rng.Intn(initialKeys)
			k := fmt.Sprintf("k-%05d", idx)
			if err := b.Delete([]byte(k)); err != nil {
				_ = b.Close()
				stop.Store(true)
				wg.Wait()
				t.Fatalf("round %d Delete %s: %v", round, k, err)
			}
			delete(expected, k)
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			stop.Store(true)
			wg.Wait()
			t.Fatalf("round %d Write: %v", round, err)
		}
		_ = b.Close()
		completed.Add(1)
		time.Sleep(20 * time.Millisecond)
	}
	// Let all six full passes finish even if the writer finishes first.
	wg.Wait()

	if v := compactErr.Load(); v != nil {
		t.Fatalf("concurrent CompactStorage failed: %v", v.(error))
	}
	// After foreground writes stop, require a strict audit without retries.
	if _, err := db.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
		t.Fatalf("final CompactStorage failed: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("final Checkpoint failed: %v", err)
	}
	if st := db.Stats(); st["treedb.cache.last_bg_err"] != "" {
		t.Fatalf("unexpected cached background error: %q", st["treedb.cache.last_bg_err"])
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	closed = true

	reopened, err := Open(newOpts(true))
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	it, err := reopened.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("reopen Iterator: %v", err)
	}
	defer func() { _ = it.Close() }()
	seen := 0
	for it.Valid() {
		k := string(it.Key())
		want, ok := expected[k]
		if !ok {
			t.Fatalf("unexpected key %q after reopen", k)
		}
		if !bytes.Equal(it.Value(), want) {
			t.Fatalf("value mismatch for key %q after reopen", k)
		}
		seen++
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("reopen Iterator error: %v", err)
	}
	if seen != len(expected) {
		t.Fatalf("reopen key count=%d want=%d", seen, len(expected))
	}
}
