package caching

import (
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
)

type nonCOWDeferredCleanupTestBackend struct {
	BackendDB
	checkpointCalls           atomic.Int64
	checkpointWithoutCalls    atomic.Int64
	checkpointImmediateCalls  atomic.Int64
	prepareCoveredPrefixCalls atomic.Int64
	cleanupCoveredPrefixCalls atomic.Int64
}

func (b *nonCOWDeferredCleanupTestBackend) Checkpoint() error {
	b.checkpointCalls.Add(1)
	return nil
}

func (b *nonCOWDeferredCleanupTestBackend) CheckpointWithoutCommandWALCleanup() error {
	b.checkpointWithoutCalls.Add(1)
	return nil
}

func (b *nonCOWDeferredCleanupTestBackend) CheckpointForImmediateCommandWALCleanup() error {
	b.checkpointImmediateCalls.Add(1)
	return nil
}

func (b *nonCOWDeferredCleanupTestBackend) PrepareCommandWALCoveredPrefixCleanup() (bool, error) {
	b.prepareCoveredPrefixCalls.Add(1)
	return false, nil
}

func (b *nonCOWDeferredCleanupTestBackend) CleanupCommandWALCoveredPrefix() (bool, error) {
	b.cleanupCoveredPrefixCalls.Add(1)
	return true, nil
}

func TestNonCOWCheckpointDeferringCommandWALCleanupSkipsInnerCleanup(t *testing.T) {
	for _, tc := range []struct {
		name           string
		writeBeforeRun bool
	}{
		{name: "dirty-mutable", writeBeforeRun: true},
		{name: "empty-queue-fast-path", writeBeforeRun: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := &nonCOWDeferredCleanupTestBackend{BackendDB: NewMockBackend()}
			cache, err := Open(t.TempDir(), backend, Options{
				ExternalCommandWAL: true,
				RelaxedSync:        true,
				AllowUnsafe:        true,
			})
			if err != nil {
				t.Fatalf("open cache: %v", err)
			}
			defer func() { _ = cache.Close() }()

			var nextLSN atomic.Uint64
			cache.SetCommandWALCheckpointPublishHook(func(bool) (uint64, []backenddb.CommandWALLSNRange, error) {
				lsn := nextLSN.Add(1)
				return lsn, []backenddb.CommandWALLSNRange{{First: lsn, Last: lsn}}, nil
			})
			var cleanupHookCalls atomic.Int64
			cache.SetCommandWALCheckpointCleanupHook(func(bool) error {
				cleanupHookCalls.Add(1)
				return nil
			})

			if tc.writeBeforeRun {
				if err := cache.SetAfterCommandWALAppend([]byte("k1"), []byte("v1"), func() error { return nil }); err != nil {
					t.Fatalf("Set: %v", err)
				}
			}

			// Deferred checkpoint (used by engine/kv public Checkpoint) must use
			// CheckpointForImmediateCommandWALCleanup and skip the inner cleanup hook
			// so the caller performs the single authoritative command-WAL cleanup.
			if err := cache.CheckpointDeferringCommandWALCleanup(); err != nil {
				t.Fatalf("CheckpointDeferringCommandWALCleanup: %v", err)
			}
			if got := backend.checkpointImmediateCalls.Load(); got != 1 {
				t.Fatalf("CheckpointForImmediateCommandWALCleanup calls=%d, want 1", got)
			}
			if got := backend.checkpointCalls.Load(); got != 0 {
				t.Fatalf("Checkpoint calls=%d, want 0", got)
			}
			if got := backend.checkpointWithoutCalls.Load(); got != 0 {
				t.Fatalf("CheckpointWithoutCommandWALCleanup calls=%d, want 0", got)
			}
			if got := cleanupHookCalls.Load(); got != 0 {
				t.Fatalf("inner cleanupHook calls=%d, want 0 when deferred", got)
			}

			// Direct explicit Checkpoint() without deferral must call
			// CheckpointWithoutCommandWALCleanup and run cleanupHook exactly once.
			if tc.writeBeforeRun {
				if err := cache.SetAfterCommandWALAppend([]byte("k2"), []byte("v2"), func() error { return nil }); err != nil {
					t.Fatalf("Set k2: %v", err)
				}
			}
			if err := cache.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}
			if got := backend.checkpointWithoutCalls.Load(); got != 1 {
				t.Fatalf("CheckpointWithoutCommandWALCleanup calls=%d, want 1", got)
			}
			if got := backend.checkpointCalls.Load(); got != 0 {
				t.Fatalf("Checkpoint calls=%d, want 0", got)
			}
			if got := cleanupHookCalls.Load(); got != 1 {
				t.Fatalf("cleanupHook calls=%d, want 1", got)
			}
		})
	}
}
