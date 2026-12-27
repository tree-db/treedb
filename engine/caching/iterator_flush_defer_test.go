package caching

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

type deferredCleanupTestBackend struct {
	*MockBackend
	cleanupCalls atomic.Int32
}

func (b *deferredCleanupTestBackend) PrepareCommandWALCoveredPrefixCleanup() (bool, error) {
	return true, nil
}

func (b *deferredCleanupTestBackend) CleanupCommandWALCoveredPrefix() (bool, error) {
	b.cleanupCalls.Add(1)
	return true, nil
}

func TestRangeIteratorDefersMultiShardFlushUntilClose(t *testing.T) {
	backend := NewMockBackend()
	db, err := Open(t.TempDir(), backend, Options{
		AllowUnsafe:    true,
		DisableWAL:     true,
		FlushThreshold: 1 << 30, // keep backlog well below backpressure
		MemtableShards: 4,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	for i := 0; i < 64; i++ {
		k := []byte(fmt.Sprintf("defer/k/%04d", i))
		if err := db.Set(k, []byte("val")); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
	}

	it, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}

	// While the range iterator is open and backlog is below backpressure, the
	// opportunistic multi-shard flush should be deferred until Close().
	if db.flushRequested.Load() {
		_ = it.Close()
		t.Fatal("expected range iterator to defer background flush while active")
	}
	count := 0
	for ; it.Valid(); it.Next() {
		count++
	}
	if count != 64 {
		_ = it.Close()
		t.Fatalf("count=%d want 64", count)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("it.Close: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		db.mu.RLock()
		qLen := len(db.queue)
		db.mu.RUnlock()
		if qLen == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	db.mu.RLock()
	qLen := len(db.queue)
	db.mu.RUnlock()
	if qLen != 0 {
		t.Fatalf("expected multi-shard queue to drain after Iterator.Close(), got len(db.queue)=%d", qLen)
	}
}

func TestAutoCheckpointLoop_DefersCommandWALCleanupWhileForegroundIteratorActive(t *testing.T) {
	backend := &deferredCleanupTestBackend{MockBackend: NewMockBackend()}
	db, err := Open(t.TempDir(), backend, Options{
		AllowUnsafe: true,
		DisableWAL:  true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	db.StartAutoCheckpoint(0, 0, 10*time.Second)

	// Hold an active foreground iterator lease.
	it, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}

	db.requestCommandWALCleanup()

	// Cleanup must stay deferred while the foreground iterator is active.
	time.Sleep(60 * time.Millisecond)
	if got := backend.cleanupCalls.Load(); got != 0 {
		_ = it.Close()
		t.Fatalf("command-WAL cleanup ran %d time(s) while foreground iterator was active", got)
	}

	if err := it.Close(); err != nil {
		t.Fatalf("it.Close: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if backend.cleanupCalls.Load() > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := backend.cleanupCalls.Load(); got == 0 {
		t.Fatal("expected deferred command-WAL cleanup to run after foreground iterator closed")
	}
}
