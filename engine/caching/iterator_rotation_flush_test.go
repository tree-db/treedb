package caching

import (
	"fmt"
	"testing"
	"time"
)

func TestIteratorRotation_TriggersBackgroundFlushWhenQueueAlreadyHasWork(t *testing.T) {
	backend := NewMockBackend()
	db, err := Open(t.TempDir(), backend, Options{
		DisableWAL:     true,
		AllowUnsafe:    true,
		FlushThreshold: 1 << 30,
		MemtableShards: 1,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	const iters = 64
	for i := 0; i < iters; i++ {
		key := []byte(fmt.Sprintf("k-%03d", i))
		if err := db.Set(key, []byte("v")); err != nil {
			t.Fatalf("set %d: %v", i, err)
		}
		it, err := db.Iterator(nil, nil)
		if err != nil {
			t.Fatalf("iterator %d: %v", i, err)
		}
		if err := it.Close(); err != nil {
			t.Fatalf("iterator close %d: %v", i, err)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		db.mu.RLock()
		queueLen := len(db.queue)
		db.mu.RUnlock()
		if queueLen <= 8 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("queue len stayed high after iterator-triggered rotations: got=%d want<=8", queueLen)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestIteratorRotation_EnqueuesOnlyNonEmptyShards(t *testing.T) {
	backend := NewMockBackend()
	db, err := Open(t.TempDir(), backend, Options{
		DisableWAL:     true,
		AllowUnsafe:    true,
		FlushThreshold: 1 << 30,
		MemtableShards: 16,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if err := db.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("set: %v", err)
	}

	it, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("iterator: %v", err)
	}
	if err := it.Close(); err != nil {
		t.Fatalf("iterator close: %v", err)
	}

	db.mu.RLock()
	queueLen := len(db.queue)
	queueShardLen := len(db.queueShardIDs)
	queueBacklog := db.queueBacklogBytes.Load()
	db.mu.RUnlock()

	if queueLen != 1 {
		t.Fatalf("queue len after single-key iterator rotation=%d want=1", queueLen)
	}
	if queueShardLen != 1 {
		t.Fatalf("queue shard ids len=%d want=1", queueShardLen)
	}
	if queueBacklog <= 0 {
		t.Fatalf("queue backlog bytes=%d want >0", queueBacklog)
	}
}

func TestRotateWithCapacity_EnqueuesOnlyNonEmptyShards(t *testing.T) {
	backend := NewMockBackend()
	db, err := Open(t.TempDir(), backend, Options{
		DisableWAL:     true,
		AllowUnsafe:    true,
		FlushThreshold: 1 << 30,
		MemtableShards: 16,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if err := db.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("set: %v", err)
	}

	db.mu.Lock()
	if err := db.rotateMemtableLockedWithCapacity(false, db.memtableCap); err != nil {
		db.mu.Unlock()
		t.Fatalf("rotate with capacity: %v", err)
	}
	queueLen := len(db.queue)
	queueShardLen := len(db.queueShardIDs)
	queueBacklog := db.queueBacklogBytes.Load()
	db.mu.Unlock()

	if queueLen != 1 {
		t.Fatalf("queue len after single-key rotate with capacity=%d want=1", queueLen)
	}
	if queueShardLen != 1 {
		t.Fatalf("queue shard ids len=%d want=1", queueShardLen)
	}
	if queueBacklog <= 0 {
		t.Fatalf("queue backlog bytes=%d want >0", queueBacklog)
	}
}

func TestRangeIteratorTriggersBackgroundFlushForMultiShardQueue(t *testing.T) {
	backend := NewMockBackend()
	db, err := Open(t.TempDir(), backend, Options{
		AllowUnsafe:    true,
		DisableWAL:     true,
		FlushThreshold: 1 << 30, // prevent size-based flush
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

	// Write enough distinct keys to populate >1 hash-sharded mutable memtable.
	for i := 0; i < 64; i++ {
		k := []byte(fmt.Sprintf("tenant/k/%04d", i))
		if err := db.Set(k, []byte("val")); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
	}

	// Case 1: AcquireSnapshot rotates all non-empty shards into db.queue without
	// triggering a background flush; then Iterator() sees queueLen > 1 and
	// kicks flushLoop so the multi-shard queue drains into the backend.
	db.mu.Lock()
	if err := db.rotateMemtableLockedForIterator(minMemtablePrealloc); err != nil {
		db.mu.Unlock()
		t.Fatalf("rotateMemtableLockedForIterator: %v", err)
	}
	qBefore := len(db.queue)
	db.mu.Unlock()
	if qBefore <= 1 {
		t.Fatalf("expected >1 queued shards after multi-shard rotation, got %d", qBefore)
	}

	it, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	count := 0
	for ; it.Valid(); it.Next() {
		count++
	}
	if err := it.Close(); err != nil {
		t.Fatalf("it.Close: %v", err)
	}
	if count != 64 {
		t.Fatalf("count = %d, want 64", count)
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
		t.Fatalf("expected background flush to drain multi-shard queue after Iterator(), got len(db.queue)=%d", qLen)
	}

	// Case 2: Fresh writes across >1 mutable shards rotated directly by Iterator().
	for i := 64; i < 128; i++ {
		k := []byte(fmt.Sprintf("tenant/k/%04d", i))
		if err := db.Set(k, []byte("val2")); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
	}
	it2, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator 2: %v", err)
	}
	if err := it2.Close(); err != nil {
		t.Fatalf("it2.Close: %v", err)
	}
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		db.mu.RLock()
		qLen = len(db.queue)
		db.mu.RUnlock()
		if qLen == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	db.mu.RLock()
	qLen = len(db.queue)
	db.mu.RUnlock()
	if qLen != 0 {
		t.Fatalf("expected direct Iterator() multi-shard rotation to drain db.queue, got len(db.queue)=%d", qLen)
	}
}
