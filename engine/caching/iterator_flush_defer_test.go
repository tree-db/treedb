package caching

import (
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/transactionowner"
)

type deferredCleanupTestBackend struct {
	*MockBackend
	cleanupCalls     atomic.Int32
	incompleteFirstN atomic.Int32
}

func (b *deferredCleanupTestBackend) PrepareCommandWALCoveredPrefixCleanup() (bool, error) {
	return true, nil
}

func (b *deferredCleanupTestBackend) CleanupCommandWALCoveredPrefix() (bool, error) {
	n := b.cleanupCalls.Add(1)
	if n <= b.incompleteFirstN.Load() {
		return false, nil
	}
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

func TestAutoCheckpointLoop_DefersCommandWALCleanupOnSizeModeWriteNotification(t *testing.T) {
	backend := &deferredCleanupTestBackend{MockBackend: NewMockBackend()}
	db, err := Open(t.TempDir(), backend, Options{
		AllowUnsafe:        true,
		ExternalCommandWAL: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	var currentWALBytes atomic.Int64
	currentWALBytes.Store(4 << 20)
	db.SetAutoCheckpointWALBytesHooks(func() int64 { return currentWALBytes.Load() }, nil)
	db.StartAutoCheckpoint(0, 64<<20, 10*time.Second)

	// Hold an active foreground iterator lease.
	it, err := db.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}

	// Mark pending command-WAL cleanup and trigger below-threshold size-mode
	// write notifications while the iterator is open.
	db.requestCommandWALCleanup()
	db.noteAutoCheckpointWALGrowth(4 << 20)
	currentWALBytes.Store(8 << 20)
	db.noteAutoCheckpointWALGrowth(8 << 20)

	time.Sleep(80 * time.Millisecond)
	if got := backend.cleanupCalls.Load(); got != 0 {
		_ = it.Close()
		t.Fatalf("size-mode write notification ran command-WAL cleanup %d time(s) while iterator was active", got)
	}
	if !db.commandWALCleanupPending.Load() {
		_ = it.Close()
		t.Fatal("expected commandWALCleanupPending to remain latched while deferred")
	}

	// Zero-byte path in maybeAutoCheckpoint must also defer without consuming
	// the pending bit while an iterator is active.
	currentWALBytes.Store(0)
	if deferred := db.maybeAutoCheckpoint(64<<20, autoCheckpointModeSize); !deferred {
		_ = it.Close()
		t.Fatal("expected zero-byte maybeAutoCheckpoint path to report cleanupDeferred=true")
	}
	if got := backend.cleanupCalls.Load(); got != 0 || !db.commandWALCleanupPending.Load() {
		_ = it.Close()
		t.Fatalf("zero-byte path ran cleanup or cleared pending bit while iterator active: calls=%d pending=%v",
			got, db.commandWALCleanupPending.Load())
	}

	if err := it.Close(); err != nil {
		t.Fatalf("it.Close: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if backend.cleanupCalls.Load() > 0 && !db.commandWALCleanupPending.Load() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := backend.cleanupCalls.Load(); got == 0 {
		t.Fatal("expected deferred command-WAL cleanup retry to run after iterator closed")
	}
}

type cowDeferredCleanupBackend struct {
	*backenddb.DB
	cleanupCalls atomic.Int32
}

func (b *cowDeferredCleanupBackend) CleanupCommandWALCoveredPrefix() (bool, error) {
	b.cleanupCalls.Add(1)
	return true, nil
}

func TestAutoCheckpointLoop_DefersCommandWALCleanupForCOWIterators(t *testing.T) {
	dir := t.TempDir()
	rawBackend, err := backenddb.Open(backenddb.Options{
		Dir:                    filepath.Join(dir, "backend"),
		CommandWAL:             true,
		Durability:             backenddb.DurabilityWALOnRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	owner := transactionowner.New()
	if err := rawBackend.BindPrivateCOWOwner(owner); err != nil {
		_ = rawBackend.Close()
		t.Fatalf("BindPrivateCOWOwner: %v", err)
	}
	backend := &cowDeferredCleanupBackend{DB: rawBackend}
	cache, err := Open(dir, backend, Options{
		TransactionOwner:         owner,
		MemtableMode:             "cow_ordered",
		ExternalCommandWAL:       true,
		MemtableShards:           2,
		FlushThreshold:           1 << 30,
		ValueLogPointerThreshold: 1,
		ValueLogCompression:      uint8(vlogCompressionOff),
	})
	if err != nil {
		_ = rawBackend.Close()
		t.Fatalf("Open COW cache: %v", err)
	}
	if err := rawBackend.BindNativeSemanticBridge(owner, cache); err != nil {
		_ = cache.Close()
		_ = rawBackend.Close()
		t.Fatalf("BindNativeSemanticBridge: %v", err)
	}
	defer func() {
		if !cache.closing.Load() {
			_ = cache.Close()
		}
		_ = rawBackend.Close()
	}()
	if cache.cow == nil {
		t.Fatal("expected COW mode active")
	}

	writeCOWAutoFallbackRaw(t, cache, rawBackend, "v1")

	var currentWALBytes atomic.Int64
	currentWALBytes.Store(4 << 20)
	cache.SetAutoCheckpointWALBytesHooks(func() int64 { return currentWALBytes.Load() }, nil)
	cache.StartAutoCheckpoint(0, 64<<20, 10*time.Second)

	for _, reverse := range []bool{false, true} {
		name := "forward"
		if reverse {
			name = "reverse"
		}
		t.Run(name, func(t *testing.T) {
			beforeCalls := backend.cleanupCalls.Load()
			var (
				it  interface{ Close() error }
				err error
			)
			if reverse {
				it, err = cache.ReverseIterator(nil, nil)
			} else {
				it, err = cache.Iterator(nil, nil)
			}
			if err != nil {
				t.Fatalf("open COW %s iterator: %v", name, err)
			}
			if got := cache.activeForegroundIterators.Load(); got != 1 {
				_ = it.Close()
				t.Fatalf("COW %s iterator activeForegroundIterators=%d want 1", name, got)
			}

			cache.requestCommandWALCleanup()
			currentWALBytes.Add(4 << 20)
			cache.noteAutoCheckpointWALGrowth(currentWALBytes.Load())

			time.Sleep(80 * time.Millisecond)
			if got := backend.cleanupCalls.Load(); got != beforeCalls {
				_ = it.Close()
				t.Fatalf("COW %s iterator failed to defer command-WAL cleanup: before=%d after=%d", name, beforeCalls, got)
			}
			if !cache.commandWALCleanupPending.Load() {
				_ = it.Close()
				t.Fatalf("COW %s iterator cleared commandWALCleanupPending while active", name)
			}

			if err := it.Close(); err != nil {
				t.Fatalf("COW %s iterator Close: %v", name, err)
			}
			if got := cache.activeForegroundIterators.Load(); got != 0 {
				t.Fatalf("COW %s iterator Close left activeForegroundIterators=%d want 0", name, got)
			}

			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				if backend.cleanupCalls.Load() > beforeCalls {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			if got := backend.cleanupCalls.Load(); got <= beforeCalls {
				t.Fatalf("expected deferred cleanup after COW %s iterator closed: before=%d after=%d", name, beforeCalls, got)
			}
		})
	}

	// Construction failure after Close must release activeForegroundIterators.
	if err := cache.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := cache.Iterator(nil, nil); err == nil {
		t.Fatal("expected closed COW Iterator to fail")
	}
	if got := cache.activeForegroundIterators.Load(); got != 0 {
		t.Fatalf("failed COW Iterator leaked activeForegroundIterators=%d want 0", got)
	}
}

func TestAutoCheckpointLoop_CommandWALCleanupDeferralBoundedUnderSustainedIterators(t *testing.T) {
	t.Run("age_bound", func(t *testing.T) {
		backend := &deferredCleanupTestBackend{MockBackend: NewMockBackend()}
		db, err := Open(t.TempDir(), backend, Options{
			AllowUnsafe:        true,
			ExternalCommandWAL: true,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}()

		var currentWALBytes atomic.Int64
		currentWALBytes.Store(4 << 20)
		db.SetAutoCheckpointWALBytesHooks(func() int64 { return currentWALBytes.Load() }, nil)
		db.commandWALCleanupDeferTimeoutNanos.Store(int64(100 * time.Millisecond))
		db.StartAutoCheckpoint(0, 64<<20, 10*time.Second)

		// Hold overlapping foreground iterators continuously so activeForegroundIterators
		// never drops to 0.
		it1, err := db.Iterator(nil, nil)
		if err != nil {
			t.Fatalf("Iterator 1: %v", err)
		}
		defer func() { _ = it1.Close() }()

		beforeCompletions := db.commandWALCleanupCompletions.Load()
		db.requestCommandWALCleanup()

		// Initially deferred while age < 100ms.
		time.Sleep(30 * time.Millisecond)
		if got := backend.cleanupCalls.Load(); got != 0 {
			t.Fatalf("expected initial deferral while iterator active, got %d cleanup call(s)", got)
		}

		// Keep overlapping iterators alive past the deferral timeout; bounded retry must run cleanup.
		it2, err := db.Iterator(nil, nil)
		if err != nil {
			t.Fatalf("Iterator 2: %v", err)
		}
		defer func() { _ = it2.Close() }()

		deadline := time.Now().Add(2 * time.Second)
		completed := false
		for time.Now().Before(deadline) {
			if db.commandWALCleanupCompletions.Load() > beforeCompletions {
				completed = true
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if !completed {
			t.Fatalf("expected bounded deferral cleanup completion within deadline; calls=%d completions=%d pending=%v", backend.cleanupCalls.Load(), db.commandWALCleanupCompletions.Load(), db.commandWALCleanupPending.Load())
		}
		if got := backend.cleanupCalls.Load(); got == 0 {
			t.Fatalf("expected bounded deferral to run command-WAL cleanup despite sustained active iterators")
		}
		if db.commandWALCleanupDeferredSince.Load() != nil {
			t.Fatalf("expected deferral timestamp cleared after cleanup completed")
		}
	})

	t.Run("incomplete_attempt_keeps_retry_armed_with_idle_timer_and_active_iterator", func(t *testing.T) {
		backend := &deferredCleanupTestBackend{MockBackend: NewMockBackend()}
		backend.incompleteFirstN.Store(1) // first attempt returns incomplete (retryable pin/stale proof)
		db, err := Open(t.TempDir(), backend, Options{
			AllowUnsafe:        true,
			ExternalCommandWAL: true,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}()

		var currentWALBytes atomic.Int64
		currentWALBytes.Store(4 << 20)
		db.SetAutoCheckpointWALBytesHooks(func() int64 { return currentWALBytes.Load() }, nil)
		it, err := db.Iterator(nil, nil)
		if err != nil {
			t.Fatalf("Iterator: %v", err)
		}
		defer func() { _ = it.Close() }()

		// Use a long deferral timeout (2s) with an already-expired deferral start
		// and latched pending cleanup debt BEFORE starting the worker so an early
		// wake-up cannot observe empty debt and clear commandWALCleanupDeferredSince.
		// Attempt 1 runs immediately; if an incomplete attempt wrongly cleared
		// commandWALCleanupDeferredSince, attempt 2 would be delayed by a second
		// full 2s deferral window instead of completing on the next 250ms retry tick.
		db.commandWALCleanupDeferTimeoutNanos.Store(int64(2 * time.Second))
		expired := time.Now().Add(-3 * time.Second)
		db.commandWALCleanupDeferredSince.Store(&expired)
		db.commandWALCleanupPending.Store(true)
		db.autoCheckpointIdlePending.Store(true)

		beforeCompletions := db.commandWALCleanupCompletions.Load()
		start := time.Now()
		// Periodic checkpoints disabled (interval=0), idle timer active (50ms) so every
		// idle tick re-arms while the foreground iterator stays open. Do NOT call
		// wakeAutoCheckpointWorker(): worker startup runs attempt 1 and the retry
		// timer itself must drive attempt 2.
		db.StartAutoCheckpoint(0, 64<<20, 50*time.Millisecond)

		// Must complete well inside the 2s deferral timeout (within ~1.2s, proving
		// attempt 2 did NOT restart a fresh 2s deferral window after incomplete attempt 1).
		deadline := start.Add(1200 * time.Millisecond)
		completed := false
		for time.Now().Before(deadline) {
			if db.commandWALCleanupCompletions.Load() > beforeCompletions {
				completed = true
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if !completed {
			t.Fatalf("expected incomplete cleanup attempt to complete within deadline despite armed idle timer and active iterator; calls=%d completions=%d pending=%v elapsed=%v", backend.cleanupCalls.Load(), db.commandWALCleanupCompletions.Load(), db.commandWALCleanupPending.Load(), time.Since(start))
		}
		if got := backend.cleanupCalls.Load(); got < 2 {
			t.Fatalf("expected incomplete cleanup attempt to keep deferral deadline and retry immediately despite armed idle timer and active iterator; calls=%d pending=%v elapsed=%v", got, db.commandWALCleanupPending.Load(), time.Since(start))
		}
		if db.commandWALCleanupPending.Load() {
			t.Fatalf("expected commandWALCleanupPending cleared after retry completed")
		}
		if db.commandWALCleanupDeferredSince.Load() != nil {
			t.Fatalf("expected commandWALCleanupDeferredSince cleared after retry completed")
		}
	})

	t.Run("disabled_size_threshold_not_overridden_by_second_start", func(t *testing.T) {
		backend := &deferredCleanupTestBackend{MockBackend: NewMockBackend()}
		db, err := Open(t.TempDir(), backend, Options{
			AllowUnsafe:        true,
			ExternalCommandWAL: true,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}()

		// Large WAL bytes that would exceed a later positive maxWALBytes/2, but the
		// worker is configured with maxWALBytes=0 (size threshold disabled).
		db.SetAutoCheckpointWALBytesHooks(func() int64 { return 64 << 20 }, nil)
		db.commandWALCleanupDeferTimeoutNanos.Store(int64(250 * time.Millisecond))

		// First StartAutoCheckpoint configures the worker with maxWALBytes=0.
		db.StartAutoCheckpoint(5*time.Second, 0, 0)
		// Second StartAutoCheckpoint supplies a positive maxWALBytes, which must NOT
		// override the already-configured worker's disabled size threshold.
		db.StartAutoCheckpoint(5*time.Second, 8<<20, 0)

		it, err := db.Iterator(nil, nil)
		if err != nil {
			t.Fatalf("Iterator: %v", err)
		}
		defer func() { _ = it.Close() }()

		beforeCompletions := db.commandWALCleanupCompletions.Load()
		db.requestCommandWALCleanup()

		// Must remain deferred while age < 250ms despite 64MiB WAL > (8MiB/2).
		time.Sleep(80 * time.Millisecond)
		if got := backend.cleanupCalls.Load(); got != 0 {
			t.Fatalf("expected worker with disabled size threshold to keep deferring before age bound, got %d cleanup call(s)", got)
		}

		// Once the 250ms age bound expires, cleanup must run and complete.
		deadline := time.Now().Add(2 * time.Second)
		completed := false
		for time.Now().Before(deadline) {
			if db.commandWALCleanupCompletions.Load() > beforeCompletions {
				completed = true
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if !completed {
			t.Fatalf("expected age-bound cleanup completion after deferral timeout; calls=%d completions=%d", backend.cleanupCalls.Load(), db.commandWALCleanupCompletions.Load())
		}
	})

	t.Run("wal_bytes_bound", func(t *testing.T) {
		backend := &deferredCleanupTestBackend{MockBackend: NewMockBackend()}
		db, err := Open(t.TempDir(), backend, Options{
			AllowUnsafe:        true,
			ExternalCommandWAL: true,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}()

		var currentWALBytes atomic.Int64
		currentWALBytes.Store(4 << 20)
		db.SetAutoCheckpointWALBytesHooks(func() int64 { return currentWALBytes.Load() }, nil)
		db.commandWALCleanupDeferTimeoutNanos.Store(int64(30 * time.Second))
		db.StartAutoCheckpoint(0, 64<<20, 10*time.Second)

		it, err := db.Iterator(nil, nil)
		if err != nil {
			t.Fatalf("Iterator: %v", err)
		}
		defer func() { _ = it.Close() }()

		db.requestCommandWALCleanup()
		time.Sleep(50 * time.Millisecond)
		if got := backend.cleanupCalls.Load(); got != 0 {
			t.Fatalf("expected deferral below maxWALBytes/2, got %d cleanup call(s)", got)
		}

		// Cross maxWALBytes/2 (32 MiB): cleanup must proceed even though age bound (30s) has not elapsed.
		currentWALBytes.Store(32 << 20)
		db.wakeAutoCheckpointWorker()

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if backend.cleanupCalls.Load() > 0 && !db.commandWALCleanupPending.Load() {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if got := backend.cleanupCalls.Load(); got == 0 {
			t.Fatalf("expected retained WAL bytes >= maxWALBytes/2 to override iterator deferral")
		}
	})

	t.Run("incomplete_backend_applies_capped_backoff_and_resets_on_success", func(t *testing.T) {
		backend := &deferredCleanupTestBackend{MockBackend: NewMockBackend()}
		backend.incompleteFirstN.Store(1000) // persistently incomplete while pinned
		db, err := Open(t.TempDir(), backend, Options{
			AllowUnsafe:        true,
			ExternalCommandWAL: true,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		}()

		// Drive backoff with a deterministic controllable monotonic clock so
		// scheduler jitter never causes premature timer retries or missed backoff
		// publication checks.
		baseNow := time.Now()
		var offsetNanos atomic.Int64
		nowFn := func() time.Time {
			return baseNow.Add(time.Duration(offsetNanos.Load()))
		}
		db.commandWALCleanupNow.Store(&nowFn)

		db.SetAutoCheckpointWALBytesHooks(func() int64 { return 0 }, nil)
		db.commandWALCleanupBackoffMinNanos.Store(int64(80 * time.Millisecond))
		db.commandWALCleanupBackoffMaxNanos.Store(int64(320 * time.Millisecond))
		db.StartAutoCheckpoint(0, 64<<20, 0)

		waitUntil := func(cond func() bool, msg string) {
			t.Helper()
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				if cond() {
					return
				}
				time.Sleep(5 * time.Millisecond)
			}
			t.Fatalf("timed out waiting for %s (calls=%d retries=%d skipped=%d backoff=%v)",
				msg, backend.cleanupCalls.Load(), db.commandWALCleanupRetries.Load(),
				db.commandWALCleanupSkippedDuringBackoff.Load(), time.Duration(db.commandWALCleanupBackoffNanos.Load()))
		}

		db.requestCommandWALCleanup()
		// Wait for attempt 1 AND its backoff publication (retries is incremented
		// strictly after noteCommandWALCleanupBackoff stores backoff + deadline).
		waitUntil(func() bool { return db.commandWALCleanupRetries.Load() >= 1 }, "attempt 1 backoff publication")
		if got := backend.cleanupCalls.Load(); got != 1 {
			t.Fatalf("expected attempt 1 immediately, got %d", got)
		}
		if got := time.Duration(db.commandWALCleanupBackoffNanos.Load()); got != 80*time.Millisecond {
			t.Fatalf("attempt 1 backoff = %v, want 80ms", got)
		}

		// Wake the worker before the deadline expires; verify the worker actually
		// processed the wake and skipped backend cleanup during backoff.
		beforeSkipped := db.commandWALCleanupSkippedDuringBackoff.Load()
		db.wakeAutoCheckpointWorker()
		waitUntil(func() bool { return db.commandWALCleanupSkippedDuringBackoff.Load() > beforeSkipped }, "worker backoff skip acknowledgement")
		if got := backend.cleanupCalls.Load(); got != 1 {
			t.Fatalf("expected wakeup during backoff to skip backend cleanup, got %d calls", got)
		}

		// Advance past 80ms -> attempt 2 publishes 160ms backoff.
		offsetNanos.Add(int64(81 * time.Millisecond))
		db.wakeAutoCheckpointWorker()
		waitUntil(func() bool { return db.commandWALCleanupRetries.Load() >= 2 }, "attempt 2 backoff publication")
		if got := time.Duration(db.commandWALCleanupBackoffNanos.Load()); got != 160*time.Millisecond {
			t.Fatalf("attempt 2 backoff = %v, want 160ms", got)
		}

		// Advance past 160ms -> attempt 3 publishes 320ms backoff (at cap).
		offsetNanos.Add(int64(161 * time.Millisecond))
		db.wakeAutoCheckpointWorker()
		waitUntil(func() bool { return db.commandWALCleanupRetries.Load() >= 3 }, "attempt 3 backoff publication")
		if got := time.Duration(db.commandWALCleanupBackoffNanos.Load()); got != 320*time.Millisecond {
			t.Fatalf("attempt 3 backoff = %v, want 320ms", got)
		}

		// Advance past 320ms -> attempt 4 remains capped at 320ms.
		offsetNanos.Add(int64(321 * time.Millisecond))
		db.wakeAutoCheckpointWorker()
		waitUntil(func() bool { return db.commandWALCleanupRetries.Load() >= 4 }, "attempt 4 capped backoff publication")
		if got := time.Duration(db.commandWALCleanupBackoffNanos.Load()); got != 320*time.Millisecond {
			t.Fatalf("attempt 4 capped backoff = %v, want 320ms", got)
		}

		// Capture completion baseline BEFORE clearing the persistent blocker so
		// the successful retry cannot race ahead of the baseline read.
		beforeCompletions := db.commandWALCleanupCompletions.Load()
		backend.incompleteFirstN.Store(0)
		offsetNanos.Add(int64(321 * time.Millisecond))
		db.wakeAutoCheckpointWorker()
		waitUntil(func() bool { return db.commandWALCleanupCompletions.Load() > beforeCompletions }, "cleanup completion after blocker cleared")
		if got := db.commandWALCleanupBackoffNanos.Load(); got != 0 {
			t.Fatalf("expected backoff reset to 0 after successful cleanup, got %v", time.Duration(got))
		}
		if got := db.commandWALCleanupBackoffUntil.Load(); got != nil {
			t.Fatalf("expected backoff deadline reset to nil after successful cleanup, got %v", *got)
		}
	})
}
