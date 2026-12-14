package caching

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"time"

	"treedb.dev/engine/batch"
	"treedb.dev/internal/memtable"
)

func TestColdStartThresholdsScaleWithFlushApplyConcurrency(t *testing.T) {
	const (
		mib            = int64(1 << 20)
		flushThreshold = 64 * mib
	)

	cases := []struct {
		name            string
		concurrency     int
		flushBpsEWMA    float64
		maxBacklogBytes int64
		wantSlowdown    int64
		wantStop        int64
	}{
		{
			name:         "single_worker_zero_unchanged",
			concurrency:  0,
			wantSlowdown: 64 * mib,
			wantStop:     128 * mib,
		},
		{
			name:         "single_worker_one_unchanged",
			concurrency:  1,
			wantSlowdown: 64 * mib,
			wantStop:     128 * mib,
		},
		{
			name:         "parallel_2_clamps_mult_to_2",
			concurrency:  2,
			wantSlowdown: 128 * mib,
			wantStop:     256 * mib,
		},
		{
			name:         "parallel_3_clamps_mult_to_2",
			concurrency:  3,
			wantSlowdown: 128 * mib,
			wantStop:     256 * mib,
		},
		{
			name:         "parallel_4_mult_2",
			concurrency:  4,
			wantSlowdown: 128 * mib,
			wantStop:     256 * mib,
		},
		{
			name:         "parallel_6_mult_3",
			concurrency:  6,
			wantSlowdown: 192 * mib,
			wantStop:     384 * mib,
		},
		{
			name:         "parallel_8_mult_4",
			concurrency:  8,
			wantSlowdown: 256 * mib,
			wantStop:     512 * mib,
		},
		{
			name:         "parallel_16_clamps_mult_to_4",
			concurrency:  16,
			wantSlowdown: 256 * mib,
			wantStop:     512 * mib,
		},
		{
			name:            "explicit_small_max_backlog_caps_stop",
			concurrency:     8,
			maxBacklogBytes: 192 * mib,
			wantSlowdown:    192 * mib,
			wantStop:        192 * mib,
		},
		{
			name:         "measured_ewma_overrides_cold_start_estimate",
			concurrency:  8,
			flushBpsEWMA: float64(100 * mib),
			wantSlowdown: 100 * mib,
			wantStop:     200 * mib,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			db := &DB{
				flushThreshold:         flushThreshold,
				slowdownBacklogSeconds: 1,
				stopBacklogSeconds:     2,
				maxBacklogBytes:        tc.maxBacklogBytes,
				flushApplyConcurrency:  tc.concurrency,
				flushBpsEWMA:           tc.flushBpsEWMA,
			}

			db.bpMu.Lock()
			slowdownBytes, stopBytes, resumeBytes := db.thresholdsLocked()
			db.bpMu.Unlock()

			if slowdownBytes != tc.wantSlowdown {
				t.Fatalf("slowdownBytes=%d want %d", slowdownBytes, tc.wantSlowdown)
			}
			if stopBytes != tc.wantStop {
				t.Fatalf("stopBytes=%d want %d", stopBytes, tc.wantStop)
			}
			wantResume := int64(float64(tc.wantStop) * stopResumeFraction)
			if resumeBytes != wantResume {
				t.Fatalf("resumeBytes=%d want %d", resumeBytes, wantResume)
			}
		})
	}
}

func TestColdStartShouldWaitForStopEffectiveBacklogAndHardCap(t *testing.T) {
	const (
		mib            = int64(1 << 20)
		flushThreshold = 64 * mib
	)

	newDB := func(concurrency int, maxBacklog, backlog, inFlight, active int64) *DB {
		db := &DB{
			flushThreshold:         flushThreshold,
			slowdownBacklogSeconds: 1,
			stopBacklogSeconds:     2,
			maxBacklogBytes:        maxBacklog,
			flushApplyConcurrency:  concurrency,
			// Pin stopBytes = 128 MiB so effectiveBacklog vs stopBytes vs maxBacklogBytes
			// boundaries are exercised directly and independently of cold-start scaling.
			flushBpsEWMA: float64(64 * mib),
		}
		db.memtables.Store(&memtableView{queue: make([]memtable.Table, 1)})
		db.queueBacklogBytes.Store(backlog)
		db.flushCoordinatorActive.Store(active)
		db.flushCoordinatorInFlightBytes.Store(inFlight)
		return db
	}

	cases := []struct {
		name        string
		concurrency int
		maxBacklog  int64
		backlog     int64
		inFlight    int64
		active      int64
		want        bool
	}{
		{
			name:        "active_parallel_flush_below_stop_and_hard_cap",
			concurrency: 8,
			maxBacklog:  256 * mib,
			backlog:     160 * mib, // >= stopBytes (128 MiB), < maxBacklog (256 MiB)
			inFlight:    64 * mib,  // effectiveBacklog = 96 MiB < 128 MiB
			active:      1,
			want:        false,
		},
		{
			name:        "active_parallel_flush_without_hard_cap",
			concurrency: 8,
			maxBacklog:  0,
			backlog:     160 * mib,
			inFlight:    64 * mib, // effectiveBacklog = 96 MiB < 128 MiB
			active:      1,
			want:        false,
		},
		{
			name:        "hard_cap_max_backlog_always_waits_even_if_effective_below_stop",
			concurrency: 8,
			maxBacklog:  256 * mib,
			backlog:     256 * mib, // >= maxBacklog
			inFlight:    200 * mib, // effectiveBacklog = 56 MiB < 128 MiB
			active:      1,
			want:        true,
		},
		{
			name:        "effective_backlog_at_stop_still_waits",
			concurrency: 8,
			maxBacklog:  256 * mib,
			backlog:     192 * mib,
			inFlight:    64 * mib, // effectiveBacklog = 128 MiB == stopBytes
			active:      1,
			want:        true,
		},
		{
			name:        "effective_backlog_above_stop_still_waits",
			concurrency: 8,
			maxBacklog:  256 * mib,
			backlog:     200 * mib,
			inFlight:    64 * mib, // effectiveBacklog = 136 MiB > 128 MiB
			active:      1,
			want:        true,
		},
		{
			name:        "single_worker_one_does_not_bypass_stop",
			concurrency: 1,
			maxBacklog:  256 * mib,
			backlog:     160 * mib,
			inFlight:    64 * mib,
			active:      1,
			want:        true,
		},
		{
			name:        "single_worker_zero_does_not_bypass_stop",
			concurrency: 0,
			maxBacklog:  256 * mib,
			backlog:     160 * mib,
			inFlight:    64 * mib,
			active:      1,
			want:        true,
		},
		{
			name:        "inactive_flush_coordinator_still_waits",
			concurrency: 8,
			maxBacklog:  256 * mib,
			backlog:     160 * mib,
			inFlight:    64 * mib,
			active:      0,
			want:        true,
		},
		{
			name:        "zero_inflight_bytes_still_waits",
			concurrency: 8,
			maxBacklog:  256 * mib,
			backlog:     160 * mib,
			inFlight:    0,
			active:      1,
			want:        true,
		},
		{
			name:        "backlog_below_stop_does_not_wait",
			concurrency: 8,
			maxBacklog:  256 * mib,
			backlog:     100 * mib,
			inFlight:    0,
			active:      0,
			want:        false,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			db := newDB(tc.concurrency, tc.maxBacklog, tc.backlog, tc.inFlight, tc.active)
			if got := db.shouldWaitForStop(); got != tc.want {
				t.Fatalf("shouldWaitForStop()=%v want %v (backlog=%d inFlight=%d maxBacklog=%d concurrency=%d active=%d)",
					got, tc.want, tc.backlog, tc.inFlight, tc.maxBacklog, tc.concurrency, tc.active)
			}
		})
	}
}

type coldStartBlockingBackend struct {
	*MockBackend
	entered   chan struct{}
	release   chan struct{}
	blockOnce sync.Once
}

func newColdStartBlockingBackend() *coldStartBlockingBackend {
	return &coldStartBlockingBackend{
		MockBackend: NewMockBackend(),
		entered:     make(chan struct{}),
		release:     make(chan struct{}),
	}
}

func (b *coldStartBlockingBackend) NewBatch() batch.Interface {
	return &coldStartBlockingBatch{
		MockBatch: b.MockBackend.NewBatch().(*MockBatch),
		parent:    b,
	}
}

type coldStartBlockingBatch struct {
	*MockBatch
	parent *coldStartBlockingBackend
}

func (b *coldStartBlockingBatch) Write() error {
	b.parent.blockOnce.Do(func() {
		close(b.parent.entered)
		<-b.parent.release
	})
	return b.MockBatch.Write()
}

func (b *coldStartBlockingBatch) WriteSync() error {
	b.parent.blockOnce.Do(func() {
		close(b.parent.entered)
		<-b.parent.release
	})
	return b.MockBatch.WriteSync()
}

func TestColdStartBurstBatchWriteNoPrematureStopStallAndRespectsMaxBacklog(t *testing.T) {
	const (
		flushThreshold  = 64 * 1024
		maxBacklogBytes = 1024 * 1024
	)

	backend := newColdStartBlockingBackend()
	var releaseOnce sync.Once
	releaseFlush := func() {
		releaseOnce.Do(func() {
			close(backend.release)
		})
	}
	t.Cleanup(releaseFlush)

	db, err := Open(t.TempDir(), backend, Options{
		FlushThreshold:           flushThreshold,
		ValueLogPointerThreshold: 4096,
		MemtableShards:           1,
		JournalLanes:             1,
		FlushApplyConcurrency:    8,
		SlowdownBacklogSeconds:   1,
		StopBacklogSeconds:       2,
		MaxBacklogBytes:          maxBacklogBytes,
		WriterFlushMaxMemtables:  1,
		DisableWAL:               true,
		AllowUnsafe:              true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		releaseFlush()
		_ = db.Close()
	})

	writeBatch := func(prefix string, count int, val []byte) error {
		b := db.NewBatch()
		for i := 0; i < count; i++ {
			key := []byte(fmt.Sprintf("%s-%04d", prefix, i))
			if err := b.Set(key, val); err != nil {
				_ = b.Close()
				return err
			}
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			return err
		}
		return b.Close()
	}

	val := bytes.Repeat([]byte("v"), 512)

	// Write small batches (< FlushThreshold so they enter the memtable rather
	// than triggering batch bypass) until rotation #1 triggers background
	// flush #1, which blocks inside backend.Write before flushBpsEWMA has any
	// samples (cold start).
	for i := 0; i < 16; i++ {
		if err := writeBatch(fmt.Sprintf("seed%d", i), 32, val); err != nil {
			t.Fatalf("seed batch %d: %v", i, err)
		}
		if db.QueueBacklogBytes() > 0 {
			break
		}
	}
	if db.QueueBacklogBytes() == 0 {
		t.Fatal("expected queue backlog > 0 after seed batches")
	}
	db.TriggerFlush()

	select {
	case <-backend.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for background flush #1 to enter backend")
	}

	// Verify cold-start state: flushBpsEWMA is still 0 while flush #1 is active.
	if got := mustStatInt64(t, db.Stats(), "treedb.cache.flush_bps_ewma"); got != 0 {
		t.Fatalf("expected cold-start flush_bps_ewma=0 while flush #1 is blocked, got %d", got)
	}

	// Burst additional batches concurrently while flush #1 is still in flight.
	// Total queued backlog (~256 KiB) exceeds the legacy 1x cold-start stopBytes
	// (128 KiB) but stays below the 4x parallel cold-start stopBytes (512 KiB)
	// and well below maxBacklogBytes (1 MiB).
	const (
		burstWorkers = 3
		workerRounds = 4
	)
	errCh := make(chan error, burstWorkers)
	var wg sync.WaitGroup
	for w := 0; w < burstWorkers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := 0; r < workerRounds; r++ {
				if err := writeBatch(fmt.Sprintf("burst%d-%d", w, r), 32, val); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}

	burstDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(burstDone)
	}()

	select {
	case <-burstDone:
	case <-time.After(2 * time.Second):
		releaseFlush()
		<-burstDone
		t.Fatal("cold-start burst Batch.Write stalled prematurely while flush #1 was in flight")
	}
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("burst writeBatch: %v", err)
		}
	}

	backlogAfterBurst := db.QueueBacklogBytes()
	if backlogAfterBurst < 2*flushThreshold {
		t.Fatalf("expected backlogAfterBurst (%d) >= legacy 1x stopBytes (%d) to prove cold-start headroom",
			backlogAfterBurst, 2*flushThreshold)
	}
	if got := db.flushApplyCoordinatorBlockingFallbacks.Load(); got != 0 {
		t.Fatalf("blocking fallbacks=%d want 0 during cold-start burst under parallel stop threshold", got)
	}
	if db.shouldWaitForStop() {
		t.Fatalf("shouldWaitForStop()=true want false during cold-start burst (backlog=%d)", backlogAfterBurst)
	}

	// Now push backlog up to MaxBacklogBytes while flush #1 is still blocked and
	// verify the hard RAM safety cap still triggers shouldWaitForStop().
	for i := 0; db.QueueBacklogBytes() < maxBacklogBytes && i < 64; i++ {
		db.mu.Lock()
		for j := 0; j < 32; j++ {
			setMutable(db, []byte(fmt.Sprintf("cap-%02d-%04d", i, j)), val)
		}
		if err := db.rotateMemtableLocked(false); err != nil {
			db.mu.Unlock()
			t.Fatalf("rotateMemtableLocked(%d): %v", i, err)
		}
		db.mu.Unlock()
	}
	if backlog := db.QueueBacklogBytes(); backlog < maxBacklogBytes {
		t.Fatalf("expected backlog (%d) >= maxBacklogBytes (%d)", backlog, maxBacklogBytes)
	}
	if !db.shouldWaitForStop() {
		t.Fatalf("shouldWaitForStop()=false want true when backlog (%d) >= maxBacklogBytes (%d)",
			db.QueueBacklogBytes(), maxBacklogBytes)
	}

	// Release flush #1 and verify the DB drains cleanly with all burst writes durable.
	releaseFlush()
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if got := db.QueueBacklogBytes(); got != 0 {
		t.Fatalf("QueueBacklogBytes=%d want 0 after Checkpoint", got)
	}
	if got := mustStatInt64(t, db.Stats(), "treedb.cache.queue_len"); got != 0 {
		t.Fatalf("queue_len=%d want 0 after Checkpoint", got)
	}
	for _, key := range []string{"seed0-0000", "burst0-0-0000", "burst1-0-0000", "burst2-0-0000", "cap-00-0000"} {
		got, err := db.Get([]byte(key))
		if err != nil {
			t.Fatalf("db.Get(%q): %v", key, err)
		}
		if !bytes.Equal(got, val) {
			t.Fatalf("db.Get(%q) mismatch: got len=%d want len=%d", key, len(got), len(val))
		}
	}
}
