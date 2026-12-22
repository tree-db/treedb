package caching

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/valuelog"
)

func TestReclaimObservedValueLogSources_DoesNotRotateUnrelatedActiveLanes(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	db, err := Open(dir, backend, Options{
		AllowUnsafe:              true,
		DisableWAL:               true,
		RelaxedSync:              true,
		FlushThreshold:           256 << 20,
		MemtableShards:           4,
		JournalLanes:             4,
		ValueLogCompression:      1,
		ValueLogPointerThreshold: 64,
		ValueLogMaxSegmentBytes:  64 << 20,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationOff),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("open caching db: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatalf("close caching db: %v", err)
		}
		if err := backend.Close(); err != nil {
			t.Fatalf("close backend: %v", err)
		}
	}()

	// Write small values across all shards so every active lane has a non-empty
	// tiny segment (< 1 MiB) before observed-source reclaim runs.
	val := bytes.Repeat([]byte("tiny-active-lane-payload"), 64)
	for i := 0; i < 64; i++ {
		key := []byte(fmt.Sprintf("k-%03d", i))
		if err := db.Set(key, val); err != nil {
			t.Fatalf("Set(%s): %v", key, err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	beforeSeq := make([]int, len(db.lanes))
	beforePath := make([]string, len(db.lanes))
	var observedLane int
	var observedID uint32
	for i := range db.lanes {
		l := &db.lanes[i]
		l.vlogMu.Lock()
		beforeSeq[i] = l.vlogSeq
		beforePath[i] = l.vlogPath
		if observedID == 0 && l.vlogPath != "" && l.vlogSeq > 0 {
			if id, err := valuelog.EncodeFileID(uint32(l.id), uint32(l.vlogSeq)); err == nil {
				observedLane = i
				observedID = id
			}
		}
		l.vlogMu.Unlock()
	}
	if observedID == 0 {
		t.Fatalf("expected at least one active value-log lane")
	}

	// Reclaim an unrelated historical segment ID that does not match any active lane.
	unrelatedID, err := valuelog.EncodeFileID(253, 99)
	if err != nil {
		t.Fatalf("EncodeFileID(unrelated): %v", err)
	}
	if _, err := db.ReclaimObservedValueLogSources(context.Background(), []uint32{unrelatedID}); err != nil {
		t.Fatalf("ReclaimObservedValueLogSources(unrelated): %v", err)
	}
	for i := range db.lanes {
		l := &db.lanes[i]
		l.vlogMu.Lock()
		gotSeq, gotPath := l.vlogSeq, l.vlogPath
		l.vlogMu.Unlock()
		if gotSeq != beforeSeq[i] || gotPath != beforePath[i] {
			t.Fatalf("lane %d rotated unexpectedly for unrelated observed ID: before=(%d,%q) after=(%d,%q)",
				i, beforeSeq[i], beforePath[i], gotSeq, gotPath)
		}
	}

	// Reclaim matching a single lane's active segment ID must rotate ONLY that
	// lane and leave all other active tiny lanes untouched.
	if _, err := db.ReclaimObservedValueLogSources(context.Background(), []uint32{observedID}); err != nil {
		t.Fatalf("ReclaimObservedValueLogSources(observedLane=%d): %v", observedLane, err)
	}
	for i := range db.lanes {
		l := &db.lanes[i]
		l.vlogMu.Lock()
		gotSeq, gotPath := l.vlogSeq, l.vlogPath
		l.vlogMu.Unlock()
		if i == observedLane {
			if gotSeq <= beforeSeq[i] || gotPath == beforePath[i] {
				t.Fatalf("observed lane %d was not rotated: before=(%d,%q) after=(%d,%q)",
					i, beforeSeq[i], beforePath[i], gotSeq, gotPath)
			}
			continue
		}
		if gotSeq != beforeSeq[i] || gotPath != beforePath[i] {
			t.Fatalf("unrelated lane %d rotated alongside lane %d: before=(%d,%q) after=(%d,%q)",
				i, observedLane, beforeSeq[i], beforePath[i], gotSeq, gotPath)
		}
	}
}

func TestVlogGenerationMaintenance_StaleScanAbortDoesNotArmNoopCooldown(t *testing.T) {
	prepareDirectSchedulerTest(t)

	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	recorder := &rewriteBudgetRecordingBackend{
		DB: backend,
		gcResponse: backenddb.ValueLogGCStats{
			AbortedStaleScan: true,
		},
	}

	db, cleanup := openRewriteQueueTestDB(t, dir, recorder)
	t.Cleanup(cleanup)
	skipRetainedPrune(db)
	forceVlogMaintenanceIdle(db)

	quietSince := time.Now().Add(-2 * vlogGenerationMaintenanceQuietWindow).UnixNano()
	db.lastForegroundWriteUnixNano.Store(quietSince)
	db.lastForegroundReadUnixNano.Store(quietSince)
	db.activeForegroundIterators.Store(0)

	db.maybeRunVlogGenerationMaintenance(true)

	if _, calls := recorder.recordedGC(); calls != 1 {
		t.Fatalf("first periodic GC calls=%d want=1", calls)
	}
	if got := db.vlogGenerationLastGCNoopUnixNano.Load(); got != 0 {
		t.Fatalf("last GC noop unix nano=%d want=0 after AbortedStaleScan", got)
	}

	// Bypass min-interval gate; stale-scan abort must NOT suppress the next pass.
	db.vlogGenerationLastGCUnixNano.Store(time.Now().Add(-2 * vlogGenerationGCMinInterval).UnixNano())
	forceVlogMaintenanceIdle(db)
	db.maybeRunVlogGenerationMaintenance(true)

	if _, calls := recorder.recordedGC(); calls != 2 {
		t.Fatalf("periodic GC was suppressed by noop cooldown after AbortedStaleScan; calls=%d want=2", calls)
	}
}
