package caching

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/valuelog"
)

func w7CkptOpenSharedHotLaneDB(t testing.TB, opts Options, width int) (*DB, *backenddb.DB, func()) {
	t.Helper()
	dir := t.TempDir()
	backendDur := backenddb.DurabilityDurable
	if opts.RelaxedSync {
		backendDur = backenddb.DurabilityWALOnRelaxed
	}
	backend, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backendDur,
	})
	if err != nil {
		t.Fatalf("backend Open: %v", err)
	}
	opts.JournalLanes = 3
	opts.ValueLogGenerationPolicy = uint8(backenddb.ValueLogGenerationHotWarmCold)
	if opts.ValueLogPointerThreshold == 0 {
		opts.ValueLogPointerThreshold = 1
	}
	db, err := Open(dir, backend, opts)
	if err != nil {
		_ = backend.Close()
		t.Fatalf("cache Open: %v", err)
	}
	if width > 1 {
		db.initNativeRootValueLogAppendLanesWithWidth(width)
		db.valueLogReader.SetMultiCurrentWritableLane(0, true)
		backend.SetMultiCurrentWritableValueLogLane(0, true)
		for _, l := range db.nativeRootValueLogAppendAuxLanesSnapshot() {
			db.startVlogWriter(l)
		}
	}
	cleanup := func() {
		_ = db.Close()
		_ = backend.Close()
	}
	return db, backend, cleanup
}

func w7CkptMakeBSONLikePayloads(count, size int, seed int) [][]byte {
	vals := make([][]byte, count)
	for i := 0; i < count; i++ {
		buf := make([]byte, 0, size+64)
		buf = append(buf, fmt.Sprintf(`{"_id":"user-%07d","seed":%d,"city":"austin","score":%d,"bio":"`, i, seed, (i*17+seed)%10000)...)
		for len(buf) < size-2 {
			buf = append(buf, fmt.Sprintf("seg-%04x-%04x-", (i+len(buf))&0xffff, (seed*31+i)&0xffff)...)
		}
		buf = append(buf[:size-2], '"', '}')
		vals[i] = buf
	}
	return vals
}

func TestW7CkptConcurrentAppendValuesPreservesIntegrityAndBalance(t *testing.T) {
	const width = 16
	db, backend, cleanup := w7CkptOpenSharedHotLaneDB(t, Options{
		AllowUnsafe: true,
		RelaxedSync: true,
		DisableWAL:  true,
	}, width)
	defer cleanup()

	appender := newCachingValueLogAppender(db, &db.lanes[0]).(*cachingValueLogAppender)

	// Single caller on a fresh appender must fan out across all lanes.
	singleVals := w7CkptMakeBSONLikePayloads(width*4, (valueLogSmallAppendSingleLaneBytes+width*4-1)/(width*4), 1)
	singlePtrs, err := appender.AppendValues(singleVals)
	if err != nil {
		t.Fatalf("single AppendValues: %v", err)
	}
	singleFiles := make(map[uint32]struct{}, width)
	for i, ptr := range singlePtrs {
		singleFiles[ptr.FileID] = struct{}{}
		got, err := db.ReadValueLogRecord(ptr)
		if err != nil {
			t.Fatalf("read single %d: %v", i, err)
		}
		if !bytes.Equal(got, singleVals[i]) {
			t.Fatalf("single %d mismatch", i)
		}
	}
	if len(singleFiles) != width {
		t.Fatalf("single-caller physical files=%d want %d", len(singleFiles), width)
	}

	// Concurrent burst callers must preserve exact payload integrity and leave
	// inflight balanced back to zero.
	const (
		callers       = 4
		batchesPerCal = 8
		batchSize     = 256
	)
	type result struct {
		vals [][]byte
		ptrs []page.ValuePtr
	}
	results := make([][]result, callers)
	var wg sync.WaitGroup
	errCh := make(chan error, callers)
	for c := 0; c < callers; c++ {
		wg.Add(1)
		go func(cid int) {
			defer wg.Done()
			local := make([]result, 0, batchesPerCal)
			for b := 0; b < batchesPerCal; b++ {
				vals := w7CkptMakeBSONLikePayloads(batchSize, (valueLogSmallAppendSingleLaneBytes+batchSize-1)/batchSize, cid*1000+b)
				ptrs, err := appender.AppendValues(vals)
				if err != nil {
					errCh <- err
					return
				}
				local = append(local, result{vals: vals, ptrs: ptrs})
			}
			results[cid] = local
		}(c)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent AppendValues: %v", err)
	}
	if inf := appender.inflight.Load(); inf != 0 {
		t.Fatalf("inflight leaked after concurrent burst: %d", inf)
	}

	if err := appender.Sync(); err != nil {
		t.Fatalf("appender Sync: %v", err)
	}
	allFiles := make(map[uint32]struct{}, width)
	for cid, batches := range results {
		for bi, res := range batches {
			for i, ptr := range res.ptrs {
				allFiles[ptr.FileID] = struct{}{}
				if i%31 != 0 {
					continue
				}
				got, err := db.ReadValueLogRecord(ptr)
				if err != nil {
					t.Fatalf("read caller=%d batch=%d rec=%d: %v", cid, bi, i, err)
				}
				if !bytes.Equal(got, res.vals[i]) {
					t.Fatalf("mismatch caller=%d batch=%d rec=%d", cid, bi, i)
				}
			}
		}
	}
	if len(allFiles) != width {
		t.Fatalf("concurrent burst physical files=%d want %d (balanced across all lanes)", len(allFiles), width)
	}
	_ = backend
}

func TestW7CkptMultiLaneAppendDisablesNestedPrepWorkers(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 {
		t.Skip("requires GOMAXPROCS >= 2")
	}
	const width = 4
	db, _, cleanup := w7CkptOpenSharedHotLaneDB(t, Options{
		AllowUnsafe: true,
		RelaxedSync: true,
		DisableWAL:  true,
	}, width)
	defer cleanup()

	lanes := db.nativeRootValueLogAppendLanesSnapshot()
	for _, l := range lanes {
		// Force vlogPrepMaxWorkers >= 2 on every lane to prove multi-lane
		// appendRecords disables nested worker spawn instead of oversubscribing.
		db.startVlogDictPreparerWithMaxWorkers(l, 2)
	}
	appender := newCachingValueLogAppender(db, &db.lanes[0]).(*cachingValueLogAppender)

	// 2048 * 600B = ~1.2 MB -> ~300 KiB per lane (>128 KiB worker threshold).
	vals := w7CkptMakeBSONLikePayloads(2048, 600, 77)
	ptrs, err := appender.AppendValues(vals)
	if err != nil {
		t.Fatalf("AppendValues: %v", err)
	}
	if len(ptrs) != len(vals) {
		t.Fatalf("ptrs=%d want %d", len(ptrs), len(vals))
	}
	for i, l := range lanes {
		l.vlogPrepMu.Lock()
		workers := l.vlogPrepWorkers
		l.vlogPrepMu.Unlock()
		if workers != 0 {
			t.Fatalf("lane %d spawned %d nested prep workers during multi-lane fanout, want 0", i, workers)
		}
	}
}

func requireW7CkptDirectorySyncCalls(t *testing.T, got int64) {
	t.Helper()
	want := int64(1)
	// The Windows value-log namespace path does not issue directory fsync.
	// The callers must still discharge the pending work and sync segment data.
	if runtime.GOOS == "windows" {
		want = 0
	}
	if got != want {
		t.Fatalf("directory sync callback calls=%d want %d", got, want)
	}
}

func TestW7CkptSharedLaneInitialDirSyncDurabilityPolicy(t *testing.T) {
	const width = 4

	t.Run("strict_external_command_wal_syncs_immediately", func(t *testing.T) {
		db, _, cleanup := w7CkptOpenSharedHotLaneDB(t, Options{
			ExternalCommandWAL: true,
			RelaxedSync:        false,
			DisableWAL:         false,
		}, width)
		defer cleanup()

		lanes := db.nativeRootValueLogAppendLanesSnapshot()
		if len(lanes) != width {
			t.Fatalf("lanes=%d want %d", len(lanes), width)
		}

		// Under strict durable ExternalCommandWAL (!RelaxedSync && !DisableWAL),
		// initial shared hot-lane creation must NOT defer value_vlog parent-dir sync
		// because durable external-RID command WAL commits depend on the directory
		// entry being crash-durable before Checkpoint().
		appender := newCachingValueLogAppender(db, &db.lanes[0]).(*cachingValueLogAppender)
		vals := w7CkptMakeBSONLikePayloads(width*8, (valueLogSmallAppendSingleLaneBytes+width*8-1)/(width*8), 99)
		ptrs, err := appender.AppendValues(vals)
		if err != nil {
			t.Fatalf("AppendValues: %v", err)
		}
		if len(ptrs) != len(vals) {
			t.Fatalf("ptrs=%d want %d", len(ptrs), len(vals))
		}
		for i, l := range lanes {
			l.vlogMu.Lock()
			pending := l.vlogDirSyncPending
			l.vlogMu.Unlock()
			if pending {
				t.Fatalf("lane %d deferred vlogDirSyncPending under strict ExternalCommandWAL", i)
			}
			if l.vlogDeferredRotationSyncPending.Load() {
				t.Fatalf("lane %d set vlogDeferredRotationSyncPending under strict ExternalCommandWAL", i)
			}
		}
	})

	t.Run("disable_wal_defers_and_coalesces_at_checkpoint", func(t *testing.T) {
		db, _, cleanup := w7CkptOpenSharedHotLaneDB(t, Options{
			AllowUnsafe: true,
			DisableWAL:  true,
			RelaxedSync: false,
		}, width)
		defer cleanup()

		lanes := db.nativeRootValueLogAppendLanesSnapshot()
		if len(lanes) != width {
			t.Fatalf("lanes=%d want %d", len(lanes), width)
		}

		appender := newCachingValueLogAppender(db, &db.lanes[0]).(*cachingValueLogAppender)
		vals := w7CkptMakeBSONLikePayloads(width*8, (valueLogSmallAppendSingleLaneBytes+width*8-1)/(width*8), 101)
		ptrs, err := appender.AppendValues(vals)
		if err != nil {
			t.Fatalf("AppendValues: %v", err)
		}
		if len(ptrs) != len(vals) {
			t.Fatalf("ptrs=%d want %d", len(ptrs), len(vals))
		}

		pendingDirs := 0
		for _, l := range lanes {
			l.vlogMu.Lock()
			if l.vlogDirSyncPending {
				pendingDirs++
			}
			l.vlogMu.Unlock()
		}
		if pendingDirs != width {
			t.Fatalf("deferred vlogDirSyncPending lanes=%d want %d", pendingDirs, width)
		}

		// Coalesced directory sync must run during checkpointFlushValueLogLanes and
		// clear pending flags across all lanes with a single fsync(dir) call.
		var dirSyncCalls atomic.Int64
		db.valueLogDirSyncFn = func(cleanDir string) error {
			dirSyncCalls.Add(1)
			return syncValueLogDirectory(cleanDir)
		}
		if err := db.checkpointFlushValueLogLanes(); err != nil {
			t.Fatalf("checkpointFlushValueLogLanes: %v", err)
		}
		requireW7CkptDirectorySyncCalls(t, dirSyncCalls.Load())
		for i, l := range lanes {
			l.vlogMu.Lock()
			stillPending := l.vlogDirSyncPending
			l.vlogMu.Unlock()
			if stillPending {
				t.Fatalf("lane %d still has vlogDirSyncPending after checkpointFlushValueLogLanes", i)
			}
			if l.vlogDeferredRotationSyncPending.Load() {
				t.Fatalf("lane %d still has vlogDeferredRotationSyncPending after checkpointFlushValueLogLanes", i)
			}
		}

		// Under durabilitycut, initial creation must still emit BeforeNewFileDirectorySync.
		var cutEvents atomic.Int64
		restore := durabilitycut.Install(func(e durabilitycut.Event) error {
			if e.Point == durabilitycut.BeforeNewFileDirectorySync {
				cutEvents.Add(1)
			}
			return nil
		})
		defer restore()

		l0 := lanes[0]
		l0.vlogMu.Lock()
		if l0.vlog != nil {
			_ = l0.vlog.Close()
			l0.vlog = nil
		}
		err = db.ensureValueLogWriterMuHeld(l0)
		l0.vlogMu.Unlock()
		if err != nil {
			t.Fatalf("ensureValueLogWriterMuHeld under durabilitycut: %v", err)
		}
		if got := cutEvents.Load(); got < 1 {
			t.Fatalf("durabilitycut BeforeNewFileDirectorySync=%d want >= 1", got)
		}
		_ = valuelog.MaxFrameK
	})

	t.Run("disable_wal_subsequent_rotation_syncs_directory_after_initial_checkpoint", func(t *testing.T) {
		db, _, cleanup := w7CkptOpenSharedHotLaneDB(t, Options{
			AllowUnsafe: true,
			DisableWAL:  true,
			RelaxedSync: false,
		}, width)
		defer cleanup()

		lanes := db.nativeRootValueLogAppendLanesSnapshot()
		if len(lanes) != width {
			t.Fatalf("lanes=%d want %d", len(lanes), width)
		}

		// Initial segment creation defers parent-dir sync until the first checkpoint.
		appender := newCachingValueLogAppender(db, &db.lanes[0]).(*cachingValueLogAppender)
		vals := w7CkptMakeBSONLikePayloads(width*8, (valueLogSmallAppendSingleLaneBytes+width*8-1)/(width*8), 107)
		if _, err := appender.AppendValues(vals); err != nil {
			t.Fatalf("AppendValues: %v", err)
		}

		var dirSyncCalls atomic.Int64
		db.valueLogDirSyncFn = func(cleanDir string) error {
			dirSyncCalls.Add(1)
			return syncValueLogDirectory(cleanDir)
		}
		if err := db.checkpointFlushValueLogLanes(); err != nil {
			t.Fatalf("initial checkpointFlushValueLogLanes: %v", err)
		}
		requireW7CkptDirectorySyncCalls(t, dirSyncCalls.Load())

		// Subsequent RotateToWithSync on the same writer must NOT reuse a permanent
		// no-op callback; it must durably sync the directory entry immediately.
		target := lanes[2]
		dirSyncCalls.Store(0)
		if err := db.rotateValueLogLocked(target); err != nil {
			t.Fatalf("subsequent rotateValueLogLocked: %v", err)
		}
		requireW7CkptDirectorySyncCalls(t, dirSyncCalls.Load())

		// If durabilitycut is enabled later, subsequent rotations on that same
		// writer must also emit BeforeNewFileDirectorySync.
		var cutEvents atomic.Int64
		restore := durabilitycut.Install(func(e durabilitycut.Event) error {
			if e.Point == durabilitycut.BeforeNewFileDirectorySync {
				cutEvents.Add(1)
			}
			return nil
		})
		defer restore()

		if err := db.rotateValueLogLocked(target); err != nil {
			t.Fatalf("subsequent rotateValueLogLocked under durabilitycut: %v", err)
		}
		if got := cutEvents.Load(); got != 1 {
			t.Fatalf("subsequent NoWAL rotation durabilitycut BeforeNewFileDirectorySync=%d want 1", got)
		}
	})
}

func TestW7CkptExternalRefSyncHandlesClosedWriterAndRotatedAuxLane(t *testing.T) {
	const width = 4
	db, _, cleanup := w7CkptOpenSharedHotLaneDB(t, Options{
		ExternalCommandWAL: true,
		RelaxedSync:        false,
	}, width)
	defer cleanup()

	lanes := db.nativeRootValueLogAppendLanesSnapshot()
	if len(lanes) != width {
		t.Fatalf("lanes=%d want %d", len(lanes), width)
	}
	appender := newCachingValueLogAppender(db, &db.lanes[0]).(*cachingValueLogAppender)
	vals := w7CkptMakeBSONLikePayloads(width*8, (valueLogSmallAppendSingleLaneBytes+width*8-1)/(width*8), 123)
	if _, err := appender.AppendValues(vals); err != nil {
		t.Fatalf("AppendValues: %v", err)
	}

	var dirSyncCalls atomic.Int64
	db.valueLogDirSyncFn = func(cleanDir string) error {
		dirSyncCalls.Add(1)
		return syncValueLogDirectory(cleanDir)
	}
	var rotatedSyncs atomic.Int64
	db.testSyncRotatedValueLogFile = func(f *os.File) error {
		rotatedSyncs.Add(1)
		return f.Sync()
	}

	t.Run("rotated_aux_lane_syncs_dir_and_clears_rotated_path", func(t *testing.T) {
		aux := lanes[2]
		aux.vlogMu.Lock()
		oldSeq := aux.vlogSeq
		aux.vlogMu.Unlock()
		oldFileID, err := valuelog.EncodeFileID(uint32(aux.id), uint32(oldSeq))
		if err != nil {
			t.Fatalf("EncodeFileID: %v", err)
		}

		// Rotate aux lane under ExternalCommandWAL: syncRotate is false, so oldFileID
		// is queued in aux.vlogUnsyncedRotatedPaths and aux.vlogDirSyncPending is set.
		if err := db.rotateValueLogLocked(aux); err != nil {
			t.Fatalf("rotateValueLogLocked(aux): %v", err)
		}
		aux.vlogMu.Lock()
		dirPending := aux.vlogDirSyncPending
		hasOldPath := aux.vlogUnsyncedRotatedPaths[oldFileID] != ""
		aux.vlogMu.Unlock()
		if !dirPending || !hasOldPath {
			t.Fatalf("after aux rotation: dirPending=%t hasOldPath=%t want true, true", dirPending, hasOldPath)
		}

		dirSyncCalls.Store(0)
		rotatedSyncs.Store(0)
		if err := appender.FlushValueLogExternalRefs([]uint32{oldFileID}, true); err != nil {
			t.Fatalf("FlushValueLogExternalRefs(oldFileID, true): %v", err)
		}
		requireW7CkptDirectorySyncCalls(t, dirSyncCalls.Load())
		if got := rotatedSyncs.Load(); got != 1 {
			t.Fatalf("rotatedSyncs=%d want 1", got)
		}
		aux.vlogMu.Lock()
		dirPending = aux.vlogDirSyncPending
		remainingRotated := len(aux.vlogUnsyncedRotatedPaths)
		aux.vlogMu.Unlock()
		if dirPending {
			t.Fatal("aux.vlogDirSyncPending still true after FlushValueLogExternalRefs")
		}
		if remainingRotated != 0 {
			t.Fatalf("aux.vlogUnsyncedRotatedPaths len=%d want 0", remainingRotated)
		}
		if aux.vlogDeferredRotationSyncPending.Load() {
			t.Fatal("aux.vlogDeferredRotationSyncPending still true after FlushValueLogExternalRefs")
		}
	})

	t.Run("unmatched_shared_hot_file_syncs_pending_aux_dir", func(t *testing.T) {
		aux := lanes[3]
		aux.vlogMu.Lock()
		oldSeq := aux.vlogSeq
		aux.vlogMu.Unlock()
		oldFileID, err := valuelog.EncodeFileID(uint32(aux.id), uint32(oldSeq))
		if err != nil {
			t.Fatalf("EncodeFileID: %v", err)
		}
		if err := db.rotateValueLogLocked(aux); err != nil {
			t.Fatalf("rotateValueLogLocked(aux3): %v", err)
		}
		// Simulate an older rotated segment no longer tracked in vlogUnsyncedRotatedPaths
		// while aux still holds a deferred parent-dir sync.
		aux.vlogMu.Lock()
		delete(aux.vlogUnsyncedRotatedPaths, oldFileID)
		aux.vlogDirSyncPending = true
		aux.vlogDeferredRotationSyncPending.Store(true)
		aux.vlogMu.Unlock()

		dirSyncCalls.Store(0)
		rotatedSyncs.Store(0)
		if err := appender.FlushValueLogExternalRefs([]uint32{oldFileID}, true); err != nil {
			t.Fatalf("FlushValueLogExternalRefs(unmatched, true): %v", err)
		}
		requireW7CkptDirectorySyncCalls(t, dirSyncCalls.Load())
		if got := rotatedSyncs.Load(); got != 1 {
			t.Fatalf("rotatedSyncs=%d want 1", got)
		}
		aux.vlogMu.Lock()
		dirPending := aux.vlogDirSyncPending
		aux.vlogMu.Unlock()
		if dirPending {
			t.Fatal("aux3.vlogDirSyncPending still true after unmatched shared hot file sync")
		}
	})

	t.Run("closed_writer_still_syncs_pending_dir", func(t *testing.T) {
		l1 := lanes[1]
		l1.vlogMu.Lock()
		seq1 := l1.vlogSeq
		if l1.vlog != nil {
			_ = l1.vlog.Close()
			l1.vlog = nil
		}
		l1.vlogDirSyncPending = true
		l1.vlogDeferredRotationSyncPending.Store(true)
		l1.vlogMu.Unlock()
		fileID1, err := valuelog.EncodeFileID(uint32(l1.id), uint32(seq1))
		if err != nil {
			t.Fatalf("EncodeFileID: %v", err)
		}

		dirSyncCalls.Store(0)
		activeID, err := db.flushValueLogLaneForExternalRefFileIDs(l1, []uint32{fileID1}, true)
		if err != nil {
			t.Fatalf("flushValueLogLaneForExternalRefFileIDs(closed writer): %v", err)
		}
		if activeID != 0 {
			t.Fatalf("activeID=%d want 0 for closed writer", activeID)
		}
		requireW7CkptDirectorySyncCalls(t, dirSyncCalls.Load())
		l1.vlogMu.Lock()
		dirPending := l1.vlogDirSyncPending
		l1.vlogMu.Unlock()
		if dirPending {
			t.Fatal("l1.vlogDirSyncPending still true after closed-writer external-ref sync")
		}
	})
}

func TestW7CkptPressureEmptyCutShortCircuitsWithoutFlushing(t *testing.T) {
	limits := memtable.DefaultCOWLimits()
	limits.MaxInFlightBytes = 8 << 20
	limits.MaxTotalBytes = 32 << 20
	limits.MaxRetiredBytes = 32 << 20
	limits.MaxGenerationBytes = 4 << 20

	cache, backend := nativeNoWALFastBridgeFixtureWithLimits(t, limits)
	if err := cache.Set([]byte("k1"), bytes.Repeat([]byte("v"), 64)); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := cache.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Dirty a value-log lane without producing any unsealed COW cut.
	appender := newCachingValueLogAppender(cache, &cache.lanes[0])
	if _, err := appender.AppendValues([][]byte{bytes.Repeat([]byte("x"), 128)}); err != nil {
		t.Fatalf("AppendValues: %v", err)
	}
	cache.lanes[0].vlogDirty.Store(true)

	// Pressure-only materialization on an already-sealed empty cut with no staged
	// system ops must short-circuit cleanly BEFORE checkpointFlushValueLogLanes
	// and without entering flushCOWFrozenCutWithColumnCompaction.
	cache.flushMu.Lock()
	err := cache.materializeCOWPrefixProjectedLocked(context.Background(), false, nil, cowGenerationPressureMaterialization, nil, false)
	cache.flushMu.Unlock()
	if err != nil {
		t.Fatalf("empty pressure materialization: %v", err)
	}
	if !cache.lanes[0].vlogDirty.Load() {
		t.Fatal("empty pressure cut unexpectedly flushed value-log lanes")
	}

	// When staged system ops are pending, the pressure materialization must NOT
	// short-circuit: it must flush value-log lanes before publishing the root.
	if err := backend.StageSystemOps([]backenddb.SystemKVOp{{
		Key:   []byte("w7/staged-pressure-check"),
		Value: []byte("ok"),
	}}, nil); err != nil {
		t.Fatalf("StageSystemOps: %v", err)
	}
	if !backend.HasPendingStagedSystemOps() {
		t.Fatal("expected backend.HasPendingStagedSystemOps() == true")
	}

	cache.flushMu.Lock()
	err = cache.materializeCOWPrefixProjectedLocked(context.Background(), false, nil, cowGenerationPressureMaterialization, nil, false)
	cache.flushMu.Unlock()
	if err != nil {
		t.Fatalf("staged-system-op pressure materialization: %v", err)
	}
	if cache.lanes[0].vlogDirty.Load() {
		t.Fatal("staged-system-op pressure cut did not flush value-log lanes before publishing")
	}
	if backend.HasPendingStagedSystemOps() {
		t.Fatal("expected staged system ops to be drained by pressure materialization")
	}
}

func TestW7CkptPressureLoopDefersWhileCheckpointingAndWakesImmediately(t *testing.T) {
	db := &DB{}
	db.checkpointing.Store(true)
	var state cowGenerationPressureLoopState
	defer state.stop()

	// Must not attempt flushMu/maintainCOWGenerationPressure while a checkpoint
	// is already active; instead arm the checkpoint-deferred retry timer.
	state.maintain(db)
	if state.retryCh == nil {
		t.Fatal("expected pressure loop to arm retry timer while db.checkpointing is active")
	}
	if state.burstDeferred {
		t.Fatal("expected checkpointing retry not to be marked burstDeferred")
	}
	if !state.checkpointDeferred {
		t.Fatal("expected checkpointing retry to be marked checkpointDeferred")
	}

	// Signals arriving while the checkpoint is still running stay deferred.
	state.onFlushSignal(db)
	if state.retryCh == nil || !state.checkpointDeferred {
		t.Fatal("expected flush signal during active checkpoint to remain checkpointDeferred")
	}

	// As soon as the checkpoint clears db.checkpointing, the very next flush
	// signal must stop the 1s retry timer and proceed immediately (zero stall).
	db.checkpointing.Store(false)
	db.closing.Store(true) // make maintainCOWGenerationPressure return immediately
	state.onFlushSignal(db)
	if state.retryCh != nil {
		t.Fatal("expected post-checkpoint flush signal to clear retry timer immediately")
	}
	if state.checkpointDeferred {
		t.Fatal("expected checkpointDeferred to clear on immediate post-checkpoint wakeup")
	}
}

func BenchmarkW7CkptConcurrentAppendValues(b *testing.B) {
	const (
		width     = 16
		callers   = 4
		batchSize = 2048
	)
	vals := w7CkptMakeBSONLikePayloads(batchSize, 600, 42)
	db, _, cleanup := w7CkptOpenSharedHotLaneDB(b, Options{
		AllowUnsafe: true,
		RelaxedSync: true,
		DisableWAL:  true,
	}, width)
	defer cleanup()

	appender := newCachingValueLogAppender(db, &db.lanes[0])
	// Warm initial segment writers outside timed loop.
	if _, err := appender.AppendValues(vals[:width*2]); err != nil {
		b.Fatalf("warmup AppendValues: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		var wg sync.WaitGroup
		errCh := make(chan error, callers)
		for c := 0; c < callers; c++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := appender.AppendValues(vals); err != nil {
					errCh <- err
				}
			}()
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			b.Fatalf("AppendValues: %v", err)
		}
	}
	b.StopTimer()
	if err := appender.Sync(); err != nil {
		b.Fatalf("Sync: %v", err)
	}
}
