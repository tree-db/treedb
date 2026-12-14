package caching

import (
	"bytes"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/durabilitycut"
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
	singleVals := w7CkptMakeBSONLikePayloads(width*4, 600, 1)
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
		batchesPerCal = 16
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
				vals := w7CkptMakeBSONLikePayloads(batchSize, 600, cid*1000+b)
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

func TestW7CkptSharedLaneDeferredDirSyncExternalCommandWAL(t *testing.T) {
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

	// Initial creation under ExternalCommandWAL must defer directory sync instead
	// of blocking under l.vlogMu during PrepareBuild.
	appender := newCachingValueLogAppender(db, &db.lanes[0]).(*cachingValueLogAppender)
	vals := w7CkptMakeBSONLikePayloads(width*8, 600, 99)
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
	// clear pending flags across all lanes with < width fsync(dir) calls.
	var dirSyncCalls atomic.Int64
	db.valueLogDirSyncFn = func(cleanDir string) error {
		dirSyncCalls.Add(1)
		return syncValueLogDirectory(cleanDir)
	}
	if err := db.checkpointFlushValueLogLanes(); err != nil {
		t.Fatalf("checkpointFlushValueLogLanes: %v", err)
	}
	if got := dirSyncCalls.Load(); got != 1 {
		t.Fatalf("coalesced dir sync calls=%d want 1", got)
	}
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
}

func TestW7CkptPressureLoopDefersWhileCheckpointing(t *testing.T) {
	db := &DB{}
	db.checkpointing.Store(true)
	var state cowGenerationPressureLoopState
	defer state.stop()

	// Must not attempt flushMu/maintainCOWGenerationPressure while a checkpoint
	// is already active; instead re-arm the bounded retry timer.
	state.maintain(db)
	if state.retryCh == nil {
		t.Fatal("expected pressure loop to arm retry timer while db.checkpointing is active")
	}
	if state.burstDeferred {
		t.Fatal("expected checkpointing retry not to be marked burstDeferred")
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
