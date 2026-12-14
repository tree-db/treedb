package caching

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/valuelog"
)

func TestNativeRootValueLogAppendWidth(t *testing.T) {
	for _, tc := range []struct {
		physical int
		logical  int
		want     int
	}{{1, 1, 1}, {2, 2, 2}, {2, 4, 4}, {4, 4, 4}, {6, 12, 8}, {16, 32, 16}, {64, 64, 16}} {
		if got := nativeRootValueLogAppendWidth(tc.physical, tc.logical); got != tc.want {
			t.Fatalf("nativeRootValueLogAppendWidth(%d, %d)=%d want %d", tc.physical, tc.logical, got, tc.want)
		}
	}
}

func TestNextNativeRootValueLogAppendSeqRejectsExhaustion(t *testing.T) {
	db := &DB{nativeRootValueLogAppendShared: true}
	db.nativeRootValueLogAppendLanes = []*lane{{id: 0}}
	db.nativeRootValueLogAppendSeq.Store(leafLogMaxSegmentSeqForTest)
	if _, err := db.nextNativeRootValueLogAppendSeq(); err == nil || !strings.Contains(err.Error(), "sequence space exhausted") {
		t.Fatalf("nextNativeRootValueLogAppendSeq exhaustion error=%v, want sequence space exhausted", err)
	}
	if got := db.nativeRootValueLogAppendSeq.Load(); got != leafLogMaxSegmentSeqForTest {
		t.Fatalf("sequence advanced after exhaustion: got %d want %d", got, uint32(leafLogMaxSegmentSeqForTest))
	}
}

func TestCachingValueLogAppenderIndependentHotWritersPreserveOrderAfterReopen(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("backend Open: %v", err)
	}
	db, err := Open(dir, backend, Options{
		JournalLanes:             3,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationHotWarmCold),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("cache Open: %v", err)
	}

	lanes := db.nativeRootValueLogAppendLanesSnapshot()
	if len(lanes) < 2 {
		db.initNativeRootValueLogAppendLanesWithWidth(4)
		db.valueLogReader.SetMultiCurrentWritableLane(0, true)
		backend.SetMultiCurrentWritableValueLogLane(0, true)
		for _, l := range db.nativeRootValueLogAppendAuxLanesSnapshot() {
			db.startVlogWriter(l)
		}
		lanes = db.nativeRootValueLogAppendLanesSnapshot()
	}
	for i, l := range lanes {
		if l.id != 0 || l.vlogGenerationClass != vlogGenerationClassHot {
			t.Fatalf("writer %d topology=(lane=%d class=%d), want logical hot lane 0", i, l.id, l.vlogGenerationClass)
		}
	}
	if got := []uint8{db.lanes[0].vlogGenerationClass, db.lanes[1].vlogGenerationClass, db.lanes[2].vlogGenerationClass}; got[0] != vlogGenerationClassHot || got[1] != vlogGenerationClassWarm || got[2] != vlogGenerationClassCold {
		t.Fatalf("journal generation topology=%v want hot/warm/cold", got)
	}

	values := make([][]byte, len(lanes)*8)
	for i := range values {
		values[i] = bytes.Repeat([]byte{byte(i + 1)}, 1024+i)
	}
	ptrs, err := backend.AppendValueLogValues(values)
	if err != nil {
		_ = db.Close()
		_ = backend.Close()
		t.Fatalf("AppendValueLogValues: %v", err)
	}
	files := make(map[uint32]struct{}, len(lanes))
	for i, ptr := range ptrs {
		laneID, _ := valuelog.DecodeFileID(ptr.FileID)
		if laneID != 0 {
			t.Fatalf("value %d used logical lane %d want hot lane 0", i, laneID)
		}
		files[ptr.FileID] = struct{}{}
		got, err := db.ReadValueLogRecord(ptr)
		if err != nil {
			t.Fatalf("read value %d: %v", i, err)
		}
		if !bytes.Equal(got, values[i]) {
			t.Fatalf("read value %d mismatch", i)
		}
	}
	if len(files) != len(lanes) {
		t.Fatalf("physical current files=%d want %d", len(files), len(lanes))
	}
	stats := db.Stats()
	for key, want := range map[string]string{
		"treedb.cache.journal_lanes.effective":                     "3",
		"treedb.cache.journal_lanes.hot":                           "1",
		"treedb.cache.journal_lanes.warm":                          "1",
		"treedb.cache.journal_lanes.cold":                          "1",
		"treedb.cache.native_root_vlog_append.writers":             strconv.Itoa(len(lanes)),
		"treedb.cache.native_root_vlog_append.shared_logical_lane": "true",
	} {
		if got := stats[key]; got != want {
			t.Fatalf("stat %s=%q want %q", key, got, want)
		}
	}
	for i := range lanes {
		if got := stats["treedb.cache.native_root_vlog_append.writer."+strconv.Itoa(i)+".records_total"]; got == "" || got == "0" {
			t.Fatalf("writer %d records_total=%q want non-zero", i, got)
		}
	}
	segments, err := (&cachingValueLogAppender{db: db, lane: &db.lanes[0]}).CurrentValueLogSegmentsSnapshot()
	if err != nil {
		t.Fatalf("CurrentValueLogSegmentsSnapshot: %v", err)
	}
	wantSegments := len(db.lanes) + len(lanes) - 1
	if len(segments) != wantSegments {
		t.Fatalf("current segments=%d want canonical plus auxiliary writers=%d", len(segments), wantSegments)
	}
	if err := backend.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	if err := db.Close(); err != nil {
		_ = backend.Close()
		t.Fatalf("close cache: %v", err)
	}
	if err := backend.Close(); err != nil {
		t.Fatalf("close backend: %v", err)
	}

	reopenedBackend, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("reopen backend: %v", err)
	}
	reopened, err := Open(dir, reopenedBackend, Options{
		JournalLanes:             3,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationHotWarmCold),
	})
	if err != nil {
		_ = reopenedBackend.Close()
		t.Fatalf("reopen cache: %v", err)
	}
	defer func() {
		_ = reopened.Close()
		_ = reopenedBackend.Close()
	}()
	for i, ptr := range ptrs {
		got, err := reopened.ReadValueLogRecord(ptr)
		if err != nil {
			t.Fatalf("reopen read value %d: %v", i, err)
		}
		if !bytes.Equal(got, values[i]) {
			t.Fatalf("reopen read value %d mismatch", i)
		}
	}
}

func TestCachingValueLogAppenderSyncsAuxiliaryHotWriters(t *testing.T) {
	db := &DB{lanes: make([]lane, 1), nativeRootValueLogAppendShared: true}
	aux := &lane{id: 0}
	db.nativeRootValueLogAppendLanes = []*lane{&db.lanes[0], aux}
	writers := []*vlogDirtyOrderWriter{{}, {}}
	for i, l := range db.nativeRootValueLogAppendLanes {
		l.vlog = writers[i]
		l.vlogSyncPending.Store(true)
	}

	if err := (&cachingValueLogAppender{db: db, lane: &db.lanes[0]}).Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	for i, writer := range writers {
		if got := writer.syncs.Load(); got != 1 {
			t.Fatalf("writer %d syncs=%d want 1", i, got)
		}
	}
}

func TestReconcileSplitValueLogWritersDoesNotSpuriouslyRotateSharedNativeRootLanes(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("backend Open: %v", err)
	}
	db, err := Open(dir, backend, Options{
		JournalLanes:             3,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationHotWarmCold),
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("caching Open: %v", err)
	}
	defer func() {
		_ = db.Close()
		_ = backend.Close()
	}()

	db.initNativeRootValueLogAppendLanesWithWidth(4)
	lanes := db.nativeRootValueLogAppendLanesSnapshot()
	if len(lanes) != 4 || !db.nativeRootValueLogAppendShared {
		t.Fatalf("expected 4 shared native-root append lanes, got len=%d shared=%v", len(lanes), db.nativeRootValueLogAppendShared)
	}
	db.valueLogReader.SetMultiCurrentWritableLane(0, true)
	backend.SetMultiCurrentWritableValueLogLane(0, true)

	appender := newCachingValueLogAppender(db, &db.lanes[0])
	values := make([][]byte, 16)
	for i := range values {
		values[i] = bytes.Repeat([]byte{byte('a' + i)}, 256)
	}
	if _, err := appender.AppendValues(values); err != nil {
		t.Fatalf("AppendValues: %v", err)
	}
	if err := appender.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	beforeSeq := make([]int, len(lanes))
	beforePath := make([]string, len(lanes))
	for i, l := range lanes {
		l.vlogMu.Lock()
		beforeSeq[i] = l.vlogSeq
		beforePath[i] = l.vlogPath
		l.vlogMu.Unlock()
	}

	beforeEntries, err := os.ReadDir(db.valueLogDir)
	if err != nil {
		t.Fatalf("ReadDir before reconcile: %v", err)
	}
	beforeNames := make(map[string]struct{}, len(beforeEntries))
	for _, entry := range beforeEntries {
		beforeNames[entry.Name()] = struct{}{}
	}

	if err := db.reconcileSplitValueLogWritersAfterBackendMaintenance(); err != nil {
		t.Fatalf("reconcileSplitValueLogWritersAfterBackendMaintenance: %v", err)
	}

	for i, l := range lanes {
		l.vlogMu.Lock()
		gotSeq := l.vlogSeq
		gotPath := l.vlogPath
		l.vlogMu.Unlock()
		if gotSeq != beforeSeq[i] || gotPath != beforePath[i] {
			t.Fatalf("lane %d spuriously rotated during reconcile: before=(%d, %q) after=(%d, %q)", i, beforeSeq[i], beforePath[i], gotSeq, gotPath)
		}
	}

	entries, err := os.ReadDir(db.valueLogDir)
	if err != nil {
		t.Fatalf("ReadDir valueLogDir: %v", err)
	}
	for _, entry := range entries {
		if _, existed := beforeNames[entry.Name()]; !existed {
			t.Fatalf("reconcile unexpectedly created value-log file: %s", entry.Name())
		}
		if strings.HasPrefix(entry.Name(), "value-l0-") {
			info, err := entry.Info()
			if err != nil {
				t.Fatalf("Info %s: %v", entry.Name(), err)
			}
			if info.Size() == 0 {
				t.Fatalf("unexpected zero-byte lane-0 value-log file: %s", entry.Name())
			}
		}
	}
}

func TestBeginValueLogMaintenanceFenceSkipsEmptySegments(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("backend Open: %v", err)
	}
	db, err := Open(dir, backend, Options{
		JournalLanes: 1,
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("caching Open: %v", err)
	}
	defer func() {
		_ = db.Close()
		_ = backend.Close()
	}()

	l := &db.lanes[0]
	l.vlogMu.Lock()
	if err := db.rotateValueLogMuHeld(l); err != nil {
		l.vlogMu.Unlock()
		t.Fatalf("initial rotate: %v", err)
	}
	beforeSeq := l.vlogSeq
	beforePath := l.vlogPath
	l.vlogMu.Unlock()

	unlock, err := db.BeginValueLogMaintenanceFence(context.Background())
	if err != nil {
		t.Fatalf("BeginValueLogMaintenanceFence: %v", err)
	}
	unlock()

	l.vlogMu.Lock()
	afterSeq := l.vlogSeq
	afterPath := l.vlogPath
	l.vlogMu.Unlock()
	if afterSeq != beforeSeq || afterPath != beforePath {
		t.Fatalf("BeginValueLogMaintenanceFence rotated empty segment: before=(%d, %q) after=(%d, %q)", beforeSeq, beforePath, afterSeq, afterPath)
	}
}

func TestNativeRootValueLogAppendLanesOffLockBlockPrepAndWorkerPropagation(t *testing.T) {
	db := &DB{
		closeCh:                  make(chan struct{}),
		valueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationHotWarmCold),
		valueLogCompressionMode:  uint8(vlogCompressionBlock),
		valueLogBlockCodec:       valuelog.BlockCodecSnappy,
		lanes:                    make([]lane, 3),
		valueLogHotLanes:         []int{0},
	}
	for i := range db.lanes {
		db.lanes[i].id = i
	}
	db.lanes[0].vlogPrepMu.Lock()
	db.lanes[0].vlogPrepMaxWorkers = 4
	db.lanes[0].vlogPrepMu.Unlock()

	db.initNativeRootValueLogAppendLanesWithWidth(4)
	lanes := db.nativeRootValueLogAppendLanesSnapshot()
	if len(lanes) != 4 {
		t.Fatalf("nativeRootValueLogAppendLanes len=%d want 4", len(lanes))
	}
	for i, l := range lanes {
		l.vlogPrepMu.Lock()
		gotWorkers := l.vlogPrepMaxWorkers
		l.vlogPrepMu.Unlock()
		if gotWorkers != 4 {
			t.Fatalf("native-root lane %d vlogPrepMaxWorkers=%d want 4", i, gotWorkers)
		}
	}

	// Build a <128 KiB per-lane batch (matching BuildNativeOrderedRootColdScan
	// stride sizes across 16 lanes) so worker prep is skipped and inline off-lock
	// compression must run on nativeRootValueLogAppendLanes.
	compressible := make([]valuelog.Record, 32)
	rawBytes := 0
	for i := range compressible {
		v := bytes.Repeat([]byte("native-root-cold-scan-bson-doc-"), 32)
		compressible[i] = valuelog.Record{RID: uint64(i + 1), Value: v}
		rawBytes += len(v)
	}
	if rawBytes >= 128<<10 {
		t.Fatalf("test setup expected <128 KiB batch, got %d", rawBytes)
	}

	// Poison a pooled preparer with an incompressible batch first so we verify
	// ResetCompressionHints prevents stale backoff hints across callers.
	incompressible := make([]valuelog.Record, 16)
	incompBytes := 0
	for i := range incompressible {
		v := make([]byte, 1024)
		state := uint32(i + 17)
		for j := range v {
			state ^= state << 13
			state ^= state >> 17
			state ^= state << 5
			v[j] = byte(state)
		}
		incompressible[i] = valuelog.Record{RID: uint64(1000 + i), Value: v}
		incompBytes += len(v)
	}
	for _, l := range lanes {
		incompPrepared, _, err := db.prepareAppendFrames(
			l, 0, nil, incompressible, 8, 0, incompBytes,
			vlogWriteBlock, false, valuelog.BlockCodecSnappy, 0, 0, 0, time.Time{},
		)
		if err != nil {
			t.Fatalf("prepareAppendFrames(incompressible): %v", err)
		}
		if len(incompPrepared) == 0 {
			t.Fatalf("expected off-lock prepared frames on native-root lane for incompressible <128 KiB batch")
		}
		releasePreparedDictFrames(incompPrepared)
		putVlogPreparedFrames(incompPrepared)

		for _, codec := range []valuelog.BlockCodec{valuelog.BlockCodecSnappy, valuelog.BlockCodecZSTD} {
			prepared, _, err := db.prepareAppendFrames(
				l, 0, nil, compressible, 8, 0, rawBytes,
				vlogWriteBlock, false, codec, 0, 0, 0, time.Time{},
			)
			if err != nil {
				t.Fatalf("prepareAppendFrames(codec=%v): %v", codec, err)
			}
			if len(prepared) == 0 {
				t.Fatalf("expected off-lock prepared frames on native-root lane (codec=%v), got 0", codec)
			}
			keptAny := false
			for _, f := range prepared {
				if f.stats.Kept {
					keptAny = true
					break
				}
			}
			releasePreparedDictFrames(prepared)
			putVlogPreparedFrames(prepared)
			if !keptAny {
				t.Fatalf("expected compressed prepared frames on native-root lane (codec=%v)", codec)
			}
		}
	}

	// Non-native-root lanes still leave <128 KiB block batches on the direct writer.
	nonNativePrepared, _, err := db.prepareAppendFrames(
		&db.lanes[1], 0, nil, compressible, 8, 0, rawBytes,
		vlogWriteBlock, false, valuelog.BlockCodecSnappy, 0, 0, 0, time.Time{},
	)
	if err != nil {
		t.Fatalf("prepareAppendFrames(non-native): %v", err)
	}
	if len(nonNativePrepared) != 0 {
		releasePreparedDictFrames(nonNativePrepared)
		putVlogPreparedFrames(nonNativePrepared)
		t.Fatalf("expected non-native-root lane <128 KiB block batch to stay direct, got %d prepared frames", len(nonNativePrepared))
	}
}

func TestSyncValueLogDirCoalescedConcurrencyErrorAndOrdering(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("directory fsync coalescing is a no-op on windows")
	}

	t.Run("Coalesces16ConcurrentCallersWithHappensAfterOrdering", func(t *testing.T) {
		const callers = 16
		dir := t.TempDir()
		var created [callers]atomic.Bool
		var synced [callers]atomic.Bool
		var syncCalls atomic.Int64

		db := &DB{}
		db.valueLogDirSyncFn = func(cleanDir string) error {
			callNum := syncCalls.Add(1)
			// Snapshot which creations strictly preceded this sync start.
			var seen [callers]bool
			for i := 0; i < callers; i++ {
				seen[i] = created[i].Load()
			}
			if callNum == 1 {
				entry := db.valueLogDirSyncEntry(cleanDir)
				deadline := time.Now().Add(5 * time.Second)
				for entry.want.Load() < callers && time.Now().Before(deadline) {
					runtime.Gosched()
				}
			}
			if err := syncValueLogDirectory(cleanDir); err != nil {
				return err
			}
			for i := 0; i < callers; i++ {
				if seen[i] {
					synced[i].Store(true)
				}
			}
			return nil
		}

		var wg sync.WaitGroup
		errs := make(chan error, callers)
		for i := 0; i < callers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				path := filepath.Join(dir, fmt.Sprintf("value-l0-%06d.log", idx+1))
				f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
				if err != nil {
					errs <- err
					return
				}
				if err := f.Close(); err != nil {
					errs <- err
					return
				}
				created[idx].Store(true)
				if err := db.syncValueLogDirCoalesced(dir); err != nil {
					errs <- err
					return
				}
				if !synced[idx].Load() {
					errs <- fmt.Errorf("caller %d returned without a sync starting strictly after its O_CREATE", idx)
				}
			}(i)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("concurrent coalesced dir sync failed: %v", err)
		}
		if got := syncCalls.Load(); got < 1 || got >= callers {
			t.Fatalf("coalesced dir sync calls=%d, want 1 <= calls < %d", got, callers)
		}
	})

	t.Run("ErrorPropagationDoesNotAdvanceDone", func(t *testing.T) {
		dir := t.TempDir()
		injectedErr := errors.New("injected dir fsync failure")
		var fail atomic.Bool
		fail.Store(true)
		var calls atomic.Int64

		db := &DB{
			valueLogDirSyncFn: func(cleanDir string) error {
				calls.Add(1)
				if fail.Load() {
					return injectedErr
				}
				return nil
			},
		}

		if err := db.syncValueLogDirCoalesced(dir); !errors.Is(err, injectedErr) {
			t.Fatalf("first sync error=%v, want %v", err, injectedErr)
		}
		entry := db.valueLogDirSyncEntry(dir)
		if got := entry.done.Load(); got != 0 {
			t.Fatalf("entry.done advanced on error: got %d want 0", got)
		}

		// Second call while still failing must still invoke syncFn and fail.
		if err := db.syncValueLogDirCoalesced(dir); !errors.Is(err, injectedErr) {
			t.Fatalf("second sync error=%v, want %v", err, injectedErr)
		}
		if got := entry.done.Load(); got != 0 {
			t.Fatalf("entry.done advanced on second error: got %d want 0", got)
		}

		// Once error clears, next call succeeds and advances done to want.
		fail.Store(false)
		if err := db.syncValueLogDirCoalesced(dir); err != nil {
			t.Fatalf("recovery sync error=%v, want nil", err)
		}
		if got, want := entry.done.Load(), entry.want.Load(); got != want || want < 3 {
			t.Fatalf("after recovery done=%d want=%d (expected equal and >= 3)", got, want)
		}
		if got := calls.Load(); got != 3 {
			t.Fatalf("syncFn calls=%d want 3", got)
		}
	})

	t.Run("SharedNativeRootLaneCreationCoalescesAndRespectsDurabilityCut", func(t *testing.T) {
		dir := t.TempDir()
		backend, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
		if err != nil {
			t.Fatalf("backend Open: %v", err)
		}
		db, err := Open(dir, backend, Options{
			JournalLanes:             3,
			ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationHotWarmCold),
		})
		if err != nil {
			_ = backend.Close()
			t.Fatalf("cache Open: %v", err)
		}
		defer func() {
			_ = db.Close()
			_ = backend.Close()
		}()

		const width = 8
		db.initNativeRootValueLogAppendLanesWithWidth(width)
		db.valueLogReader.SetMultiCurrentWritableLane(0, true)
		backend.SetMultiCurrentWritableValueLogLane(0, true)
		lanes := db.nativeRootValueLogAppendLanesSnapshot()
		if len(lanes) != width {
			t.Fatalf("lanes len=%d want %d", len(lanes), width)
		}

		const concurrentWidth = width - 1
		var coalescedCalls atomic.Int64
		db.valueLogDirSyncFn = func(cleanDir string) error {
			callNum := coalescedCalls.Add(1)
			if callNum == 1 {
				entry := db.valueLogDirSyncEntry(cleanDir)
				deadline := time.Now().Add(5 * time.Second)
				for entry.want.Load() < concurrentWidth && time.Now().Before(deadline) {
					runtime.Gosched()
				}
			}
			return syncValueLogDirectory(cleanDir)
		}

		var wg sync.WaitGroup
		errs := make(chan error, concurrentWidth)
		for _, l := range lanes[:concurrentWidth] {
			wg.Add(1)
			go func(target *lane) {
				defer wg.Done()
				target.vlogMu.Lock()
				defer target.vlogMu.Unlock()
				if err := db.ensureValueLogWriterMuHeld(target); err != nil {
					errs <- err
				}
			}(l)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("ensureValueLogWriterMuHeld: %v", err)
		}
		if got := coalescedCalls.Load(); got < 1 || got >= concurrentWidth {
			t.Fatalf("shared native-root creation coalesced dir sync calls=%d, want 1 <= calls < %d", got, concurrentWidth)
		}

		// When durabilitycut is enabled, new shared lane creation must use the
		// standard valuelog.NewWriterWithMetadata path without coalescing.
		var cutEvents atomic.Int64
		restore := durabilitycut.Install(func(e durabilitycut.Event) error {
			if e.Point == durabilitycut.BeforeNewFileDirectorySync {
				cutEvents.Add(1)
			}
			return nil
		})
		defer restore()

		beforeCalls := coalescedCalls.Load()
		lastLane := lanes[width-1]
		lastLane.vlogMu.Lock()
		if err := db.ensureValueLogWriterMuHeld(lastLane); err != nil {
			lastLane.vlogMu.Unlock()
			t.Fatalf("ensureValueLogWriterMuHeld under durabilitycut: %v", err)
		}
		lastLane.vlogMu.Unlock()
		if got := cutEvents.Load(); got != 1 {
			t.Fatalf("durabilitycut BeforeNewFileDirectorySync events=%d, want 1", got)
		}
		if got := coalescedCalls.Load(); got != beforeCalls {
			t.Fatalf("durabilitycut lane creation should bypass coalesced dir sync: calls before=%d after=%d", beforeCalls, got)
		}
	})
}
