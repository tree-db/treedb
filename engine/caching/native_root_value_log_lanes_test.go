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
	"treedb.dev/engine/page"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/valuelog"
)

func TestNativeRootValueLogAppendWidth(t *testing.T) {
	for _, tc := range []struct {
		physical int
		logical  int
		want     int
	}{
		{1, 1, 1},
		{2, 2, 2},
		{2, 4, 2},
		{4, 4, 4},
		{4, 8, 4},
		{6, 12, 4},
		{8, 16, 8},
		{16, 32, 8},
		{64, 64, 8},
		{8, 2, 2},
		{0, 4, 4},
		{0, 16, 8},
	} {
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
	minPerVal := (valueLogSmallAppendSingleLaneBytes + len(values) - 1) / len(values)
	if minPerVal < 1024 {
		minPerVal = 1024
	}
	for i := range values {
		values[i] = bytes.Repeat([]byte{byte(i + 1)}, minPerVal+i)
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
	perVal := (valueLogSmallAppendSingleLaneBytes + len(values) - 1) / len(values)
	for i := range values {
		values[i] = bytes.Repeat([]byte{byte('a' + i)}, perVal)
	}
	if _, err := appender.AppendValues(values); err != nil {
		t.Fatalf("AppendValues: %v", err)
	}
	if err := appender.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	beforeSeq := make([]int, len(lanes))
	beforePath := make([]string, len(lanes))
	distinctPaths := make(map[string]struct{}, len(lanes))
	for i, l := range lanes {
		l.vlogMu.Lock()
		beforeSeq[i] = l.vlogSeq
		beforePath[i] = l.vlogPath
		l.vlogMu.Unlock()
		if beforePath[i] != "" {
			distinctPaths[beforePath[i]] = struct{}{}
		}
	}
	if len(distinctPaths) != len(lanes) {
		t.Fatalf("expected %d distinct nonempty shared writer paths before reconcile, got %d: %v", len(lanes), len(distinctPaths), beforePath)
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
		// Default caller path (allowOffLockBlockPrep == false) must stay on the
		// direct writer even for lanes belonging to nativeRootValueLogAppendLanes.
		foregroundPrepared, _, err := db.prepareAppendFrames(
			l, 0, nil, compressible, 8, 0, rawBytes,
			vlogWriteBlock, false, valuelog.BlockCodecSnappy, 0, 0, 0, time.Time{},
		)
		if err != nil {
			t.Fatalf("prepareAppendFrames(default foreground): %v", err)
		}
		if len(foregroundPrepared) != 0 {
			releasePreparedDictFrames(foregroundPrepared)
			putVlogPreparedFrames(foregroundPrepared)
			t.Fatalf("expected default foreground <128 KiB block batch to stay direct, got %d prepared frames", len(foregroundPrepared))
		}

		// Native-root appender caller path (allowOffLockBlockPrep == true) prepares
		// off-lock inline even below the 128 KiB worker threshold.
		incompPrepared, _, err := db.prepareAppendFramesWithOffLockBlockPrep(
			l, 0, nil, incompressible, 8, 0, incompBytes,
			vlogWriteBlock, false, valuelog.BlockCodecSnappy, 0, 0, 0, time.Time{}, true,
		)
		if err != nil {
			t.Fatalf("prepareAppendFramesWithOffLockBlockPrep(incompressible): %v", err)
		}
		if len(incompPrepared) == 0 {
			t.Fatalf("expected off-lock prepared frames on native-root caller path for incompressible <128 KiB batch")
		}
		releasePreparedDictFrames(incompPrepared)
		putVlogPreparedFrames(incompPrepared)

		for _, codec := range []valuelog.BlockCodec{valuelog.BlockCodecSnappy, valuelog.BlockCodecZSTD} {
			prepared, _, err := db.prepareAppendFramesWithOffLockBlockPrep(
				l, 0, nil, compressible, 8, 0, rawBytes,
				vlogWriteBlock, false, codec, 0, 0, 0, time.Time{}, true,
			)
			if err != nil {
				t.Fatalf("prepareAppendFramesWithOffLockBlockPrep(codec=%v): %v", codec, err)
			}
			if len(prepared) == 0 {
				t.Fatalf("expected off-lock prepared frames on native-root caller path (codec=%v), got 0", codec)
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
				t.Fatalf("expected compressed prepared frames on native-root caller path (codec=%v)", codec)
			}
		}
	}

	// Non-native-root lanes with default caller path leave <128 KiB block batches on the direct writer.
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

type blockPrepPathSpyWriter struct {
	*valuelog.Writer
	encodedCalls atomic.Int64
	directCalls  atomic.Int64
}

func (w *blockPrepPathSpyWriter) AppendEncodedFrameInto(body []byte, k int, dst []page.ValuePtr) ([]page.ValuePtr, error) {
	w.encodedCalls.Add(1)
	return w.Writer.AppendEncodedFrameInto(body, k, dst)
}

func (w *blockPrepPathSpyWriter) AppendFrameWithStatsInto(dictID uint64, dict []byte, records []valuelog.Record, dst []page.ValuePtr) ([]page.ValuePtr, valuelog.FrameStats, error) {
	w.directCalls.Add(1)
	return w.Writer.AppendFrameWithStatsInto(dictID, dict, records, dst)
}

func TestOffLockBlockPrepScopedToNativeRootAppenderPreservesForegroundBackoff(t *testing.T) {
	makeIncompressible := func(startRID uint64, count int) []valuelog.Record {
		recs := make([]valuelog.Record, count)
		for i := range recs {
			v := make([]byte, 2048)
			state := uint32(i + 29)
			for j := range v {
				state ^= state << 13
				state ^= state >> 17
				state ^= state << 5
				v[j] = byte(state)
			}
			recs[i] = valuelog.Record{RID: startRID + uint64(i), Value: v}
		}
		return recs
	}
	makeCompressible := func(startRID uint64, count int) []valuelog.Record {
		recs := make([]valuelog.Record, count)
		for i := range recs {
			recs[i] = valuelog.Record{
				RID:   startRID + uint64(i),
				Value: bytes.Repeat([]byte("compressible-payload-block-"), 64),
			}
		}
		return recs
	}

	for _, tc := range []struct {
		name      string
		policy    uint8
		laneCount int
		hotLanes  []int
		width     int
	}{
		{
			name:      "HotWarmCold",
			policy:    uint8(backenddb.ValueLogGenerationHotWarmCold),
			laneCount: 3,
			hotLanes:  []int{0},
			width:     4,
		},
		{
			name:      "ValueLogGenerationOff",
			policy:    uint8(backenddb.ValueLogGenerationOff),
			laneCount: 2,
			hotLanes:  nil,
			width:     1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "value-l0-000001.log")
			rawWriter, err := valuelog.NewWriter(path, page.ValueLogFileID(1))
			if err != nil {
				t.Fatalf("NewWriter: %v", err)
			}
			spy := &blockPrepPathSpyWriter{Writer: rawWriter}
			t.Cleanup(func() {
				if spy != nil {
					_ = spy.Close()
				}
			})

			db := &DB{
				closeCh:                  make(chan struct{}),
				valueLogGenerationPolicy: tc.policy,
				valueLogCompressionMode:  uint8(vlogCompressionBlock),
				valueLogBlockCodec:       valuelog.BlockCodecSnappy,
				valueLogBlockTargetBytes: 16 << 10,
				forceValueLogPointers:    true,
				lanes:                    make([]lane, tc.laneCount),
				valueLogHotLanes:         tc.hotLanes,
			}
			for i := range db.lanes {
				db.lanes[i].id = i
			}
			db.lanes[0].vlog = spy
			db.lanes[0].vlogPath = path
			db.initNativeRootValueLogAppendLanesWithWidth(tc.width)
			if !db.isNativeRootValueLogAppendLane(&db.lanes[0]) {
				t.Fatalf("test setup expected &db.lanes[0] in nativeRootValueLogAppendLanes")
			}

			// 1. Foreground <128 KiB incompressible batch on &db.lanes[0] must stay
			// on the direct writer and establish persistent writer backoff.
			if _, err := db.appendValueLog(&db.lanes[0], 0, nil, makeIncompressible(1, 8), journalDurabilityFlush); err != nil {
				t.Fatalf("foreground incompressible append: %v", err)
			}
			if got := spy.encodedCalls.Load(); got != 0 {
				t.Fatalf("foreground incompressible append used off-lock prepared path (%d calls), want 0", got)
			}
			directAfterIncomp := spy.directCalls.Load()
			if directAfterIncomp == 0 {
				t.Fatalf("foreground incompressible append did not hit direct writer")
			}

			// 2. Follow-up foreground <128 KiB compressible batch must ALSO stay on
			// the direct writer and skip compression because writer backoff persisted.
			if _, err := db.appendValueLog(&db.lanes[0], 0, nil, makeCompressible(100, 8), journalDurabilityFlush); err != nil {
				t.Fatalf("foreground backoff-skipped append: %v", err)
			}
			if got := spy.encodedCalls.Load(); got != 0 {
				t.Fatalf("foreground compressible append used off-lock prepared path (%d calls), want 0", got)
			}
			if got := spy.directCalls.Load(); got <= directAfterIncomp {
				t.Fatalf("foreground compressible append did not hit direct writer: before=%d after=%d", directAfterIncomp, got)
			}

			// 3. Native-root appender caller path on the same lane must prepare
			// off-lock and emit a compressed frame via AppendEncodedFrameInto.
			appender := &cachingValueLogAppender{db: db, lane: &db.lanes[0]}
			if _, err := appender.appendRecordsToLane(&db.lanes[0], makeCompressible(200, 8)); err != nil {
				t.Fatalf("cachingValueLogAppender.appendRecordsToLane: %v", err)
			}
			if got := spy.encodedCalls.Load(); got == 0 {
				t.Fatalf("cachingValueLogAppender.appendRecordsToLane did not prepare off-lock (encodedCalls=0)")
			}

			if err := spy.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			spy = nil

			headers := readValueLogFrameHeaders(t, path)
			if len(headers) < 3 {
				t.Fatalf("expected at least 3 frames, got %d", len(headers))
			}
			if headers[0].Flags&valuelog.FrameFlagCompressed != 0 {
				t.Fatalf("frame 0 (incompressible) unexpectedly compressed")
			}
			if headers[1].Flags&valuelog.FrameFlagCompressed != 0 {
				t.Fatalf("frame 1 (foreground follow-up) compressed despite persistent writer backoff")
			}
			if headers[len(headers)-1].Flags&valuelog.FrameFlagCompressed == 0 {
				t.Fatalf("last frame (native-root appender off-lock prep) was not compressed")
			}
		})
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

func TestNativeRootValueLogAppend_SmallBatchUsesSingleLane(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityWALOffRelaxed})
	if err != nil {
		t.Fatalf("backend Open: %v", err)
	}
	db, err := Open(dir, backend, Options{
		JournalLanes:             1,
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
	appender := newCachingValueLogAppender(db, &db.lanes[0]).(*cachingValueLogAppender)

	// Small batches (< 1 MiB) across appendRecords, AppendValues, and
	// AppendValuesWithMaxWorkers must stay on canonical lane 0 instead of
	// opening 4 tiny segment files.
	small := make([]valuelog.Record, 16)
	smallVals := make([][]byte, 16)
	for i := range small {
		v := bytes.Repeat([]byte{byte('a' + i)}, 1024)
		small[i] = valuelog.Record{RID: uint64(i + 1), Value: v}
		smallVals[i] = v
	}
	if _, err := appender.appendRecords(small); err != nil {
		t.Fatalf("appendRecords(small): %v", err)
	}
	if _, err := appender.AppendValues(smallVals); err != nil {
		t.Fatalf("AppendValues(small): %v", err)
	}
	if _, err := appender.AppendValuesWithMaxWorkers(smallVals, 4); err != nil {
		t.Fatalf("AppendValuesWithMaxWorkers(small): %v", err)
	}
	// Legacy selectors that would otherwise pick a non-zero lane must still stay on lane 0.
	if _, err := appender.appendRecords([]valuelog.Record{{RID: 2, Value: bytes.Repeat([]byte("s"), 1024)}}); err != nil {
		t.Fatalf("appendRecords(small RID=2): %v", err)
	}
	appender.nextLaneRR.Store(1)
	if _, err := appender.AppendValuesWithMaxWorkers(smallVals, 1); err != nil {
		t.Fatalf("AppendValuesWithMaxWorkers(small maxWorkers=1 nextLaneRR=1): %v", err)
	}
	openedAfterSmall := 0
	for i, l := range lanes {
		l.vlogMu.Lock()
		opened := l.vlogPath != "" || l.vlog != nil
		l.vlogMu.Unlock()
		if opened {
			openedAfterSmall++
			if i != 0 {
				t.Fatalf("expected small batch to stay on canonical lane 0, but lane %d opened", i)
			}
		}
	}
	if openedAfterSmall != 1 {
		t.Fatalf("openedAfterSmall = %d, want 1", openedAfterSmall)
	}

	// Large batch (>= 1 MiB) must still stripe across all 4 shared lanes.
	large := make([]valuelog.Record, 16)
	for i := range large {
		large[i] = valuelog.Record{RID: uint64(100 + i), Value: bytes.Repeat([]byte{byte('A' + i)}, 128<<10)}
	}
	if _, err := appender.appendRecords(large); err != nil {
		t.Fatalf("appendRecords(large): %v", err)
	}
	openedAfterLarge := 0
	for _, l := range lanes {
		l.vlogMu.Lock()
		opened := l.vlogPath != "" || l.vlog != nil
		l.vlogMu.Unlock()
		if opened {
			openedAfterLarge++
		}
	}
	if openedAfterLarge != 4 {
		t.Fatalf("openedAfterLarge = %d, want 4", openedAfterLarge)
	}
}

func TestNativeRootValueLogAppend_LargeSingletonsDistributeByRID(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityWALOffRelaxed})
	if err != nil {
		t.Fatalf("backend Open: %v", err)
	}
	db, err := Open(dir, backend, Options{
		JournalLanes:             1,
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
	appender := newCachingValueLogAppender(db, &db.lanes[0]).(*cachingValueLogAppender)
	payload := bytes.Repeat([]byte("L"), valueLogSmallAppendSingleLaneBytes)
	files := make(map[uint32]struct{}, len(lanes))
	for i := 0; i < len(lanes); i++ {
		ptrs, err := appender.AppendValues([][]byte{payload})
		if err != nil {
			t.Fatalf("AppendValues(large singleton %d): %v", i, err)
		}
		files[ptrs[0].FileID] = struct{}{}
	}
	if len(files) != len(lanes) {
		t.Fatalf("large singleton appends opened %d files, want %d: %v", len(files), len(lanes), files)
	}
}
