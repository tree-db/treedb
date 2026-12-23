package caching

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/valuelog"
)

// Retained pruning must not confuse an original Manager's pinned zombie with
// an orphan. Its second Manager cannot see the first Manager's Set references.
func TestRetainedPrunePreservesBackendTrackedZombieUntilLastSnapshot(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := backend.Close(); err != nil {
			t.Errorf("backend Close: %v", err)
		}
	})
	database, err := Open(dir, backend, Options{
		DisableWAL: true, RelaxedSync: true, AllowUnsafe: true,
		FlushThreshold: 256 << 20, MemtableShards: 1, JournalLanes: 1,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationOff),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := database.Close(); err != nil {
			t.Errorf("cache Close: %v", err)
		}
	})

	// The original Set owns a valid pointer even though neither current index
	// nor either recovery root references this segment. No stable token is
	// fabricated: the regression is the ordinary snapshot's Manager/File pin.
	fileID, err := valuelog.EncodeFileID(0, 100)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(database.valueLogDir, valueLogName(0, 100))
	writer, err := valuelog.NewWriter(path, fileID)
	if err != nil {
		t.Fatal(err)
	}
	value := bytes.Repeat([]byte("held original persistent pointer|"), 64)
	ptr, appendErr := writer.Append(0, nil, 1, value)
	if err := errors.Join(appendErr, writer.Close()); err != nil {
		t.Fatal(err)
	}
	if err := backend.RefreshValueLogSet(); err != nil {
		t.Fatal(err)
	}
	if err := database.valueLogReader.RegisterSegment(path, fileID); err != nil {
		t.Fatal(err)
	}
	held, last := backend.AcquireSnapshot(), backend.AcquireSnapshot()
	t.Cleanup(func() {
		if err := errors.Join(held.Close(), last.Close()); err != nil {
			t.Errorf("snapshot Close: %v", err)
		}
	})
	if held == nil || last == nil {
		t.Fatal("missing original snapshots")
	}
	original, identity, err := held.PinnedValueLogFile(fileID)
	if err != nil {
		t.Fatal(err)
	}
	originalInfo, err := original.Stat()
	if err != nil {
		t.Fatal(err)
	}
	checkHeld := func(snapshot *backenddb.Snapshot) {
		t.Helper()
		file, currentIdentity, err := snapshot.PinnedValueLogFile(fileID)
		if err != nil || currentIdentity != identity {
			t.Fatalf("original pointer identity changed: identity=%v err=%v", currentIdentity, err)
		}
		got, err := valuelog.ReadAt(file, ptr, true)
		if err != nil || !bytes.Equal(got, value) {
			t.Fatalf("held pointer read: bytes=%d err=%v", len(got), err)
		}
		info, err := os.Stat(path)
		if err != nil || !os.SameFile(originalInfo, info) {
			t.Fatalf("held pointer lost original linked file: %v", err)
		}
	}
	checkHeld(held)
	if err := backend.MarkValueLogZombie(fileID); err != nil {
		t.Fatalf("first retirement: %v", err)
	}
	checkHeld(held)

	seedRetainedPrunePressure(database, path, int64(len(value)))
	for attempt := 0; attempt < 2; attempt++ {
		database.markValueLogRetain(path)
		// Exercise the exact cached orphan-fallback dispatch after backend
		// retirement, without depending on a background scheduler interleaving.
		stats, ran := database.runRetainedValueLogPruneInline(true, map[uint32]struct{}{fileID: {}})
		if !ran || stats.ScanError || stats.ObservedSourceZombieMarkedSegments != 1 || stats.ObservedSourceRemovedSegments != 0 {
			t.Fatalf("repeat %d treated tracked zombie as orphan: ran=%t stats=%+v", attempt, ran, stats)
		}
		checkHeld(held)
	}
	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	checkHeld(last)
	if err := backend.MarkValueLogZombie(fileID); err != nil {
		t.Fatalf("retirement with only last snapshot: %v", err)
	}
	if err := last.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("unreachable original file survived last snapshot: %v", err)
	}
	if err := backend.MarkValueLogZombie(fileID); !errors.Is(err, valuelog.ErrFileNotFound) {
		t.Fatalf("genuinely absent original file error=%v, want ErrFileNotFound", err)
	}
	stats, ran := database.runRetainedValueLogPruneInline(true, map[uint32]struct{}{fileID: {}})
	if !ran || stats.ScanError || database.valueLogRetained(path) {
		t.Fatalf("completed retirement left cached retention: ran=%t stats=%+v", ran, stats)
	}
}

type recordingBatchZombieBackend struct {
	*MockBackend
	singleCalls int
	batchCalls  int
	lastIDs     []uint32
	outcomes    map[uint32]error
}

func (b *recordingBatchZombieBackend) MarkValueLogZombie(id uint32) error {
	b.singleCalls++
	return b.outcomes[id]
}

func (b *recordingBatchZombieBackend) MarkValueLogZombies(_ context.Context, ids []uint32) (map[uint32]error, error) {
	b.batchCalls++
	b.lastIDs = append([]uint32(nil), ids...)
	out := make(map[uint32]error, len(ids))
	for _, id := range ids {
		out[id] = b.outcomes[id]
	}
	return out, nil
}

func TestRetainedPrune_ObservedSourceFastPathBatchesMarkValueLogZombies(t *testing.T) {
	dir := t.TempDir()
	mock := NewMockBackend()
	backend := &recordingBatchZombieBackend{
		MockBackend: mock,
		outcomes:    make(map[uint32]error),
	}
	database, err := Open(dir, backend, Options{
		DisableWAL: true, RelaxedSync: true, AllowUnsafe: true,
		FlushThreshold: 256 << 20, MemtableShards: 1, JournalLanes: 1,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationOff),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })

	var paths [3]string
	var ids [3]uint32
	observed := make(map[uint32]struct{}, 3)
	for i := 0; i < 3; i++ {
		id, err := valuelog.EncodeFileID(0, uint32(200+i))
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
		paths[i] = filepath.Join(database.valueLogDir, valueLogName(0, 200+i))
		w, err := valuelog.NewWriter(paths[i], id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Append(0, nil, uint64(i+1), bytes.Repeat([]byte("z"), 128)); err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		database.markValueLogRetain(paths[i])
		seedRetainedPrunePressure(database, paths[i], 128)
		observed[id] = struct{}{}
	}
	// 0: marked ok, 1: deferred, 2: missing orphan (removed)
	backend.outcomes[ids[0]] = nil
	backend.outcomes[ids[1]] = backenddb.ErrValueLogZombieDeferred
	backend.outcomes[ids[2]] = valuelog.ErrFileNotFound

	stats, ran := database.runRetainedValueLogPruneInline(true, observed)
	if !ran || stats.ScanError {
		t.Fatalf("unexpected prune result: ran=%t stats=%+v", ran, stats)
	}
	if backend.batchCalls != 1 {
		t.Fatalf("batchCalls=%d want 1", backend.batchCalls)
	}
	if backend.singleCalls != 0 {
		t.Fatalf("singleCalls=%d want 0 (expected batch path)", backend.singleCalls)
	}
	if len(backend.lastIDs) != 3 {
		t.Fatalf("lastIDs=%v want 3 IDs", backend.lastIDs)
	}
	if stats.ObservedSourceZombieMarkedSegments != 1 {
		t.Fatalf("ObservedSourceZombieMarkedSegments=%d want 1 (stats=%+v)", stats.ObservedSourceZombieMarkedSegments, stats)
	}
	if stats.ObservedSourceRemovedSegments != 1 {
		t.Fatalf("ObservedSourceRemovedSegments=%d want 1 (stats=%+v)", stats.ObservedSourceRemovedSegments, stats)
	}
	if !database.valueLogRetained(paths[1]) {
		t.Fatalf("expected deferred segment %s to remain retained", paths[1])
	}
}

func TestRetainedPrune_FullScanLoopBatchesMarkValueLogZombies(t *testing.T) {
	dir := t.TempDir()
	mock := NewMockBackend()
	backend := &recordingBatchZombieBackend{
		MockBackend: mock,
		outcomes:    make(map[uint32]error),
	}
	database, err := Open(dir, backend, Options{
		DisableWAL: true, RelaxedSync: true, AllowUnsafe: true,
		FlushThreshold: 256 << 20, MemtableShards: 1, JournalLanes: 1,
		ValueLogGenerationPolicy: uint8(backenddb.ValueLogGenerationOff),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })

	var paths [3]string
	var ids [3]uint32
	for i := 0; i < 3; i++ {
		id, err := valuelog.EncodeFileID(0, uint32(250+i))
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
		paths[i] = filepath.Join(database.valueLogDir, valueLogName(0, 250+i))
		w, err := valuelog.NewWriter(paths[i], id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Append(0, nil, uint64(i+1), bytes.Repeat([]byte("q"), 128)); err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		database.markValueLogRetain(paths[i])
		seedRetainedPrunePressure(database, paths[i], 128)
	}
	backend.outcomes[ids[0]] = nil
	backend.outcomes[ids[1]] = backenddb.ErrValueLogZombieDeferred
	backend.outcomes[ids[2]] = valuelog.ErrFileNotFound

	// Force=true with empty observedSourceIDs exercises the full-scan retained
	// prune loop (caching/db.go:8327) rather than the observed-source fast path.
	stats, ran := database.runRetainedValueLogPruneInline(true, nil)
	if !ran || stats.ScanError {
		t.Fatalf("unexpected prune result: ran=%t stats=%+v", ran, stats)
	}
	if backend.batchCalls != 1 {
		t.Fatalf("batchCalls=%d want 1", backend.batchCalls)
	}
	if backend.singleCalls != 0 {
		t.Fatalf("singleCalls=%d want 0 (expected batch path in full loop)", backend.singleCalls)
	}
	if len(backend.lastIDs) != 3 {
		t.Fatalf("lastIDs=%v want 3 IDs", backend.lastIDs)
	}
	if stats.ZombieMarkedSegments != 1 {
		t.Fatalf("ZombieMarkedSegments=%d want 1 (stats=%+v)", stats.ZombieMarkedSegments, stats)
	}
	if stats.RemovedSegments != 1 {
		t.Fatalf("RemovedSegments=%d want 1 (stats=%+v)", stats.RemovedSegments, stats)
	}
	if !database.valueLogRetained(paths[1]) {
		t.Fatalf("expected deferred segment %s to remain retained", paths[1])
	}
}
