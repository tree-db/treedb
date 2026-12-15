package db

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/valuelog"
)

type w7bStubBoundedAppender struct {
	appendCalls       atomic.Int64
	boundedCalls      atomic.Int64
	lastMaxWorkers    atomic.Int64
	appendFn          func(values [][]byte) ([]page.ValuePtr, error)
	boundedAppendFn   func(values [][]byte, maxWorkers int) ([]page.ValuePtr, error)
	currentPath       string
	currentFileID     uint32
	currentSegmentSet bool
}

func (a *w7bStubBoundedAppender) AppendValues(values [][]byte) ([]page.ValuePtr, error) {
	a.appendCalls.Add(1)
	return a.appendFn(values)
}

func (a *w7bStubBoundedAppender) AppendValuesWithMaxWorkers(values [][]byte, maxWorkers int) ([]page.ValuePtr, error) {
	a.boundedCalls.Add(1)
	a.lastMaxWorkers.Store(int64(maxWorkers))
	if a.boundedAppendFn != nil {
		return a.boundedAppendFn(values, maxWorkers)
	}
	return a.appendFn(values)
}

func (a *w7bStubBoundedAppender) Flush() error { return nil }
func (a *w7bStubBoundedAppender) Sync() error  { return nil }
func (a *w7bStubBoundedAppender) CurrentValueLogSegment() (string, uint32, bool) {
	return a.currentPath, a.currentFileID, a.currentSegmentSet
}

func TestW7BPreSpillFilePinIsolatedFromDeltaRelease(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	fid1, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(0,1): %v", err)
	}
	fid2, err := valuelog.EncodeFileID(1, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(1,2): %v", err)
	}

	stub := &w7bStubBoundedAppender{
		appendFn: func(values [][]byte) ([]page.ValuePtr, error) {
			ptrs := make([]page.ValuePtr, len(values))
			for i := range values {
				fid := fid1
				if i%2 == 1 {
					fid = fid2
				}
				ptrs[i] = page.ValuePtr{
					FileID: fid,
					Offset: uint64(i+1) * 64,
					Length: uint32(len(values[i])),
				}
			}
			return ptrs, nil
		},
	}
	database.SetValueLogAppender(stub)

	// Fast path: empty values returns nil without calling appender.
	ptrs, pinned, err := database.AppendValueLogValuesWithFilePin(nil, 2)
	if err != nil || ptrs != nil || pinned != nil {
		t.Fatalf("empty AppendValueLogValuesWithFilePin = (%v, %v, %v), want (nil, nil, nil)", ptrs, pinned, err)
	}
	if stub.boundedCalls.Load() != 0 || stub.appendCalls.Load() != 0 {
		t.Fatalf("empty call unexpectedly invoked appender")
	}

	vals := [][]byte{[]byte("aaaa"), []byte("bbbb"), []byte("cccc"), []byte("dddd")}
	ptrs, pinned, err = database.AppendValueLogValuesWithFilePin(vals, 2)
	if err != nil {
		t.Fatalf("AppendValueLogValuesWithFilePin: %v", err)
	}
	if len(ptrs) != len(vals) {
		t.Fatalf("len(ptrs)=%d want %d", len(ptrs), len(vals))
	}
	if stub.boundedCalls.Load() != 1 || stub.lastMaxWorkers.Load() != 2 {
		t.Fatalf("boundedCalls=%d lastMaxWorkers=%d, want 1 and 2", stub.boundedCalls.Load(), stub.lastMaxWorkers.Load())
	}
	if len(pinned) != 2 {
		t.Fatalf("len(pinned)=%d want 2 unique file IDs (%v)", len(pinned), pinned)
	}

	// Verify both unique FileIDs are refcounted once in pendingValueLogPreSpillFileIDRefs
	// and exposed in pendingValueLogAppendFileIDs().
	database.pendingValueLogAppendMu.Lock()
	if got := database.pendingValueLogPreSpillFileIDRefs[fid1]; got != 1 {
		database.pendingValueLogAppendMu.Unlock()
		t.Fatalf("pre-spill refcount[fid1]=%d want 1", got)
	}
	if got := database.pendingValueLogPreSpillFileIDRefs[fid2]; got != 1 {
		database.pendingValueLogAppendMu.Unlock()
		t.Fatalf("pre-spill refcount[fid2]=%d want 1", got)
	}
	if len(database.pendingValueLogAppendFileIDRefs) != 0 {
		database.pendingValueLogAppendMu.Unlock()
		t.Fatalf("ordinary pendingValueLogAppendFileIDRefs should be empty, got %v", database.pendingValueLogAppendFileIDRefs)
	}
	database.pendingValueLogAppendMu.Unlock()

	pendingIDs := database.pendingValueLogAppendFileIDs()
	if _, ok := pendingIDs[fid1]; !ok {
		t.Fatalf("pendingValueLogAppendFileIDs missing fid1=%d", fid1)
	}
	if _, ok := pendingIDs[fid2]; !ok {
		t.Fatalf("pendingValueLogAppendFileIDs missing fid2=%d", fid2)
	}

	// An unrelated delta release with a huge count MUST NOT clear pre-spill pins.
	delta := newValueLogRefDelta()
	delta.add(fid1, 100000)
	delta.add(fid2, 100000)
	database.releasePendingValueLogAppendFileIDsFromDelta(delta)
	releaseValueLogRefDelta(delta)

	pendingIDs = database.pendingValueLogAppendFileIDs()
	if _, ok := pendingIDs[fid1]; !ok {
		t.Fatalf("delta release cleared pre-spill pin for fid1=%d", fid1)
	}
	if _, ok := pendingIDs[fid2]; !ok {
		t.Fatalf("delta release cleared pre-spill pin for fid2=%d", fid2)
	}

	// Second pre-spill call increments refcounts to 2; releasing first batch leaves them at 1.
	_, pinned2, err := database.AppendValueLogValuesWithFilePin(vals[:2], 1)
	if err != nil {
		t.Fatalf("second AppendValueLogValuesWithFilePin: %v", err)
	}
	database.ReleaseValueLogFilePins(pinned)
	database.pendingValueLogAppendMu.Lock()
	if got := database.pendingValueLogPreSpillFileIDRefs[fid1]; got != 1 {
		database.pendingValueLogAppendMu.Unlock()
		t.Fatalf("after first release refcount[fid1]=%d want 1", got)
	}
	if got := database.pendingValueLogPreSpillFileIDRefs[fid2]; got != 1 {
		database.pendingValueLogAppendMu.Unlock()
		t.Fatalf("after first release refcount[fid2]=%d want 1", got)
	}
	database.pendingValueLogAppendMu.Unlock()

	// Releasing second batch cleanly deletes keys and nils the map.
	database.ReleaseValueLogFilePins(pinned2)
	database.pendingValueLogAppendMu.Lock()
	if database.pendingValueLogPreSpillFileIDRefs != nil {
		database.pendingValueLogAppendMu.Unlock()
		t.Fatalf("expected pendingValueLogPreSpillFileIDRefs to be nil after full release, got %v", database.pendingValueLogPreSpillFileIDRefs)
	}
	database.pendingValueLogAppendMu.Unlock()
	if got := database.pendingValueLogAppendFileIDs(); len(got) != 0 {
		t.Fatalf("expected empty pendingValueLogAppendFileIDs after release, got %v", got)
	}
}

func TestW7BPreSpillFilePinProtectsValueLogGCUntilReleased(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	vlogDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("mkdir value_vlog: %v", err)
	}

	// Write segment 1 via AppendValueLogValuesWithFilePin so it is unreferenced in
	// the B-tree index and protected solely by the pre-spill FileID pin.
	path1 := filepath.Join(vlogDir, "value-l0-000001.log")
	id1, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID(0,1): %v", err)
	}
	path2 := filepath.Join(vlogDir, "value-l0-000002.log")
	id2, err := valuelog.EncodeFileID(0, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(0,2): %v", err)
	}

	stub := &w7bStubBoundedAppender{
		currentPath:       path1,
		currentFileID:     id1,
		currentSegmentSet: true,
		appendFn: func(values [][]byte) ([]page.ValuePtr, error) {
			w1, err := valuelog.NewWriter(path1, id1)
			if err != nil {
				return nil, err
			}
			ptrs := make([]page.ValuePtr, len(values))
			for i, v := range values {
				ptr, err := w1.Append(0, nil, uint64(i+1), v)
				if err != nil {
					_ = w1.Close()
					return nil, err
				}
				ptrs[i] = ptr
			}
			if err := w1.Close(); err != nil {
				return nil, err
			}
			return ptrs, nil
		},
	}
	database.SetValueLogAppender(stub)

	_, pinnedIDs, err := database.AppendValueLogValuesWithFilePin(
		[][]byte{bytes.Repeat([]byte("prespill-1|"), 32)},
		1,
	)
	if err != nil {
		t.Fatalf("AppendValueLogValuesWithFilePin: %v", err)
	}
	if len(pinnedIDs) != 1 || pinnedIDs[0] != id1 {
		t.Fatalf("pinnedIDs=%v want [%d]", pinnedIDs, id1)
	}
	registerTestValueLogProducer(t, dir, path1, id1)

	// Rotate lane 0 to a newer, referenced segment 2 so segment 1 is no longer
	// the current/writable segment of lane 0 and is protected solely by the
	// pre-spill FileID pin.
	w2, err := valuelog.NewWriter(path2, id2)
	if err != nil {
		t.Fatalf("NewWriter(2): %v", err)
	}
	ptr2, err := w2.Append(0, nil, 100, bytes.Repeat([]byte("live-seg-2|"), 32))
	if err != nil {
		t.Fatalf("w2.Append: %v", err)
	}
	if err := w2.Close(); err != nil {
		t.Fatalf("w2.Close: %v", err)
	}
	stub.currentPath = path2
	stub.currentFileID = id2
	registerTestValueLogProducer(t, dir, path2, id2)

	b := database.NewBatch()
	ptrBatch, ok := b.(interface {
		SetPointer(key []byte, ptr page.ValuePtr) error
	})
	if !ok {
		t.Fatalf("missing SetPointer on batch")
	}
	if err := ptrBatch.SetPointer([]byte("live-key"), ptr2); err != nil {
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// While pinned, ValueLogGC MUST NOT delete segment 1.
	statsPinned, err := database.ValueLogGC(context.Background(), ValueLogGCOptions{})
	if err != nil {
		t.Fatalf("ValueLogGC (pinned): %v", err)
	}
	if statsPinned.SegmentsDeleted != 0 {
		t.Fatalf("ValueLogGC deleted %d segments while pinned, want 0", statsPinned.SegmentsDeleted)
	}
	if _, err := os.Stat(path1); err != nil {
		t.Fatalf("expected pinned segment %s to remain on disk: %v", path1, err)
	}

	// Immediately after ReleaseValueLogFilePins, ValueLogGC MUST delete segment 1.
	database.ReleaseValueLogFilePins(pinnedIDs)
	statsReleased, err := database.ValueLogGC(context.Background(), ValueLogGCOptions{})
	if err != nil {
		t.Fatalf("ValueLogGC (released): %v", err)
	}
	if statsReleased.SegmentsDeleted < 1 {
		t.Fatalf("ValueLogGC deleted %d segments after pin release, want >= 1", statsReleased.SegmentsDeleted)
	}
	if _, err := os.Stat(path1); !os.IsNotExist(err) {
		t.Fatalf("expected unpinned segment %s to be deleted, stat err=%v", path1, err)
	}
	if _, err := os.Stat(path2); err != nil {
		t.Fatalf("expected live segment %s to remain on disk: %v", path2, err)
	}
}

func TestW7BNativePreSpillInlineThresholdMatchesColdScan(t *testing.T) {
	const maxInlineBase = page.PageSize - node.NodeHeaderSize - node.DirectoryEntrySize - 7 - page.EntryRevisionSize

	var nilDB *DB
	if got := nilDB.NativePreSpillInlineThreshold([]byte("k")); got != 0 {
		t.Fatalf("nil DB NativePreSpillInlineThreshold=%d want 0", got)
	}

	// Default threshold
	defaultDB, err := Open(Options{Dir: t.TempDir(), DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open defaultDB: %v", err)
	}
	defer func() { _ = defaultDB.Close() }()

	shortKey := []byte("short")
	if got, want := defaultDB.NativePreSpillInlineThreshold(shortKey), min(defaultDB.InlineThreshold(), maxInlineBase-len(shortKey)); got != want {
		t.Fatalf("default shortKey threshold=%d want %d", got, want)
	}

	// Custom InlineThreshold + domain thresholds + long keys near/beyond maxInlineBase
	customDB, err := Open(Options{
		Dir:                    t.TempDir(),
		DisableBackgroundPrune: true,
		ValueLog: ValueLogOptions{
			PointerThreshold: 256,
			DomainInlineThresholds: []ValueLogDomainThreshold{
				{Prefix: []byte("hot/"), InlineThreshold: 64},
				{Prefix: []byte("hot/tiny/"), InlineThreshold: 16},
				{Prefix: []byte("wide/"), InlineThreshold: 4096},
			},
		},
	})
	if err != nil {
		t.Fatalf("Open customDB: %v", err)
	}
	defer func() { _ = customDB.Close() }()

	cases := []struct {
		name string
		key  []byte
		want int
	}{
		{name: "base", key: []byte("neutral/k"), want: 256},
		{name: "domain_hot", key: []byte("hot/item"), want: 64},
		{name: "domain_longest_prefix", key: []byte("hot/tiny/item"), want: 16},
		{name: "domain_clamped_by_page", key: []byte("wide/k"), want: maxInlineBase - len("wide/k")},
		{name: "long_key_near_limit", key: bytes.Repeat([]byte("k"), maxInlineBase-10), want: 10},
		{name: "long_key_at_limit", key: bytes.Repeat([]byte("k"), maxInlineBase), want: 0},
		{name: "long_key_past_limit", key: bytes.Repeat([]byte("k"), maxInlineBase+32), want: 0},
	}
	for _, tc := range cases {
		if got := customDB.NativePreSpillInlineThreshold(tc.key); got != tc.want {
			t.Errorf("%s: NativePreSpillInlineThreshold=%d want %d", tc.name, got, tc.want)
		}
	}
}

func BenchmarkW7BAppendValueLogValuesWithFilePinRelease(b *testing.B) {
	dir := b.TempDir()
	database, err := Open(Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	fid1, _ := valuelog.EncodeFileID(0, 1)
	fid2, _ := valuelog.EncodeFileID(1, 1)
	ptrsResp := make([]page.ValuePtr, 64)
	for i := range ptrsResp {
		fid := fid1
		if i%2 == 1 {
			fid = fid2
		}
		ptrsResp[i] = page.ValuePtr{FileID: fid, Offset: uint64(i+1) * 128, Length: 128}
	}
	database.SetValueLogAppender(&w7bStubBoundedAppender{
		appendFn: func(values [][]byte) ([]page.ValuePtr, error) {
			return ptrsResp[:len(values)], nil
		},
	})
	vals := make([][]byte, 64)
	for i := range vals {
		vals[i] = bytes.Repeat([]byte{'x'}, 128)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, pinned, err := database.AppendValueLogValuesWithFilePin(vals, 2)
		if err != nil {
			b.Fatalf("AppendValueLogValuesWithFilePin: %v", err)
		}
		database.ReleaseValueLogFilePins(pinned)
	}
}
