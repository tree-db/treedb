package db

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/valuelog"
)

func installTestReplayReclaimHandler(t *testing.T, kind commitlog.CommandKind, handler CommandWALReplayHandler) {
	t.Helper()
	prev, hadPrev := commandWALReplayHandlers.Load(kind)
	commandWALReplayHandlers.Store(kind, commandWALReplayHandlerRegistration{
		handler:               handler,
		needsReplayLogSupport: true,
	})
	t.Cleanup(func() {
		if hadPrev {
			commandWALReplayHandlers.Store(kind, prev)
		} else {
			commandWALReplayHandlers.Delete(kind)
		}
	})
}

func appendCollectionRebuildCommandWALReplayFrame(t *testing.T, dir string, segSeq uint64, lsn uint64, kind commitlog.CommandKind) {
	t.Helper()
	payload, err := commitlog.EncodeCollectionRebuildVectorIndexPayload("c", "idx")
	if err != nil {
		t.Fatalf("EncodeCollectionRebuildVectorIndexPayload: %v", err)
	}
	j, err := commitlog.OpenCommandJournal(WALDirPath(dir), commitlog.CommandJournalOptions{
		InitialLSN: lsn - 1,
		SegmentSeq: segSeq,
	})
	if err != nil {
		t.Fatalf("OpenCommandJournal: %v", err)
	}
	defer func() { _ = j.Close() }()
	gotLSN, err := j.AppendCommand(commitlog.CommandEnvelope{
		Version:         commitlog.CommandFrameVersionV2,
		DurabilityClass: commitlog.CommandDurabilityDurable,
		Kind:            kind,
		Scope:           commitlog.CommandScopeCollection,
		PayloadFormat:   commitlog.PayloadFormatCollectionRebuildVectorIndexV1,
		Payload:         payload,
	})
	if err != nil {
		t.Fatalf("AppendCommand: %v", err)
	}
	if gotLSN != lsn {
		t.Fatalf("AppendCommand lsn=%d want %d", gotLSN, lsn)
	}
	if err := j.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
}

func unwrapReplayInlineLeafPageLog(log LeafPageLog) (replayInlineLeafPageLog, bool) {
	for log != nil {
		switch v := log.(type) {
		case replayInlineLeafPageLog:
			return v, v.appender != nil
		case *leafPageLogWithRecordLengthHints:
			log = v.inner
		case *leafPageLogLaneGroup:
			if len(v.lanes) == 0 {
				return replayInlineLeafPageLog{}, false
			}
			log = v.lanes[0]
		default:
			return replayInlineLeafPageLog{}, false
		}
	}
	return replayInlineLeafPageLog{}, false
}

func snapshotDirFiles(t *testing.T, dir string) map[string]int64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return map[string]int64{}
		}
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	out := make(map[string]int64, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			t.Fatalf("Info(%s): %v", entry.Name(), err)
		}
		out[entry.Name()] = info.Size()
	}
	return out
}

func sortedMapKeys(m map[string]int64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func TestCommandWALFailedReplayReclaimsNewlyCreatedLeafAndValueSegments(t *testing.T) {
	dir := t.TempDir()
	enableCommandWALFormat(t, dir)
	openOpts := Options{
		Dir:                        dir,
		CommandWAL:                 true,
		Durability:                 DurabilityDurable,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1,
		},
	}

	db, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Open bootstrap: %v", err)
	}
	b := db.NewBatch()
	if err := b.Set([]byte("base"), []byte("b")); err != nil {
		t.Fatalf("Set base: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync base: %v", err)
	}
	_ = b.Close()
	baseLSN := db.State().AppliedCommandLSN
	if err := db.Close(); err != nil {
		t.Fatalf("Close bootstrap: %v", err)
	}

	baselineLeafFiles := snapshotDirFiles(t, LeafLogDirPath(dir))
	baselineValueFiles := snapshotDirFiles(t, ValueLogDirPath(dir))

	sentinel := errors.New("simulated span-native replay failure")
	var observedCreatedLeaf atomic.Int64
	var observedCreatedValue atomic.Int64
	installTestReplayReclaimHandler(t, commitlog.CommandKindCollectionRebuildVectorIndex, func(d *DB, env commitlog.CommandEnvelope) error {
		leafLog := d.leafPageLog
		if leafLog == nil {
			return errors.New("missing replay leaf page log")
		}
		// Write enough pages across a forced rotation to create multiple new leaf_vlog segments.
		if wrapper, ok := unwrapReplayInlineLeafPageLog(leafLog); ok && wrapper.appender.writer != nil {
			wrapper.appender.writer.maxSize = 1
		}
		if _, err := leafLog.AppendLeafPage(bytes.Repeat([]byte("L"), page.PageSize)); err != nil {
			return err
		}
		if _, err := leafLog.AppendLeafPage(bytes.Repeat([]byte("M"), page.PageSize)); err != nil {
			return err
		}
		if _, err := d.AppendValueLogValues([][]byte{[]byte(strings.Repeat("V", 512))}); err != nil {
			return err
		}
		afterLeaf := snapshotDirFiles(t, LeafLogDirPath(dir))
		afterValue := snapshotDirFiles(t, ValueLogDirPath(dir))
		observedCreatedLeaf.Store(int64(len(afterLeaf) - len(baselineLeafFiles)))
		observedCreatedValue.Store(int64(len(afterValue) - len(baselineValueFiles)))
		return sentinel
	})

	appendCollectionRebuildCommandWALReplayFrame(t, dir, 100, baseLSN+1, commitlog.CommandKindCollectionRebuildVectorIndex)

	for attempt := 1; attempt <= 5; attempt++ {
		reopened, err := Open(openOpts)
		if reopened != nil {
			_ = reopened.Close()
		}
		if !errors.Is(err, sentinel) {
			t.Fatalf("attempt %d: Open error=%v, want %v", attempt, err, sentinel)
		}
		if got := observedCreatedLeaf.Load(); got < 2 {
			t.Fatalf("attempt %d: expected handler to create >=2 new leaf_vlog segments, got %d", attempt, got)
		}
		if got := observedCreatedValue.Load(); got < 1 {
			t.Fatalf("attempt %d: expected handler to create >=1 new value_vlog segment, got %d", attempt, got)
		}
		gotLeafFiles := snapshotDirFiles(t, LeafLogDirPath(dir))
		gotValueFiles := snapshotDirFiles(t, ValueLogDirPath(dir))
		if !reflect.DeepEqual(gotLeafFiles, baselineLeafFiles) {
			t.Fatalf("attempt %d: leaf_vlog leaked/changed: got=%v want=%v", attempt, sortedMapKeys(gotLeafFiles), sortedMapKeys(baselineLeafFiles))
		}
		if !reflect.DeepEqual(gotValueFiles, baselineValueFiles) {
			t.Fatalf("attempt %d: value_vlog leaked/changed: got=%v want=%v", attempt, sortedMapKeys(gotValueFiles), sortedMapKeys(baselineValueFiles))
		}
	}
}

func TestCommandWALFailedReplayMultiFramePreservesCommittedFrameSegments(t *testing.T) {
	dir := t.TempDir()
	enableCommandWALFormat(t, dir)
	openOpts := Options{
		Dir:                        dir,
		CommandWAL:                 true,
		Durability:                 DurabilityDurable,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	}

	db, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Open bootstrap: %v", err)
	}
	baseLSN := db.State().AppliedCommandLSN
	if err := db.Close(); err != nil {
		t.Fatalf("Close bootstrap: %v", err)
	}

	sentinel := errors.New("frame 2 failed")

	var committedLeafName atomic.Value
	var failedLeafName atomic.Value
	installTestReplayReclaimHandler(t, commitlog.CommandKindCollectionRebuildVectorIndex, func(d *DB, env commitlog.CommandEnvelope) error {
		wrapper, ok := unwrapReplayInlineLeafPageLog(d.leafPageLog)
		if !ok {
			return errors.New("missing replayInlineLeafPageLog")
		}
		if _, err := wrapper.AppendLeafPage(bytes.Repeat([]byte("C"), page.PageSize)); err != nil {
			return err
		}
		if err := wrapper.Sync(); err != nil {
			return err
		}
		path, _, ok := wrapper.CurrentValueLogSegment()
		if !ok {
			return errors.New("missing committed leaf segment")
		}
		committedLeafName.Store(filepath.Base(path))
		d.mu.RLock()
		userRoot := d.meta.UserRootPageID
		sysRoot := d.meta.SystemRootPageID
		d.mu.RUnlock()
		return d.publishCommandWALRoots(userRoot, sysRoot, env.LSN, []CommandWALLSNRange{{First: env.LSN, Last: env.LSN}}, true)
	})

	installTestReplayReclaimHandler(t, commitlog.CommandKindCollectionPersistPartitionLive, func(d *DB, env commitlog.CommandEnvelope) error {
		wrapper, ok := unwrapReplayInlineLeafPageLog(d.leafPageLog)
		if !ok || wrapper.appender.writer == nil {
			return errors.New("missing replayInlineLeafPageLog")
		}
		wrapper.appender.writer.maxSize = 1
		if _, err := wrapper.AppendLeafPage(bytes.Repeat([]byte("F"), page.PageSize)); err != nil {
			return err
		}
		path, _, ok := wrapper.CurrentValueLogSegment()
		if !ok {
			return errors.New("missing failed frame leaf segment")
		}
		failedLeafName.Store(filepath.Base(path))
		return sentinel
	})

	appendCollectionRebuildCommandWALReplayFrame(t, dir, 100, baseLSN+1, commitlog.CommandKindCollectionRebuildVectorIndex)
	appendCollectionRebuildCommandWALReplayFrame(t, dir, 101, baseLSN+2, commitlog.CommandKindCollectionPersistPartitionLive)

	reopened, err := Open(openOpts)
	if reopened != nil {
		_ = reopened.Close()
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("Open error=%v, want %v", err, sentinel)
	}

	commitSeg, _ := committedLeafName.Load().(string)
	failSeg, _ := failedLeafName.Load().(string)
	if commitSeg == "" || failSeg == "" || commitSeg == failSeg {
		t.Fatalf("expected distinct committed (%q) and failed (%q) leaf segments", commitSeg, failSeg)
	}
	leafFiles := snapshotDirFiles(t, LeafLogDirPath(dir))
	if _, ok := leafFiles[commitSeg]; !ok {
		t.Fatalf("committed frame segment %q was deleted; remaining=%v", commitSeg, sortedMapKeys(leafFiles))
	}
	if _, ok := leafFiles[failSeg]; ok {
		t.Fatalf("failed frame segment %q was leaked; remaining=%v", failSeg, sortedMapKeys(leafFiles))
	}
}

func TestCommandWALFailedReplayPreservesSegmentsWhenDurableStateChangedOrPoisoned(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(d *DB)
	}{
		{
			name: "publication_poisoned",
			mutate: func(d *DB) {
				d.publicationPoisoned.Store(true)
			},
		},
		{
			name: "commit_seq_advanced",
			mutate: func(d *DB) {
				d.mu.Lock()
				d.meta.CommitSeq++
				d.mu.Unlock()
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			enableCommandWALFormat(t, dir)
			openOpts := Options{
				Dir:                        dir,
				CommandWAL:                 true,
				Durability:                 DurabilityDurable,
				DisableBackgroundPrune:     true,
				IndexOuterLeavesInValueLog: true,
			}
			db, err := Open(openOpts)
			if err != nil {
				t.Fatalf("Open bootstrap: %v", err)
			}
			baseLSN := db.State().AppliedCommandLSN
			if err := db.Close(); err != nil {
				t.Fatalf("Close bootstrap: %v", err)
			}

			sentinel := errors.New("failed after state mutation")
			var createdName atomic.Value
			installTestReplayReclaimHandler(t, commitlog.CommandKindCollectionRebuildVectorIndex, func(d *DB, env commitlog.CommandEnvelope) error {
				wrapper, ok := unwrapReplayInlineLeafPageLog(d.leafPageLog)
				if !ok {
					return errors.New("missing replayInlineLeafPageLog")
				}
				if _, err := wrapper.AppendLeafPage(bytes.Repeat([]byte("P"), page.PageSize)); err != nil {
					return err
				}
				path, _, ok := wrapper.CurrentValueLogSegment()
				if !ok {
					return errors.New("missing created leaf segment")
				}
				createdName.Store(filepath.Base(path))
				tc.mutate(d)
				return sentinel
			})

			appendCollectionRebuildCommandWALReplayFrame(t, dir, 100, baseLSN+1, commitlog.CommandKindCollectionRebuildVectorIndex)

			reopened, err := Open(openOpts)
			if reopened != nil {
				_ = reopened.Close()
			}
			if !errors.Is(err, sentinel) {
				t.Fatalf("Open error=%v, want %v", err, sentinel)
			}
			seg, _ := createdName.Load().(string)
			leafFiles := snapshotDirFiles(t, LeafLogDirPath(dir))
			if _, ok := leafFiles[seg]; !ok {
				t.Fatalf("%s: expected segment %q to be preserved, remaining=%v", tc.name, seg, sortedMapKeys(leafFiles))
			}
		})
	}
}

func TestCommandWALFailedReplaySkipsPinnedSegment(t *testing.T) {
	dir := t.TempDir()
	enableCommandWALFormat(t, dir)
	openOpts := Options{
		Dir:                        dir,
		CommandWAL:                 true,
		Durability:                 DurabilityDurable,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	}
	db, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Open bootstrap: %v", err)
	}
	baseLSN := db.State().AppliedCommandLSN
	if err := db.Close(); err != nil {
		t.Fatalf("Close bootstrap: %v", err)
	}

	sentinel := errors.New("failed with pinned segment")
	var createdName atomic.Value
	var pinnedManager *valuelog.Manager
	var pinnedSet *valuelog.Set
	t.Cleanup(func() {
		if pinnedManager != nil && pinnedSet != nil {
			_ = pinnedManager.Release(pinnedSet)
		}
	})
	installTestReplayReclaimHandler(t, commitlog.CommandKindCollectionRebuildVectorIndex, func(d *DB, env commitlog.CommandEnvelope) error {
		wrapper, ok := unwrapReplayInlineLeafPageLog(d.leafPageLog)
		if !ok {
			return errors.New("missing replayInlineLeafPageLog")
		}
		if _, err := wrapper.AppendLeafPage(bytes.Repeat([]byte("S"), page.PageSize)); err != nil {
			return err
		}
		path, _, ok := wrapper.CurrentValueLogSegment()
		if !ok {
			return errors.New("missing created leaf segment")
		}
		createdName.Store(filepath.Base(path))
		pinnedManager = d.valueLogManager
		pinnedSet = d.valueLogManager.CurrentSetNoRefresh()
		return sentinel
	})

	appendCollectionRebuildCommandWALReplayFrame(t, dir, 100, baseLSN+1, commitlog.CommandKindCollectionRebuildVectorIndex)

	reopened, err := Open(openOpts)
	if reopened != nil {
		_ = reopened.Close()
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("Open error=%v, want %v", err, sentinel)
	}
	if err == nil || !strings.Contains(err.Error(), "remove unpublished replay segment") {
		t.Fatalf("expected pinned segment removal error joined with replay error, got %v", err)
	}
	seg, _ := createdName.Load().(string)
	leafFiles := snapshotDirFiles(t, LeafLogDirPath(dir))
	if _, ok := leafFiles[seg]; !ok {
		t.Fatalf("pinned segment %q was deleted; remaining=%v", seg, sortedMapKeys(leafFiles))
	}
}

func TestCommandWALFailedReplayPreservesPreexistingOccupiedOutputPath(t *testing.T) {
	dir := t.TempDir()
	enableCommandWALFormat(t, dir)
	openOpts := Options{
		Dir:                        dir,
		CommandWAL:                 true,
		Durability:                 DurabilityDurable,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	}
	db, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Open bootstrap: %v", err)
	}
	baseLSN := db.State().AppliedCommandLSN
	if err := db.Close(); err != nil {
		t.Fatalf("Close bootstrap: %v", err)
	}

	preexistingValuePath := filepath.Join(ValueLogDirPath(dir), "value-l0-000001.log")
	preexistingLeafPath := filepath.Join(LeafLogDirPath(dir), "value-l255-000001.log")
	valuePrefix := []byte("preexisting-value-segment-bytes-")
	leafPrefix := []byte("preexisting-leaf-segment-bytes-")
	sentinel := errors.New("failed after opening preexisting occupied paths")

	installTestReplayReclaimHandler(t, commitlog.CommandKindCollectionRebuildVectorIndex, func(d *DB, env commitlog.CommandEnvelope) error {
		// Occupy both output paths after recovery enumerated segments but before
		// the replay writer creates/opens them, triggering EEXIST append fallback.
		if err := os.MkdirAll(filepath.Dir(preexistingValuePath), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(preexistingValuePath, valuePrefix, 0o600); err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Dir(preexistingLeafPath), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(preexistingLeafPath, leafPrefix, 0o600); err != nil {
			return err
		}
		if _, err := d.AppendValueLogValues([][]byte{[]byte(strings.Repeat("V", 256))}); err != nil {
			return err
		}
		if _, err := d.leafPageLog.AppendLeafPage(bytes.Repeat([]byte("L"), page.PageSize)); err != nil {
			return err
		}
		return sentinel
	})

	appendCollectionRebuildCommandWALReplayFrame(t, dir, 100, baseLSN+1, commitlog.CommandKindCollectionRebuildVectorIndex)

	reopened, err := Open(openOpts)
	if reopened != nil {
		_ = reopened.Close()
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("Open error=%v, want %v", err, sentinel)
	}

	gotValue, err := os.ReadFile(preexistingValuePath)
	if err != nil {
		t.Fatalf("preexisting value segment was deleted or unreadable: %v", err)
	}
	if !bytes.HasPrefix(gotValue, valuePrefix) {
		t.Fatalf("preexisting value segment prefix changed: got=%q want prefix=%q", gotValue[:min(len(gotValue), len(valuePrefix))], valuePrefix)
	}
	gotLeaf, err := os.ReadFile(preexistingLeafPath)
	if err != nil {
		t.Fatalf("preexisting leaf segment was deleted or unreadable: %v", err)
	}
	if !bytes.HasPrefix(gotLeaf, leafPrefix) {
		t.Fatalf("preexisting leaf segment prefix changed: got=%q want prefix=%q", gotLeaf[:min(len(gotLeaf), len(leafPrefix))], leafPrefix)
	}
}
