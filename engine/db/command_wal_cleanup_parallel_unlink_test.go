package db

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/rootpublication"
)

func TestRemoveCoveredCommandWALSegmentsParallelMultiSegmentAndPartialError(t *testing.T) {
	t.Run("all_succeed", func(t *testing.T) {
		dir := t.TempDir()
		registry := rootpublication.NewIdentityPinRegistry()
		const n = 6
		decisions := make([]commandWALSegmentCleanupDecision, n)
		for i := 0; i < n; i++ {
			p := filepath.Join(dir, fmt.Sprintf("commit-l0-%06d.log", i+1))
			if err := os.WriteFile(p, []byte("closed-segment"), 0o600); err != nil {
				t.Fatalf("write %s: %v", p, err)
			}
			f, err := os.Open(p)
			if err != nil {
				t.Fatalf("open %s: %v", p, err)
			}
			id, err := rootpublication.StableIdentityFromFile(f)
			if err != nil {
				_ = f.Close()
				t.Fatalf("identity %s: %v", p, err)
			}
			decisions[i] = commandWALSegmentCleanupDecision{
				Path:     p,
				Covered:  true,
				file:     f,
				identity: id,
			}
		}

		got, err := removeCoveredCommandWALSegmentsWithRegistry(decisions, registry)
		if err != nil {
			t.Fatalf("removeCoveredCommandWALSegmentsWithRegistry: %v", err)
		}
		for i, d := range got {
			if !d.Removed || d.Error != "" {
				t.Fatalf("decision[%d]: removed=%v err=%q", i, d.Removed, d.Error)
			}
			if _, statErr := os.Stat(d.Path); !os.IsNotExist(statErr) {
				t.Fatalf("expected %s removed, statErr=%v", d.Path, statErr)
			}
		}
	})

	t.Run("partial_unlink_error", func(t *testing.T) {
		dir := t.TempDir()
		registry := rootpublication.NewIdentityPinRegistry()
		const n = 4
		decisions := make([]commandWALSegmentCleanupDecision, n)
		failPath := filepath.Join(dir, "commit-l0-000002.log")
		for i := 0; i < n; i++ {
			p := filepath.Join(dir, fmt.Sprintf("commit-l0-%06d.log", i+1))
			if err := os.WriteFile(p, []byte("closed-segment"), 0o600); err != nil {
				t.Fatalf("write %s: %v", p, err)
			}
			f, err := os.Open(p)
			if err != nil {
				t.Fatalf("open %s: %v", p, err)
			}
			id, err := rootpublication.StableIdentityFromFile(f)
			if err != nil {
				_ = f.Close()
				t.Fatalf("identity %s: %v", p, err)
			}
			decisions[i] = commandWALSegmentCleanupDecision{
				Path:     p,
				Covered:  true,
				file:     f,
				identity: id,
			}
		}

		origRemove := commandWALSegmentRemoveFn
		injected := errors.New("injected unlink failure")
		var calls atomic.Int32
		commandWALSegmentRemoveFn = func(path string) error {
			calls.Add(1)
			if path == failPath {
				return injected
			}
			return os.Remove(path)
		}
		defer func() { commandWALSegmentRemoveFn = origRemove }()

		got, err := removeCoveredCommandWALSegmentsWithRegistry(decisions, registry)
		if !errors.Is(err, injected) {
			t.Fatalf("expected injected error, got %v", err)
		}
		if calls.Load() < n {
			t.Fatalf("expected at least %d remove attempts, got %d", n, calls.Load())
		}
		for i, d := range got {
			if d.Path == failPath {
				if d.Removed || d.Error == "" {
					t.Fatalf("failed decision[%d]: expected Removed=false and non-empty Error, got %+v", i, d)
				}
				if _, statErr := os.Stat(d.Path); statErr != nil {
					t.Fatalf("expected failed file %s to remain, statErr=%v", d.Path, statErr)
				}
			} else {
				if !d.Removed || d.Error != "" {
					t.Fatalf("succeeded decision[%d]: expected Removed=true and empty Error, got %+v", i, d)
				}
			}
		}
	})

	t.Run("mixed_error_preserves_recovery_required", func(t *testing.T) {
		dir := t.TempDir()
		registry := rootpublication.NewIdentityPinRegistry()
		p1 := filepath.Join(dir, "commit-l0-000001.log")
		p2 := filepath.Join(dir, "commit-l0-000002.log")
		for _, p := range []string{p1, p2} {
			if err := os.WriteFile(p, []byte("closed-segment"), 0o600); err != nil {
				t.Fatalf("write %s: %v", p, err)
			}
		}
		f1, err := os.Open(p1)
		if err != nil {
			t.Fatalf("open %s: %v", p1, err)
		}
		id1, err := rootpublication.StableIdentityFromFile(f1)
		if err != nil {
			_ = f1.Close()
			t.Fatalf("identity %s: %v", p1, err)
		}
		f2, err := os.Open(p2)
		if err != nil {
			_ = f1.Close()
			t.Fatalf("open %s: %v", p2, err)
		}
		id2, err := rootpublication.StableIdentityFromFile(f2)
		if err != nil {
			_ = f1.Close()
			_ = f2.Close()
			t.Fatalf("identity %s: %v", p2, err)
		}

		decisions := []commandWALSegmentCleanupDecision{
			{Path: p1, Covered: true, file: f1, identity: id1},
			{Path: p2, Covered: true, file: f2, identity: id2},
		}

		origRemove := commandWALSegmentRemoveFn
		unlinkErr := errors.New("injected permission error")
		commandWALSegmentRemoveFn = func(path string) error {
			if path == p1 {
				return unlinkErr
			}
			return errors.Join(ErrRecoveryRequired, errors.New("injected recovery error"))
		}
		defer func() { commandWALSegmentRemoveFn = origRemove }()

		got, err := removeCoveredCommandWALSegmentsWithRegistry(decisions, registry)
		if !errors.Is(err, unlinkErr) {
			t.Fatalf("expected first error %v, got %v", unlinkErr, err)
		}
		if !errors.Is(err, ErrRecoveryRequired) {
			t.Fatalf("expected ErrRecoveryRequired preserved in %v", err)
		}
		for i, d := range got {
			if d.Removed || d.Error == "" {
				t.Fatalf("decision[%d]: expected Removed=false and non-empty Error, got %+v", i, d)
			}
		}
	})
}

func TestRemoveCoveredCommandWALSegmentsDefersPerLaneAnchorUntilAfterDirSync(t *testing.T) {
	t.Run("dir_sync_before_anchor_unlink", func(t *testing.T) {
		dir := t.TempDir()
		registry := rootpublication.NewIdentityPinRegistry()
		const n = 3
		decisions := make([]commandWALSegmentCleanupDecision, n)
		for i := 0; i < n; i++ {
			p := filepath.Join(dir, fmt.Sprintf("commit-l0-%06d.log", i+1))
			if err := os.WriteFile(p, []byte("closed-segment"), 0o600); err != nil {
				t.Fatalf("write %s: %v", p, err)
			}
			f, err := os.Open(p)
			if err != nil {
				t.Fatalf("open %s: %v", p, err)
			}
			id, err := rootpublication.StableIdentityFromFile(f)
			if err != nil {
				_ = f.Close()
				t.Fatalf("identity %s: %v", p, err)
			}
			decisions[i] = commandWALSegmentCleanupDecision{
				Path:            p,
				Frames:          1,
				Covered:         true,
				file:            f,
				identity:        id,
				lane:            0,
				seq:             uint64(i + 1),
				generationKnown: true,
			}
		}
		anchorPath := decisions[n-1].Path

		var dirSynced atomic.Bool
		var anchorUnlinkedBeforeSync atomic.Bool
		var earlierUnlinked atomic.Int32
		origRemove := commandWALSegmentRemoveFn
		origSyncDir := syncDirFn
		commandWALSegmentRemoveFn = func(path string) error {
			if path == anchorPath {
				if !dirSynced.Load() {
					anchorUnlinkedBeforeSync.Store(true)
				}
			} else {
				earlierUnlinked.Add(1)
			}
			return os.Remove(path)
		}
		syncDirFn = func(syncPath string) error {
			if syncPath == dir {
				if earlierUnlinked.Load() != n-1 {
					return fmt.Errorf("dir sync ran before all earlier segments unlinked: %d/%d", earlierUnlinked.Load(), n-1)
				}
				dirSynced.Store(true)
			}
			return nil
		}
		defer func() {
			commandWALSegmentRemoveFn = origRemove
			syncDirFn = origSyncDir
		}()

		got, err := removeCoveredCommandWALSegmentsWithRegistry(decisions, registry)
		if err != nil {
			t.Fatalf("removeCoveredCommandWALSegmentsWithRegistry: %v", err)
		}
		if !dirSynced.Load() {
			t.Fatalf("expected WAL directory sync between Wave 1 (older segments) and Wave 2 (anchor)")
		}
		if anchorUnlinkedBeforeSync.Load() {
			t.Fatalf("anchor segment %s was unlinked before WAL directory sync barrier", anchorPath)
		}
		for i, d := range got {
			if !d.Removed || d.Error != "" {
				t.Fatalf("decision[%d]: removed=%v err=%q", i, d.Removed, d.Error)
			}
		}
	})

	t.Run("wave1_failure_preserves_anchor", func(t *testing.T) {
		dir := t.TempDir()
		registry := rootpublication.NewIdentityPinRegistry()
		const n = 3
		decisions := make([]commandWALSegmentCleanupDecision, n)
		for i := 0; i < n; i++ {
			p := filepath.Join(dir, fmt.Sprintf("commit-l0-%06d.log", i+1))
			if err := os.WriteFile(p, []byte("closed-segment"), 0o600); err != nil {
				t.Fatalf("write %s: %v", p, err)
			}
			f, err := os.Open(p)
			if err != nil {
				t.Fatalf("open %s: %v", p, err)
			}
			id, err := rootpublication.StableIdentityFromFile(f)
			if err != nil {
				_ = f.Close()
				t.Fatalf("identity %s: %v", p, err)
			}
			decisions[i] = commandWALSegmentCleanupDecision{
				Path:            p,
				Frames:          1,
				Covered:         true,
				file:            f,
				identity:        id,
				lane:            0,
				seq:             uint64(i + 1),
				generationKnown: true,
			}
		}
		failPath := decisions[0].Path
		anchorPath := decisions[n-1].Path
		injected := errors.New("injected wave1 unlink failure")
		origRemove := commandWALSegmentRemoveFn
		commandWALSegmentRemoveFn = func(path string) error {
			if path == failPath {
				return injected
			}
			return os.Remove(path)
		}
		defer func() { commandWALSegmentRemoveFn = origRemove }()

		got, err := removeCoveredCommandWALSegmentsWithRegistry(decisions, registry)
		if !errors.Is(err, injected) {
			t.Fatalf("expected injected wave1 error, got %v", err)
		}
		if got[n-1].Removed {
			t.Fatalf("expected anchor %s to remain untouched on wave1 failure", anchorPath)
		}
		if _, statErr := os.Stat(anchorPath); statErr != nil {
			t.Fatalf("expected anchor file %s to remain on disk after wave1 failure, statErr=%v", anchorPath, statErr)
		}
	})

	t.Run("trailing_empty_fixed_does_not_steal_anchor", func(t *testing.T) {
		dir := t.TempDir()
		registry := rootpublication.NewIdentityPinRegistry()
		// seq 1 & 2 carry frames; seq 3 is a trailing empty fixed container (Frames == 0).
		// seq 2 (not seq 3) MUST be held as the Wave 2 anchor after WAL dir sync.
		frameCounts := []uint64{2, 2, 0}
		decisions := make([]commandWALSegmentCleanupDecision, len(frameCounts))
		for i, frames := range frameCounts {
			p := filepath.Join(dir, fmt.Sprintf("commit-l0-%06d.log", i+1))
			if err := os.WriteFile(p, []byte("closed-segment"), 0o600); err != nil {
				t.Fatalf("write %s: %v", p, err)
			}
			f, err := os.Open(p)
			if err != nil {
				t.Fatalf("open %s: %v", p, err)
			}
			id, err := rootpublication.StableIdentityFromFile(f)
			if err != nil {
				_ = f.Close()
				t.Fatalf("identity %s: %v", p, err)
			}
			decisions[i] = commandWALSegmentCleanupDecision{
				Path:            p,
				Frames:          frames,
				Covered:         true,
				file:            f,
				identity:        id,
				lane:            0,
				seq:             uint64(i + 1),
				generationKnown: true,
			}
		}
		realAnchorPath := decisions[1].Path

		var dirSynced atomic.Bool
		var anchorUnlinkedBeforeSync atomic.Bool
		var wave1Removed atomic.Int32
		origRemove := commandWALSegmentRemoveFn
		origSyncDir := syncDirFn
		commandWALSegmentRemoveFn = func(path string) error {
			if path == realAnchorPath {
				if !dirSynced.Load() {
					anchorUnlinkedBeforeSync.Store(true)
				}
			} else {
				wave1Removed.Add(1)
			}
			return os.Remove(path)
		}
		syncDirFn = func(syncPath string) error {
			if syncPath == dir {
				if wave1Removed.Load() != 2 {
					return fmt.Errorf("dir sync ran before Wave 1 (older + trailing empty) completed: %d/2", wave1Removed.Load())
				}
				dirSynced.Store(true)
			}
			return nil
		}
		defer func() {
			commandWALSegmentRemoveFn = origRemove
			syncDirFn = origSyncDir
		}()

		got, err := removeCoveredCommandWALSegmentsWithRegistry(decisions, registry)
		if err != nil {
			t.Fatalf("removeCoveredCommandWALSegmentsWithRegistry: %v", err)
		}
		if !dirSynced.Load() {
			t.Fatalf("expected WAL dir sync barrier before unlinking real frame-bearing anchor")
		}
		if anchorUnlinkedBeforeSync.Load() {
			t.Fatalf("real frame-bearing anchor %s was unlinked before WAL dir sync barrier", realAnchorPath)
		}
		for i, d := range got {
			if !d.Removed || d.Error != "" {
				t.Fatalf("decision[%d]: removed=%v err=%q", i, d.Removed, d.Error)
			}
		}
	})
}

func TestCommandWALCleanupRecyclePostRenameSyncFailureRetiresClosedBytesOnce(t *testing.T) {
	if !commitlog.FixedWALCreationSupported() {
		t.Skip("fixed WAL recycling not supported on this platform")
	}
	dir := t.TempDir()
	opts := Options{
		Dir:                             dir,
		Durability:                      DurabilityWALOnRelaxed,
		CommandWAL:                      true,
		WALMaxSegmentBytes:              64 << 10,
		FreshRelaxedStandaloneWALStream: true,
		IndexOuterLeavesInValueLog:      true,
		DisableBackgroundPrune:          true,
		ValueLog: ValueLogOptions{
			PointerThreshold: 1 << 20,
		},
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		_ = d.Close()
	}()

	// Seed rotated closed command-WAL segments and checkpoint WITHOUT cleanup so
	// covered closed segments remain on disk with positive commandWALClosedBytes.
	for batchIdx := 0; batchIdx < 12; batchIdx++ {
		b := d.NewBatch()
		for i := 0; i < 16; i++ {
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(batchIdx*16+i))
			if err := b.Set(k[:], relaxedRotatedCommandWALTestValue('z', batchIdx*16+i)); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close batch: %v", err)
		}
	}
	if err := d.CheckpointWithoutCommandWALCleanup(); err != nil {
		t.Fatalf("CheckpointWithoutCommandWALCleanup: %v", err)
	}
	// Converge both durable root slots so every closed rotated segment is
	// covered by durableRootAppliedCommandLSN and eligible for cleanup.
	if got := waitForDurableRootThroughVisible7055(t, d); got < d.CommandWALNextLSN()-1 {
		t.Fatalf("durableRootAppliedCommandLSN=%d want >= %d", got, d.CommandWALNextLSN()-1)
	}
	closedBefore := d.commandWALClosedBytes.Load()
	if closedBefore <= 0 {
		t.Fatalf("expected positive commandWALClosedBytes before cleanup, got %d", closedBefore)
	}

	// Inject a post-rename directory sync failure on the first recycled segment:
	// rename the original journal name out of the WAL namespace (matching
	// StageRecycledFixedWALSegment after RenameStableChildFile succeeds) and
	// return a non-conflict sync error.
	origStage := stageRecycledFixedWALSegmentFn
	var injected atomic.Bool
	injectedSyncErr := errors.New("injected post-rename namespace sync error")
	stageRecycledFixedWALSegmentFn = func(path string, expectedIdentity rootpublication.StableIdentity, size int64) (*commitlog.RecycledFixedWALStage, bool, error) {
		if injected.CompareAndSwap(false, true) {
			recycledPath := filepath.Join(filepath.Dir(path), ".tmp-recycle-failed-"+filepath.Base(path))
			if err := os.Rename(path, recycledPath); err != nil {
				return nil, false, err
			}
			_ = os.Remove(recycledPath)
			return nil, false, injectedSyncErr
		}
		return origStage(path, expectedIdentity, size)
	}
	defer func() { stageRecycledFixedWALSegmentFn = origStage }()

	complete, err := d.CleanupCommandWALCoveredPrefix()
	if !injected.Load() {
		t.Fatalf("expected stageRecycledFixedWALSegmentFn hook to fire")
	}
	if err == nil || !errors.Is(err, ErrRecoveryRequired) || !errors.Is(err, injectedSyncErr) {
		t.Fatalf("expected ErrRecoveryRequired wrapping injected post-rename sync error, got complete=%v err=%v", complete, err)
	}
	if !d.commandWALCleanupNamespaceDirty.Load() {
		t.Fatalf("expected commandWALCleanupNamespaceDirty=true after post-rename sync failure")
	}
	closedAfterFail := d.commandWALClosedBytes.Load()
	if closedAfterFail >= closedBefore {
		t.Fatalf("expected post-rename sync failure to retire removed journal name's logical bytes immediately: before=%d afterFail=%d", closedBefore, closedAfterFail)
	}
	// Restore normal recycling and retry cleanup: dirty directory sync flushes,
	// remaining covered segments are cleaned up, and closed-WAL bytes must drop
	// to 0 without leaking the segment whose journal name was already removed.
	stageRecycledFixedWALSegmentFn = origStage
	complete, err = d.CleanupCommandWALCoveredPrefix()
	if err != nil || !complete {
		t.Fatalf("retry CleanupCommandWALCoveredPrefix: complete=%v err=%v", complete, err)
	}
	if d.commandWALCleanupNamespaceDirty.Load() {
		t.Fatalf("expected commandWALCleanupNamespaceDirty cleared after successful retry")
	}
	if got := d.commandWALClosedBytes.Load(); got != 0 {
		t.Fatalf("expected commandWALClosedBytes=0 after retry (no leaked or double-subtracted logical bytes), got %d (before=%d afterFail=%d)", got, closedBefore, closedAfterFail)
	}
}

func TestCommandWALCleanupInterWaveBarrierSyncCountsAttemptsAndFailures(t *testing.T) {
	t.Run("success_counts_barrier_and_final_syncs", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{
			Dir:                             dir,
			Durability:                      DurabilityWALOnRelaxed,
			CommandWAL:                      true,
			WALMaxSegmentBytes:              64 << 10,
			FreshRelaxedStandaloneWALStream: true,
			IndexOuterLeavesInValueLog:      true,
			DisableBackgroundPrune:          true,
			ValueLog: ValueLogOptions{
				PointerThreshold: 1 << 20,
			},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		for batchIdx := 0; batchIdx < 12; batchIdx++ {
			b := d.NewBatch()
			for i := 0; i < 16; i++ {
				var k [8]byte
				binary.BigEndian.PutUint64(k[:], uint64(batchIdx*16+i))
				if err := b.Set(k[:], relaxedRotatedCommandWALTestValue('b', batchIdx*16+i)); err != nil {
					t.Fatalf("Set: %v", err)
				}
			}
			if err := b.Write(); err != nil {
				t.Fatalf("Write: %v", err)
			}
			if err := b.Close(); err != nil {
				t.Fatalf("Close batch: %v", err)
			}
		}
		if err := d.CheckpointWithoutCommandWALCleanup(); err != nil {
			t.Fatalf("CheckpointWithoutCommandWALCleanup: %v", err)
		}
		if got := waitForDurableRootThroughVisible7055(t, d); got < d.CommandWALNextLSN()-1 {
			t.Fatalf("durableRootAppliedCommandLSN=%d want >= %d", got, d.CommandWALNextLSN()-1)
		}

		syncsBefore := d.commandWALCleanupNamespaceSyncs.Load()
		errsBefore := d.commandWALCleanupNamespaceErrors.Load()
		complete, err := d.CleanupCommandWALCoveredPrefix()
		if err != nil || !complete {
			t.Fatalf("CleanupCommandWALCoveredPrefix: complete=%v err=%v", complete, err)
		}
		syncDelta := d.commandWALCleanupNamespaceSyncs.Load() - syncsBefore
		if syncDelta < 2 {
			t.Fatalf("expected >= 2 namespace dir syncs (inter-wave barrier + final cleanup sync), got %d", syncDelta)
		}
		if gotErrs := d.commandWALCleanupNamespaceErrors.Load() - errsBefore; gotErrs != 0 {
			t.Fatalf("expected 0 namespace dir sync errors, got %d", gotErrs)
		}
	})

	t.Run("barrier_failure_counts_attempt_and_error_without_clearing_debt", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{
			Dir:                             dir,
			Durability:                      DurabilityWALOnRelaxed,
			CommandWAL:                      true,
			WALMaxSegmentBytes:              64 << 10,
			FreshRelaxedStandaloneWALStream: true,
			IndexOuterLeavesInValueLog:      true,
			DisableBackgroundPrune:          true,
			ValueLog: ValueLogOptions{
				PointerThreshold: 1 << 20,
			},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		for batchIdx := 0; batchIdx < 12; batchIdx++ {
			b := d.NewBatch()
			for i := 0; i < 16; i++ {
				var k [8]byte
				binary.BigEndian.PutUint64(k[:], uint64(batchIdx*16+i))
				if err := b.Set(k[:], relaxedRotatedCommandWALTestValue('c', batchIdx*16+i)); err != nil {
					t.Fatalf("Set: %v", err)
				}
			}
			if err := b.Write(); err != nil {
				t.Fatalf("Write: %v", err)
			}
			if err := b.Close(); err != nil {
				t.Fatalf("Close batch: %v", err)
			}
		}
		if err := d.CheckpointWithoutCommandWALCleanup(); err != nil {
			t.Fatalf("CheckpointWithoutCommandWALCleanup: %v", err)
		}
		if got := waitForDurableRootThroughVisible7055(t, d); got < d.CommandWALNextLSN()-1 {
			t.Fatalf("durableRootAppliedCommandLSN=%d want >= %d", got, d.CommandWALNextLSN()-1)
		}

		walDir := WALDirPath(dir)
		origSyncDir := syncDirFn
		injected := errors.New("injected inter-wave barrier sync failure")
		var failedOnce atomic.Bool
		syncDirFn = func(syncPath string) error {
			if syncPath == walDir && failedOnce.CompareAndSwap(false, true) {
				return injected
			}
			return origSyncDir(syncPath)
		}
		defer func() { syncDirFn = origSyncDir }()

		syncsBefore := d.commandWALCleanupNamespaceSyncs.Load()
		errsBefore := d.commandWALCleanupNamespaceErrors.Load()
		removedBefore := d.commandWALCleanupRemoved.Load()

		complete, err := d.CleanupCommandWALCoveredPrefix()
		if !failedOnce.Load() {
			t.Fatalf("expected injected inter-wave barrier sync failure to trigger")
		}
		if err == nil || !errors.Is(err, injected) || !errors.Is(err, ErrRecoveryRequired) {
			t.Fatalf("expected ErrRecoveryRequired wrapping injected barrier sync error, got complete=%v err=%v", complete, err)
		}
		if gotSyncs := d.commandWALCleanupNamespaceSyncs.Load() - syncsBefore; gotSyncs < 1 {
			t.Fatalf("expected inter-wave barrier sync attempt counted, got delta=%d", gotSyncs)
		}
		if gotErrs := d.commandWALCleanupNamespaceErrors.Load() - errsBefore; gotErrs < 1 {
			t.Fatalf("expected inter-wave barrier sync failure counted, got delta=%d", gotErrs)
		}
		if d.commandWALCleanupNamespaceDirty.Load() {
			// Expected if final sync also failed or still dirty; when final sync
			// succeeds on retry, debt clears. Verify barrier itself didn't credit
			// removals before the final sync completed.
			if gotRemoved := d.commandWALCleanupRemoved.Load() - removedBefore; gotRemoved != 0 {
				t.Fatalf("expected barrier failure not to credit removals while dirty, got +%d", gotRemoved)
			}
		}
	})

	t.Run("recycled_only_skips_redundant_directory_syncs", func(t *testing.T) {
		if !commitlog.FixedWALCreationSupported() {
			t.Skip("fixed WAL recycling not supported on this platform")
		}
		dir := t.TempDir()
		d, err := Open(Options{
			Dir:                             dir,
			Durability:                      DurabilityWALOnRelaxed,
			CommandWAL:                      true,
			WALMaxSegmentBytes:              64 << 10,
			FreshRelaxedStandaloneWALStream: true,
			IndexOuterLeavesInValueLog:      true,
			DisableBackgroundPrune:          true,
			ValueLog: ValueLogOptions{
				PointerThreshold: 1 << 20,
			},
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		for batchIdx := 0; batchIdx < 10; batchIdx++ {
			b := d.NewBatch()
			for i := 0; i < 16; i++ {
				var k [8]byte
				binary.BigEndian.PutUint64(k[:], uint64(batchIdx*16+i))
				if err := b.Set(k[:], relaxedRotatedCommandWALTestValue('r', batchIdx*16+i)); err != nil {
					t.Fatalf("Set: %v", err)
				}
			}
			if err := b.Write(); err != nil {
				t.Fatalf("Write: %v", err)
			}
			if err := b.Close(); err != nil {
				t.Fatalf("Close batch: %v", err)
			}
		}
		if err := d.CheckpointWithoutCommandWALCleanup(); err != nil {
			t.Fatalf("CheckpointWithoutCommandWALCleanup: %v", err)
		}
		if got := waitForDurableRootThroughVisible7055(t, d); got < d.CommandWALNextLSN()-1 {
			t.Fatalf("durableRootAppliedCommandLSN=%d want >= %d", got, d.CommandWALNextLSN()-1)
		}

		// Simulate every covered segment being cleanly recycled (parent dir
		// already synced inside StageRecycledFixedWALSegment) and verify neither
		// the inter-wave barrier nor the final cleanup triggers a redundant
		// directory sync.
		origStage := stageRecycledFixedWALSegmentFn
		var recycledCount atomic.Int64
		stageRecycledFixedWALSegmentFn = func(path string, expectedIdentity rootpublication.StableIdentity, size int64) (*commitlog.RecycledFixedWALStage, bool, error) {
			if err := os.Remove(path); err != nil {
				return nil, false, err
			}
			recycledCount.Add(1)
			return nil, true, nil
		}
		defer func() { stageRecycledFixedWALSegmentFn = origStage }()

		origSyncDir := syncDirFn
		var redundantSyncs atomic.Int64
		walDir := WALDirPath(dir)
		syncDirFn = func(syncPath string) error {
			if syncPath == walDir {
				redundantSyncs.Add(1)
			}
			return origSyncDir(syncPath)
		}
		defer func() { syncDirFn = origSyncDir }()

		syncsBefore := d.commandWALCleanupNamespaceSyncs.Load()
		removedBefore := d.commandWALCleanupRemoved.Load()
		complete, err := d.CleanupCommandWALCoveredPrefix()
		if err != nil || !complete {
			t.Fatalf("CleanupCommandWALCoveredPrefix(recycled_only): complete=%v err=%v", complete, err)
		}
		if recycledCount.Load() < 2 {
			t.Fatalf("expected >= 2 recycled segments (multi-wave), got %d", recycledCount.Load())
		}
		if redundantSyncs.Load() != 0 {
			t.Fatalf("expected 0 redundant WAL directory syncs when all segments were recycled, got %d", redundantSyncs.Load())
		}
		if gotSyncs := d.commandWALCleanupNamespaceSyncs.Load() - syncsBefore; gotSyncs != 0 {
			t.Fatalf("expected 0 cleanup namespace sync counter increments for recycled-only cleanup, got %d", gotSyncs)
		}
		if gotRemoved := d.commandWALCleanupRemoved.Load() - removedBefore; gotRemoved < uint64(recycledCount.Load()) {
			t.Fatalf("expected recycled removals credited immediately, got +%d < %d", gotRemoved, recycledCount.Load())
		}
	})
}
