package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/durabilitycut"
)

func leafPackContentionPayload(seed, version int) []byte {
	buf := make([]byte, 320)
	x := uint64(seed+1)*0x9e3779b97f4a7c15 ^ uint64(version+1)*0xbf58476d1ce4e5b9 ^ 0x94d049bb133111eb
	for off := 0; off < len(buf); off += 8 {
		x ^= x >> 12
		x ^= x << 25
		x ^= x >> 27
		v := x * 0x2545f4914f6cdd1d
		for b := 0; b < 8 && off+b < len(buf); b++ {
			buf[off+b] = byte(v >> (8 * b))
		}
	}
	return buf
}

func leafPackContentionSetupMultiGenDB(t *testing.T) (*DB, *rewriteWriter, string, map[string][]byte) {
	t.Helper()
	dir := t.TempDir()
	db, leafLog := openLeafGenerationPackPublicationTestDB(t, dir)
	expected := make(map[string][]byte)

	writeBatch := func(prefix string, start, count, version int) {
		t.Helper()
		b := db.NewBatch()
		for i := start; i < start+count; i++ {
			k := fmt.Sprintf("%s-%05d", prefix, i)
			v := leafPackContentionPayload(i, version)
			if err := b.Set([]byte(k), v); err != nil {
				_ = b.Close()
				t.Fatalf("Set(%s): %v", k, err)
			}
			expected[k] = v
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("WriteSync(%s): %v", prefix, err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close(%s): %v", prefix, err)
		}
	}

	// Gen 1: keys that will be 100% overwritten (becomes dead sealed generation eligible for GC).
	writeBatch("dead", 0, 200, 1)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 1: %v", err)
	}
	// Gen 2: partially dead generation (will be candidate for leaf-generation-pack).
	writeBatch("pack-a", 0, 200, 1)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 2: %v", err)
	}
	// Gen 3: another partially dead generation for multi-generation pack selection.
	writeBatch("pack-b", 0, 200, 1)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 3: %v", err)
	}

	// Overwrite 100% of "dead" and 75% of "pack-a" and "pack-b" into newer generations,
	// then rotate twice so prior generations are no longer current or pinned by KeepRecent=1.
	writeBatch("dead", 0, 200, 2)
	writeBatch("pack-a", 0, 150, 2)
	writeBatch("pack-b", 0, 150, 2)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 4: %v", err)
	}
	writeBatch("anchor", 0, 16, 1)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}
	writeBatch("anchor", 0, 16, 2)
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}
	return db, leafLog, dir, expected
}

func TestLeafGenerationPackContention_CompactStorageDefersConflictAndRunsGC(t *testing.T) {
	disableLeafGenerationPackRebaseForTest(t)
	db, leafLog, dir, expected := leafPackContentionSetupMultiGenDB(t)

	// Force every leaf-generation-pack copy attempt to lose the basis race by
	// committing an unrelated foreground key right before publish.
	var injectedWrites atomic.Int32
	var expectedMu sync.Mutex
	unregister := registerLeafGenerationPackCopyHook(func(event leafGenerationPackCopyEvent) {
		if event.Phase != leafGenerationPackCopyComplete {
			return
		}
		n := injectedWrites.Add(1)
		k := fmt.Sprintf("conflict-fg-%04d", n)
		v := []byte("foreground-commit")
		if err := db.SetSync([]byte(k), v); err != nil {
			t.Errorf("SetSync(%s): %v", k, err)
			return
		}
		expectedMu.Lock()
		expected[k] = v
		expectedMu.Unlock()
	})

	stats, err := db.CompactStorage(context.Background(), CompactStorageOptions{
		Mode:                            CompactStorageFull,
		LeafPackMinExpectedReclaimBytes: 1,
		LeafPackMinReclaimPerCopyPPM:    1,
		LeafPackMaxGenerationsPerPass:   4,
	})
	unregister()

	if err != nil {
		closeLeafGenerationPackPublicationTestDB(t, db, leafLog)
		t.Fatalf("CompactStorage aborted on pure leaf-generation-pack publish conflict: %v (phases=%+v)", err, stats.Phases)
	}
	if injectedWrites.Load() == 0 {
		closeLeafGenerationPackPublicationTestDB(t, db, leafLog)
		t.Fatalf("expected leaf-generation-pack copy hook to fire at least once")
	}

	var sawDeferredPack bool
	var sawLeafGC bool
	for _, p := range stats.Phases {
		if p.Name == "leaf-generation-pack-1" && p.Status == CompactStoragePhaseStatusDeferred {
			sawDeferredPack = true
		}
		if p.Name == "leaf-generation-gc" && p.Status != CompactStoragePhaseStatusFailed {
			sawLeafGC = true
		}
	}
	if !sawDeferredPack {
		closeLeafGenerationPackPublicationTestDB(t, db, leafLog)
		t.Fatalf("expected leaf-generation-pack-1 to be marked deferred on publish conflict, phases=%+v", stats.Phases)
	}
	if !sawLeafGC {
		closeLeafGenerationPackPublicationTestDB(t, db, leafLog)
		t.Fatalf("expected leaf-generation-gc to still execute after deferred pack conflict, phases=%+v", stats.Phases)
	}
	if stats.LeafGenerationGC.GenerationsDeleted == 0 && stats.LeafGenerationGC.FilesDeleted == 0 {
		closeLeafGenerationPackPublicationTestDB(t, db, leafLog)
		t.Fatalf("expected leaf-generation-gc to reclaim already-dead sealed generations despite pack conflict, gc=%+v", stats.LeafGenerationGC)
	}

	closeLeafGenerationPackPublicationTestDB(t, db, leafLog)

	reopened, err := Open(leafGenerationPackPublicationTestOptions(dir))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	for k, want := range expected {
		got, err := reopened.Get([]byte(k))
		if err != nil {
			t.Fatalf("reopen Get(%q): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("reopen Get(%q) mismatch", k)
		}
	}
}

func TestLeafGenerationPackContention_ShrinksBatchAndPublishesUnderContinuousWrites(t *testing.T) {
	disableLeafGenerationPackRebaseForTest(t)
	db, leafLog, dir, expected := leafPackContentionSetupMultiGenDB(t)

	// Deterministically force publish conflicts on the initial 2 multi-generation
	// attempts so leafGenerationPackSelectedWithCarry shrinks the batch from 2
	// generations to 1, then allow the reduced batch to publish cleanly.
	var copyCompletions atomic.Int32
	var expectedMu sync.Mutex
	unregister := registerLeafGenerationPackCopyHook(func(event leafGenerationPackCopyEvent) {
		if event.Phase != leafGenerationPackCopyComplete {
			return
		}
		n := copyCompletions.Add(1)
		if n <= 2 {
			k := fmt.Sprintf("shrink-conflict-%04d", n)
			v := leafPackContentionPayload(int(n), 500+int(n))
			if err := db.SetSync([]byte(k), v); err != nil {
				t.Errorf("SetSync(%s): %v", k, err)
				return
			}
			expectedMu.Lock()
			expected[k] = v
			expectedMu.Unlock()
		}
	})

	stats, err := db.CompactStorage(context.Background(), CompactStorageOptions{
		Mode:                            CompactStorageFull,
		LeafPackMinExpectedReclaimBytes: 1,
		LeafPackMinReclaimPerCopyPPM:    1,
		LeafPackMaxGenerationsPerPass:   4,
		LeafPackMaxPasses:               1,
	})
	unregister()

	if err != nil {
		closeLeafGenerationPackPublicationTestDB(t, db, leafLog)
		t.Fatalf("CompactStorage failed during shrink-and-publish contention: %v (phases=%+v)", err, stats.Phases)
	}
	if len(stats.LeafGenerationPacks) != 1 || !stats.LeafGenerationPacks[0].Ran {
		closeLeafGenerationPackPublicationTestDB(t, db, leafLog)
		t.Fatalf("expected 1 completed LeafGenerationPack after shrinking, got packs=%+v phases=%+v",
			stats.LeafGenerationPacks, stats.Phases)
	}
	pack := stats.LeafGenerationPacks[0]
	if len(pack.Selection.GenerationIDs) < 2 {
		closeLeafGenerationPackPublicationTestDB(t, db, leafLog)
		t.Fatalf("expected initial multi-generation selection (>=2), got %v", pack.Selection.GenerationIDs)
	}
	if len(pack.Pack.SourceGenerationIDs) >= len(pack.Selection.GenerationIDs) {
		closeLeafGenerationPackPublicationTestDB(t, db, leafLog)
		t.Fatalf("expected published pack to use strictly fewer source generations after conflict shrink: published=%v initial=%v",
			pack.Pack.SourceGenerationIDs, pack.Selection.GenerationIDs)
	}
	if pack.Pack.CopyAttempts < 3 || pack.Pack.CopyAborts < 2 {
		closeLeafGenerationPackPublicationTestDB(t, db, leafLog)
		t.Fatalf("expected accumulated retry telemetry CopyAttempts>=3 CopyAborts>=2, got attempts=%d aborts=%d",
			pack.Pack.CopyAttempts, pack.Pack.CopyAborts)
	}

	closeLeafGenerationPackPublicationTestDB(t, db, leafLog)

	reopened, err := Open(leafGenerationPackPublicationTestOptions(dir))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	for k, want := range expected {
		got, err := reopened.Get([]byte(k))
		if err != nil {
			t.Fatalf("reopen Get(%q): %v", k, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("reopen Get(%q) mismatch", k)
		}
	}
}

func TestLeafGenerationPackContention_CompactStorageDoesNotDeferJoinedCleanupFailure(t *testing.T) {
	disableLeafGenerationPackRebaseForTest(t)
	db, leafLog, _, _ := leafPackContentionSetupMultiGenDB(t)

	// Force a publish conflict on attempt 1 AND inject an unlink cleanup failure
	// during cleanupCreatedSegments so rewriteLeafRefsOnline returns a mixed
	// (errLeafGenerationPackPublishConflict + cleanupErr) error. The inner retry
	// loop must NOT retry or strip the cleanup error, and CompactStorage must
	// surface the failure rather than deferring it as pure contention.
	injectedCleanupErr := errors.New("injected leaf pack cleanup failure")
	var copyCompletions atomic.Int32
	unregisterHook := registerLeafGenerationPackCopyHook(func(event leafGenerationPackCopyEvent) {
		if event.Phase != leafGenerationPackCopyComplete {
			return
		}
		n := copyCompletions.Add(1)
		if err := db.SetSync([]byte(fmt.Sprintf("mixed-conflict-%04d", n)), []byte("fg")); err != nil {
			t.Errorf("SetSync: %v", err)
		}
	})
	restoreCut := durabilitycut.Install(func(event durabilitycut.Event) error {
		if event.Namespace == durabilitycut.NamespaceUnlink && event.Resource == durabilitycut.ResourceOuterLeaf {
			return injectedCleanupErr
		}
		return nil
	})

	stats, err := db.CompactStorage(context.Background(), CompactStorageOptions{
		Mode:                            CompactStorageFull,
		LeafPackMinExpectedReclaimBytes: 1,
		LeafPackMinReclaimPerCopyPPM:    1,
		LeafPackMaxGenerationsPerPass:   4,
		LeafPackMaxPasses:               1,
	})
	restoreCut()
	unregisterHook()

	if err == nil || !errors.Is(err, injectedCleanupErr) {
		_ = db.Close()
		_ = leafLog.Close()
		t.Fatalf("CompactStorage err=%v want joined %v (phases=%+v)", err, injectedCleanupErr, stats.Phases)
	}
	if copyCompletions.Load() != 1 {
		_ = db.Close()
		_ = leafLog.Close()
		t.Fatalf("expected inner retry loop to stop immediately on mixed conflict+cleanup failure (attempts=%d want 1)", copyCompletions.Load())
	}
	for _, p := range stats.Phases {
		if p.Name == "leaf-generation-pack-1" && p.Status == CompactStoragePhaseStatusDeferred {
			_ = db.Close()
			_ = leafLog.Close()
			t.Fatalf("mixed conflict+cleanup failure was falsely marked deferred: %+v", p)
		}
	}
	if errors.Is(err, ErrRecoveryRequired) {
		closePoisonedLeafGenerationPackPublicationTestDB(t, db, leafLog)
	} else {
		closeLeafGenerationPackPublicationTestDB(t, db, leafLog)
	}
}

func TestLeafGenerationPackContention_PreservesJoinedFailures(t *testing.T) {
	ioFailure := errors.New("disk I/O failure")
	cases := []struct {
		name     string
		err      error
		wantPure bool
	}{
		{"nil", nil, false},
		{"pure_conflict", errLeafGenerationPackPublishConflict, true},
		{"wrapped_conflict", fmt.Errorf("leaf-generation-pack-1: %w", errLeafGenerationPackPublishConflict), true},
		{"joined_conflict", errors.Join(errLeafGenerationPackPublishConflict, errLeafGenerationPackPublishConflict), true},
		{"joined_io_error", errors.Join(errLeafGenerationPackPublishConflict, ioFailure), false},
		{"joined_recovery_required", errors.Join(errLeafGenerationPackPublishConflict, ErrRecoveryRequired), false},
		{"other_error", ioFailure, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := compactStorageOnlyLeafPackPublishConflict(tc.err); got != tc.wantPure {
				t.Fatalf("compactStorageOnlyLeafPackPublishConflict(%v) = %v, want %v", tc.err, got, tc.wantPure)
			}
		})
	}
}
