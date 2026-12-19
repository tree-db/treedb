package db

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/valuelog"
)

func TestCompactStorageReclamationPreservesJoinedFailures(t *testing.T) {
	ioFailure := errors.New("storage cleanup failed")
	for _, tc := range []struct {
		name     string
		err      error
		deferred bool
	}{
		{"stale", ErrRecoverableRootSetStale, true},
		{"wrapped-stale", fmt.Errorf("capture: %w", ErrRecoverableRootSetStale), true},
		{"joined-stale", errors.Join(ErrRecoverableRootSetStale, ErrRecoverableRootSetStale), true},
		{"joined-coordinator-stale", errors.Join(ErrRecoverableRootSetStale, rootpublication.ErrInvalidCandidate), true},
		{"bare-invalid-candidate", rootpublication.ErrInvalidCandidate, false},
		{"joined-recovery-required", errors.Join(ErrRecoverableRootSetStale, rootpublication.ErrRecoveryRequired), false},
		{"joined-cleanup", errors.Join(ErrRecoverableRootSetStale, ioFailure), false},
		{"wrapped-joined-cleanup", fmt.Errorf("capture: %w", errors.Join(ErrRecoverableRootSetStale, ioFailure)), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var database DB
			var stats CompactStorageStats
			err := database.runCompactStorageReclamationPhase(context.Background(), &stats, "gc", func() error { return tc.err })
			if tc.deferred {
				if err != nil || len(stats.Phases) != 1 || stats.Phases[0].Status != CompactStoragePhaseStatusDeferred {
					t.Fatalf("pure contention not deferred: err=%v phases=%+v", err, stats.Phases)
				}
			} else if err == nil || stats.Phases[0].Status == CompactStoragePhaseStatusDeferred {
				t.Fatalf("non-contention failure hidden: err=%v phases=%+v", err, stats.Phases)
			}
		})
	}
}

func TestCompactStorageDefersContendedValueLogGC(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{Dir: dir, Durability: DurabilityWALOffRelaxed, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	var orphan string
	for seq := uint32(1); seq <= 3; seq++ {
		id, err := valuelog.EncodeFileID(0, seq)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(ValueLogDirPath(dir), fmt.Sprintf("value-l0-%06d.log", seq))
		writer, err := valuelog.NewWriter(path, id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Append(0, nil, uint64(seq), []byte("unreferenced value")); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		registerTestValueLogProducer(t, dir, path, id)
		if seq == 1 {
			orphan = path
		}
	}
	epoch := database.systemRootPublishEpoch.Load()
	defer database.systemRootPublishEpoch.Store(epoch)
	var gcPhase, refused, refusalPreserved bool
	database.compactStorageBeforePhase = func(phase string) {
		if refused && !refusalPreserved {
			// Check the refused pass before a later phase may capture a fresh
			// capability and legitimately reclaim the same candidate.
			if _, err := os.Stat(orphan); err != nil {
				t.Fatalf("refused GC lost original candidate: %v", err)
			}
			refusalPreserved = true
		}
		gcPhase = phase == "value-log-gc"
	}
	database.testValueLogGCBeforeRevalidateHook = func() {
		if gcPhase {
			refused = true
			database.systemRootPublishEpoch.Add(1)
		}
	}
	defer func() {
		database.compactStorageBeforePhase = nil
		database.testValueLogGCBeforeRevalidateHook = nil
	}()
	stats, err := database.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageQuick})
	if err != nil {
		t.Fatalf("normal publisher contention failed compaction: %v", err)
	}
	if !refused || !refusalPreserved {
		t.Fatal("fixture did not reach destructive GC revalidation")
	}
	for _, phase := range stats.Phases {
		if phase.Name != "value-log-gc" {
			continue
		}
		if phase.Status != CompactStoragePhaseStatusDeferred || !phase.Skipped || phase.SkipReason == "" {
			t.Fatalf("refused GC was not reported as deferred: %+v", phase)
		}
		database.compactStorageBeforePhase = nil
		database.testValueLogGCBeforeRevalidateHook = nil
		database.systemRootPublishEpoch.Store(epoch)
		if _, err := database.ValueLogGC(context.Background(), ValueLogGCOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(orphan); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("later uncontended GC did not reclaim candidate: %v", err)
		}
		return
	}
	t.Fatal("missing value-log-gc phase")
}

func TestCompactStorageLeafGCSettleKeepsPriorDeletions(t *testing.T) {
	ctx := context.Background()
	database, leafLog := openLeafPackRebaseTestDB(t, t.TempDir(), false)
	defer closeLeafGenerationPackPublicationTestDB(t, database, leafLog)

	writeLeafGenerationKeys(t, database, "key", 64, 'a')
	first, _ := currentLeafSegmentOrFatal(t, leafLog)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatal(err)
	}
	writeLeafGenerationKeys(t, database, "key", 64, 'b')
	second, _ := currentLeafSegmentOrFatal(t, leafLog)
	prior, err := database.LeafGenerationGC(ctx, LeafGenerationGCOptions{ConvergeFallback: true})
	if err != nil || prior.GenerationsDeleted != 1 || prior.FilesDeleted != 1 {
		t.Fatalf("initial LeafGenerationGC = %+v, %v, want one generation and file deleted", prior, err)
	}

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatal(err)
	}
	writeLeafGenerationKeys(t, database, "key", 64, 'c')
	if err := database.refreshDurableRootFallback(); err != nil {
		t.Fatal(err)
	}
	stats := CompactStorageStats{LeafGenerationGC: prior}
	var remainingPackPasses int
	var packPlan compactStorageLeafPackPlanState
	opts := normalizeCompactStorageOptions(CompactStorageOptions{Mode: CompactStorageFull})
	if err := database.settleCompactStorageGCWithOwner(ctx, opts, &stats, true, nil, nil, &remainingPackPasses, nil, &packPlan, nil); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{first, second} {
		if err := waitForPathRemoval(path, 5*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	if got := stats.LeafGenerationGC; got.GenerationsDeleted != 2 || got.FilesDeleted != 2 || got.BytesDeleted <= prior.BytesDeleted {
		t.Fatalf("settled LeafGenerationGC = %+v, want both passes' deletions (initial %+v)", got, prior)
	}
}
