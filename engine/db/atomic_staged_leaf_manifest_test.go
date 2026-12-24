package db

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/rootpublication"
)

func TestRelaxedStagedLeafManifest_AtomicInstallSurvivesSealBeforePostWork(t *testing.T) {
	db, leafLog, _ := openLeafLogLaneGCTestDB(t, 32<<10)
	t.Cleanup(func() { closeLeafLogLaneGCTestDB(t, db, leafLog) })

	// Seed an initial key so manifest starts with the first leaf segment.
	seed := db.NewBatch()
	if err := seed.Set(leafGenerationKey("seed", 0), []byte("seed-value-0123456789")); err != nil {
		t.Fatal(err)
	}
	if err := seed.WriteSync(); err != nil {
		t.Fatal(err)
	}
	_ = seed.Close()

	db.mu.RLock()
	initialCount := len(leafGenerationManifestRawFileIDSet(db.leafGenerationManifest.clone()))
	db.mu.RUnlock()

	var hookTriggered atomic.Bool
	var hookErr atomic.Value
	db.testBeforeAcceptedRootPublicationWaitHook = func(_ rootpublication.PhysicalSealReceipt) {
		state := db.state.Load()
		if state == nil || state.LeafGenerations == nil {
			return
		}
		if len(state.LeafGenerations.FileToGeneration) <= initialCount {
			return
		}
		if !hookTriggered.CompareAndSwap(false, true) {
			return
		}

		// Verify db.leafGenerationManifest was already updated atomically with
		// DBState activation (before finalizeCommitPostWork runs).
		db.mu.RLock()
		manifestIDs := leafGenerationManifestRawFileIDSet(db.leafGenerationManifest.clone())
		db.mu.RUnlock()
		for rawFileID := range state.LeafGenerations.FileToGeneration {
			if _, ok := manifestIDs[rawFileID]; !ok {
				hookErr.Store(fmt.Errorf("db.leafGenerationManifest missing newly activated leaf file %d before finalizeCommitPostWork", rawFileID))
				return
			}
		}

		// Trigger CompactStorage's seal path right in the window between
		// releaseDurablePublish() and finalizeCommitPostWork(). If
		// db.leafGenerationManifest lagged behind DBState, sealing would
		// clone the stale manifest and publishLeafGenerationState(false)
		// would erase the newly written leaf file from DBState.LeafGenerations.
		if _, _, err := db.sealCompactStorageCurrentLeafGenerationWithStamp(nil); err != nil {
			hookErr.Store(fmt.Errorf("sealCompactStorageCurrentLeafGenerationWithStamp: %w", err))
			return
		}
	}
	defer func() {
		db.testBeforeAcceptedRootPublicationWaitHook = nil
	}()

	val := []byte("val-atomic-staged-leaf-manifest-race-guard-0123456789")
	for round := 0; round < 6 && !hookTriggered.Load(); round++ {
		b := db.NewBatch()
		for i := 0; i < 512; i++ {
			if err := b.Set(leafGenerationKey("race", round*512+i), val); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatal(err)
		}
		_ = b.Close()
	}

	if !hookTriggered.Load() {
		t.Fatal("expected rotated relaxed commit to trigger testBeforeAcceptedRootPublicationWaitHook")
	}
	if errVal := hookErr.Load(); errVal != nil {
		t.Fatal(errVal.(error))
	}

	// LeafGenerationPlan (used by leaf-generation-pack-1) must see every
	// reachable leaf segment in snap.state.LeafGenerations.FileToGeneration.
	if _, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true}); err != nil {
		t.Fatalf("LeafGenerationPlan after seal-before-postwork: %v", err)
	}
}
