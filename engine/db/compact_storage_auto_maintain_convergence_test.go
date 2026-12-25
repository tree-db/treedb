package db

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCompactStorage_ContendedLeafGenerationGCDefersAndAllowsIndexVacuum(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online index vacuum unsupported on windows")
	}
	fix := fastPlanOpenBloatedOuterLeafFixture(t, false)

	reopenOpts := fix.opts
	reopenOpts.ValueLog.ForcePointers = false
	reopenOpts.ValueLog.PointerThreshold = 128
	db, err := Open(reopenOpts)
	if err != nil {
		t.Fatalf("reopen fixture: %v", err)
	}
	defer closeNoErr(t, db)

	leafLog := newRewriteWriter(ValueLogDirPath(fix.dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(fix.dir), rewriteLeafLogLaneID, 10)
	leafLog.blockCompression = true
	db.SetLeafPageLog(leafLog)
	defer func() {
		db.SetLeafPageLog(nil)
		closeNoErr(t, leafLog)
	}()

	// Create a dead sealed leaf generation and disable leafGenerationLedger so
	// leaf-generation-gc actually runs a cold reachability scan (the path this
	// test injects concurrent writes into via registerLeafGenerationLiveScanHook)
	// instead of taking the warm-ledger fast path preserved across pack/rewrite.
	disableLeafGenerationLedgerForTest(t, db)
	writeLeafGenerationKeys(t, db, "dead-gen", 64, 'a')
	deadPath, _ := currentLeafSegmentOrFatal(t, leafLog)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, db, "dead-gen", 64, 'b')
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}

	var inLeafGC atomic.Bool
	var contendedWrites atomic.Int64
	var preservedAfterDefer atomic.Bool
	db.compactStorageBeforePhase = func(phase string) {
		if phase == "system-metadata-gc" {
			if _, err := os.Stat(deadPath); err == nil {
				preservedAfterDefer.Store(true)
			}
		}
		inLeafGC.Store(phase == "leaf-generation-gc")
	}
	defer func() { db.compactStorageBeforePhase = nil }()

	unregisterHook := registerLeafGenerationLiveScanHook(func() {
		if !inLeafGC.Load() {
			return
		}
		n := contendedWrites.Add(1)
		key := []byte(fmt.Sprintf("contend-write-%04d", n))
		_ = db.SetSync(key, []byte("v"))
	})
	defer unregisterHook()

	stats, err := db.CompactStorage(context.Background(), CompactStorageOptions{
		Mode:                    CompactStorageQuick,
		AllowStaleAuditSnapshot: true,
	})
	if err != nil {
		t.Fatalf("CompactStorage failed when leaf-generation-gc contended on stale root set: %v", err)
	}
	if contendedWrites.Load() < 2 {
		t.Fatalf("expected bounded fresh-capture retries on leaf-generation-gc, got %d writes", contendedWrites.Load())
	}

	var sawLeafGCDeferred, sawSystemMetaGC, sawIndexVacuumSucceeded bool
	for _, phase := range stats.Phases {
		switch phase.Name {
		case "leaf-generation-gc":
			if phase.Status == CompactStoragePhaseStatusDeferred && phase.Skipped {
				sawLeafGCDeferred = true
			}
		case "system-metadata-gc":
			sawSystemMetaGC = true
		case "index-vacuum":
			if phase.Status == CompactStoragePhaseStatusSucceeded {
				sawIndexVacuumSucceeded = true
			}
		}
	}
	if !sawLeafGCDeferred {
		t.Fatalf("expected leaf-generation-gc to defer cleanly, phases=%+v", stats.Phases)
	}
	if !preservedAfterDefer.Load() {
		t.Fatalf("deferred leaf-generation-gc must not delete candidate segment prematurely")
	}
	// Verify pre-publication revalidation failure never leaks predicted
	// BytesDeleted when leaf-generation-gc defers.
	if stats.LeafGenerationGC.BytesDeleted > 0 && stats.LeafGenerationGC.GenerationsDeleted == 0 && stats.LeafGenerationGC.FilesDeleted == 0 {
		t.Fatalf("deferred leaf-generation-gc leaked predicted BytesDeleted: %+v", stats.LeafGenerationGC)
	}
	if !sawSystemMetaGC {
		t.Fatalf("expected system-metadata-gc to execute after deferred leaf-generation-gc, phases=%+v", stats.Phases)
	}
	if !sawIndexVacuumSucceeded {
		t.Fatalf("expected index-vacuum to succeed after deferred leaf-generation-gc, phases=%+v", stats.Phases)
	}

	// Once contention ended after leaf-generation-gc, either settle-leaf-generation-gc
	// or a follow-up uncontended LeafGenerationGC reclaims the dead segment cleanly.
	inLeafGC.Store(false)
	unregisterHook()
	if _, err := os.Stat(deadPath); err == nil {
		gcStats, err := db.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{
			DetachSealedCurrentWriters: true,
			ConvergeFallback:           true,
		})
		if err != nil {
			t.Fatalf("uncontended LeafGenerationGC: %v", err)
		}
		if gcStats.GenerationsDeleted == 0 || gcStats.FilesDeleted == 0 {
			t.Fatalf("expected uncontended LeafGenerationGC to reclaim dead generation, got %+v", gcStats)
		}
	}
	if err := waitForPathRemoval(deadPath, 5*time.Second); err != nil {
		t.Fatalf("dead segment still present after settle/GC: %v", err)
	}
}

func TestCompactStorage_LeafGenerationGCReclaimsUnderSteadyForegroundWrites(t *testing.T) {
	db, leafLog := openLeafGenerationGCTestDB(t)

	writeLeafGenerationKeys(t, db, "steady", 128, 'a')
	deadPath, _ := currentLeafSegmentOrFatal(t, leafLog)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, db, "steady", 128, 'b')
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}

	// Start a steady foreground writer simulating periodic production writes.
	stopWriter := make(chan struct{})
	var writerWG sync.WaitGroup
	var writesDone atomic.Int64
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		ticker := time.NewTicker(15 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopWriter:
				return
			case <-ticker.C:
				seq := writesDone.Add(1)
				_ = db.SetSync([]byte(fmt.Sprintf("fg-steady-%06d", seq)), []byte("live-value"))
			}
		}
	}()

	// Wait until at least one foreground write has landed before compacting.
	deadline := time.Now().Add(2 * time.Second)
	for writesDone.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	var reclaimed bool
	for pass := 0; pass < 3 && !reclaimed; pass++ {
		stats, err := db.CompactStorage(context.Background(), CompactStorageOptions{
			Mode:                    CompactStorageQuick,
			AllowStaleAuditSnapshot: true,
		})
		if err != nil {
			close(stopWriter)
			writerWG.Wait()
			t.Fatalf("pass %d CompactStorage under steady writes: %v", pass+1, err)
		}
		if stats.LeafGenerationGC.GenerationsDeleted > 0 || stats.LeafGenerationGC.FilesDeleted > 0 {
			reclaimed = true
		}
		if _, statErr := os.Stat(deadPath); os.IsNotExist(statErr) {
			reclaimed = true
		}
	}

	close(stopWriter)
	writerWG.Wait()

	if !reclaimed {
		t.Fatalf("dead sealed leaf_vlog generation %s was not reclaimed under steady foreground writes (writes=%d)", deadPath, writesDone.Load())
	}
	if err := waitForPathRemoval(deadPath, 5*time.Second); err != nil {
		t.Fatalf("dead sealed leaf_vlog file still present after reclamation: %v", err)
	}
	expectLeafGenerationValue(t, db, leafGenerationKey("steady", 0), 'b')
	expectLeafGenerationValue(t, db, leafGenerationKey("steady", 127), 'b')
}

func TestCompactStorage_LockMaintenanceContextCancelsPromptly(t *testing.T) {
	db, _ := openLeafGenerationGCTestDB(t)

	// Hold db.maintenanceMu to simulate a long-running background maintenance pass.
	db.maintenanceMu.Lock()
	defer db.maintenanceMu.Unlock()

	checkPromptDeadline := func(name string, fn func(context.Context) error) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()
		started := time.Now()
		err := fn(ctx)
		elapsed := time.Since(started)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%s err=%v want context.DeadlineExceeded (elapsed=%v)", name, err, elapsed)
		}
		if elapsed > 200*time.Millisecond {
			t.Fatalf("%s took %v to honor 40ms deadline (want < 200ms)", name, elapsed)
		}
	}

	checkPromptDeadline("CompactStorage", func(ctx context.Context) error {
		_, err := db.CompactStorage(ctx, CompactStorageOptions{Mode: CompactStorageQuick})
		return err
	})
	checkPromptDeadline("ValueLogGC", func(ctx context.Context) error {
		_, err := db.ValueLogGC(ctx, ValueLogGCOptions{})
		return err
	})
	checkPromptDeadline("LeafGenerationGC", func(ctx context.Context) error {
		_, err := db.LeafGenerationGC(ctx, LeafGenerationGCOptions{})
		return err
	})
	checkPromptDeadline("ValueLogRewriteOnline", func(ctx context.Context) error {
		_, err := db.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{})
		return err
	})
	checkPromptDeadline("SystemMetadataGC", func(ctx context.Context) error {
		_, err := db.SystemMetadataGC(ctx, SystemMetadataGCOptions{})
		return err
	})
}

func TestCompactStorage_RunPhaseHonorsCanceledContext(t *testing.T) {
	db, leafLog := openLeafGenerationGCTestDB(t)
	writeLeafGenerationKeys(t, db, "cancel", 32, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, db, "cancel", 32, 'b')

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var sawSystemMetaGC atomic.Bool
	var sawIndexVacuum atomic.Bool
	db.compactStorageBeforePhase = func(phase string) {
		switch phase {
		case "leaf-generation-gc":
			cancel()
		case "system-metadata-gc":
			sawSystemMetaGC.Store(true)
		case "index-vacuum":
			sawIndexVacuum.Store(true)
		}
	}
	defer func() { db.compactStorageBeforePhase = nil }()

	_, err := db.CompactStorage(ctx, CompactStorageOptions{
		Mode:                    CompactStorageQuick,
		AllowStaleAuditSnapshot: true,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("CompactStorage err=%v want context.Canceled", err)
	}
	if sawSystemMetaGC.Load() || sawIndexVacuum.Load() {
		t.Fatalf("CompactStorage continued executing phases after ctx cancel: systemMeta=%v indexVacuum=%v",
			sawSystemMetaGC.Load(), sawIndexVacuum.Load())
	}
}
