package db

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestValueLogGC_OuterLeafLedgerReclaimsUnderContinuousWritesWithoutStarvation(t *testing.T) {
	for _, coldLedger := range []bool{false, true} {
		name := "warm_ledger"
		if coldLedger {
			name = "cold_ledger_seed_then_fast_path"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			opts := leafGenerationPackPublicationTestOptions(dir)
			opts.CommandWAL = true
			opts.Durability = DurabilityDurable
			database, err := Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer closeNoErr(t, database)

			// Create 4 dead unreferenced value_vlog segments plus 1 live and 1 active segment.
			var deadPaths []string
			for seq := uint32(1); seq <= 4; seq++ {
				appendPointersInNewSegment(t, database.dir, 0, seq, uint64(seq)*1000, 4, func(i int) []byte {
					return []byte(fmt.Sprintf("dead-seg-%d-rec-%d", seq, i))
				})
				deadPaths = append(deadPaths, filepath.Join(ValueLogDirPath(database.dir), fmt.Sprintf("value-l0-%06d.log", seq)))
			}
			livePtr := appendPointersInNewSegment(t, database.dir, 0, 5, 50_000, 1, func(int) []byte {
				return []byte("live-payload-retained")
			})[0]
			appendPointersInNewSegment(t, database.dir, 0, 6, 60_000, 1, func(int) []byte {
				return []byte("active-head-segment")
			})
			if err := database.RefreshValueLogSet(); err != nil {
				t.Fatalf("RefreshValueLogSet: %v", err)
			}
			setValueLogPointer(t, database, []byte("live-key"), livePtr)
			if err := database.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}

			// Seed the ledger via a dry-run GC if testing warm_ledger; invalidate it for cold_ledger.
			if coldLedger {
				if l := database.valueLogSegmentLedger(); l != nil {
					l.invalidate()
				}
			} else {
				if _, err := database.ValueLogGC(context.Background(), ValueLogGCOptions{DryRun: true}); err != nil {
					t.Fatalf("warm ValueLogGC(DryRun): %v", err)
				}
			}

			// Drive continuous concurrent commits so unlocked post-scan commitSeq
			// checks would race and starve without publishPrepareMu-locked ledger GC.
			stopWriters := make(chan struct{})
			writerDone := make(chan error, 1)
			var writes atomic.Int64
			go func() {
				var seq int64
				for {
					select {
					case <-stopWriters:
						writerDone <- nil
						return
					default:
					}
					seq++
					key := []byte(fmt.Sprintf("concurrent-write-%06d", seq%64))
					val := []byte(fmt.Sprintf("v-%d", seq))
					if err := database.Set(key, val); err != nil {
						writerDone <- err
						return
					}
					writes.Add(1)
				}
			}()

			// Wait for the writer goroutine to be actively committing.
			deadline := time.Now().Add(5 * time.Second)
			for writes.Load() < 5 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}

			var fullScans atomic.Int64
			restore := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
				fullScans.Add(1)
			})
			stats, gcErr := database.ValueLogGC(context.Background(), ValueLogGCOptions{
				maxStaleRetries: compactStorageValueLogGCMaxStaleRetries,
			})
			restore()

			close(stopWriters)
			if wErr := <-writerDone; wErr != nil {
				t.Fatalf("concurrent writer error: %v", wErr)
			}
			if gcErr != nil {
				t.Fatalf("ValueLogGC: %v", gcErr)
			}
			if stats.AbortedStaleScan {
				t.Fatalf("ValueLogGC starved with AbortedStaleScan=true under %d concurrent writes: %+v", writes.Load(), stats)
			}
			if stats.SegmentsDeleted != len(deadPaths) {
				t.Fatalf("ValueLogGC deleted=%d want %d (stats=%+v, writes=%d)", stats.SegmentsDeleted, len(deadPaths), stats, writes.Load())
			}
			if coldLedger {
				if got := fullScans.Load(); got > 1 {
					t.Fatalf("cold_ledger ValueLogGC ran %d full reachability scans; want <= 1 (seed once then fast path)", got)
				}
			} else {
				if got := fullScans.Load(); got != 0 {
					t.Fatalf("warm_ledger ValueLogGC ran %d full reachability scans; want 0", got)
				}
			}
			for _, p := range deadPaths {
				if _, err := os.Stat(p); !os.IsNotExist(err) {
					t.Fatalf("dead segment %s still exists after ValueLogGC: err=%v", p, err)
				}
			}
			got, err := database.Get([]byte("live-key"))
			if err != nil || string(got) != "live-payload-retained" {
				t.Fatalf("live-key=%q err=%v want live-payload-retained", string(got), err)
			}
		})
	}
}

func TestCaptureRecoverableRootSetLockingPublishPrepare_NoDeadlockWhenDurablePublishHeld(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, database)

	// Simulate a private grouped producer holding durablePublishMu while needing
	// nested publishPrepareMu admission; captureRecoverableRootSetLockingPublishPrepare
	// must never block on durablePublishMu while holding publishPrepareMu.
	database.durablePublishMu.Lock()
	done := make(chan error, 1)
	go func() {
		database.maintenanceMu.Lock()
		defer database.maintenanceMu.Unlock()
		set, err := database.captureRecoverableRootSetLockingPublishPrepare(context.Background())
		if err != nil {
			done <- err
			return
		}
		database.publishPrepareMu.Unlock()
		set.Release()
		done <- nil
	}()

	// Hold durablePublishMu briefly and acquire nested publishPrepareMu admission
	// (which would deadlock if the goroutine held publishPrepareMu while waiting
	// on durablePublishMu).
	time.Sleep(3 * time.Millisecond)
	database.publishPrepareMu.RLockNested()
	database.publishPrepareMu.RUnlock()
	database.durablePublishMu.Unlock()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("captureRecoverableRootSetLockingPublishPrepare: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("captureRecoverableRootSetLockingPublishPrepare deadlocked while durablePublishMu was held")
	}
}
