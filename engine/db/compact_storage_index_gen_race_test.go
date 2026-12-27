package db

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func TestCompactStorageIndexGenHelpers_ConcurrentGhostRetirementRace(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	for _, tc := range []struct {
		name      string
		chunkSize int64
	}{
		{name: "small_chunk_64KiB", chunkSize: 64 << 10},
		// > defaultChunkSize (256 KiB) so vacuumReplacementChunkSize reads both
		// gen.pager and gen.allocator during compactStorageIndexChunkSlackReclaimable.
		{name: "large_chunk_1MiB", chunkSize: 1 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			d, err := Open(Options{
				Dir:                    dir,
				KeepRecent:             1,
				ChunkSize:              tc.chunkSize,
				DisableBackgroundPrune: true,
			})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() {
				if err := d.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			}()

			// Seed keys so VacuumIndexOnline swaps indexGen repeatedly.
			b := d.NewBatch()
			for i := 0; i < 64; i++ {
				if err := b.Set([]byte(fmt.Sprintf("k-%04d", i)), []byte("value-payload-for-compact-storage-indexgen-race")); err != nil {
					_ = b.Close()
					t.Fatalf("Set: %v", err)
				}
			}
			if err := b.WriteSync(); err != nil {
				_ = b.Close()
				t.Fatalf("WriteSync: %v", err)
			}
			if err := b.Close(); err != nil {
				t.Fatalf("Close batch: %v", err)
			}

			// 1. Deterministic checkpoint overlap: capture oldGen inside
			//    withCurrentIndexGen, swap db.idx via forced vacuum + scavenge(0)
			//    while the helper is paused mid-inspection, then resume so the
			//    callback reads oldGen.primary / oldGen.pager / oldGen.allocator
			//    and performs the final release of the retired generation.
			oldGen := d.idx.Load()
			if oldGen == nil {
				t.Fatal("expected non-nil initial indexGen")
			}
			captured := make(chan struct{})
			resume := make(chan struct{})
			var hooked atomic.Bool
			prevHook := testCompactStorageWithCurrentIndexGenHook
			testCompactStorageWithCurrentIndexGenHook = func(idx *indexGen) {
				if idx == oldGen && hooked.CompareAndSwap(false, true) {
					close(captured)
					<-resume
				}
			}
			defer func() { testCompactStorageWithCurrentIndexGenHook = prevHook }()

			opts := CompactStorageOptions{Mode: CompactStorageFull}
			var report IndexVacuumTriggerReport
			readerDone := make(chan struct{})
			go func() {
				defer close(readerDone)
				slots := d.compactStorageExpectedVacuumSlotCopies()
				_ = d.compactStorageIndexChunkSlackReclaimable(opts, report, slots)
			}()

			<-captured
			// Mutate + force vacuum swap + attempt ghost scavenge while reader
			// still holds oldGen pinned.
			wb := d.NewBatch()
			if err := wb.Set([]byte("k-0000"), []byte("v-deterministic-swap")); err != nil {
				_ = wb.Close()
				close(resume)
				<-readerDone
				t.Fatalf("Set deterministic: %v", err)
			}
			if err := wb.WriteSync(); err != nil {
				_ = wb.Close()
				close(resume)
				<-readerDone
				t.Fatalf("WriteSync deterministic: %v", err)
			}
			_ = wb.Close()

			ctx := context.Background()
			if _, err := d.vacuumIndexOnlineWithStatsForced(ctx, true); err != nil {
				close(resume)
				<-readerDone
				t.Fatalf("vacuumIndexOnlineWithStatsForced deterministic: %v", err)
			}
			if d.ghostManager != nil {
				d.ghostManager.scavenge(0)
			}
			close(resume)
			<-readerDone
			testCompactStorageWithCurrentIndexGenHook = prevHook

			// 2. Concurrent stress loop: 4 readers hammering all compactStorage
			//    indexGen helpers while vacuum swaps + ghost scavenges run.
			var stop atomic.Bool
			var wg sync.WaitGroup
			for r := 0; r < 4; r++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for !stop.Load() {
						slots := d.compactStorageExpectedVacuumSlotCopies()
						_ = d.compactStorageIndexChunkSlackReclaimable(opts, report, slots)
						_, _ = d.currentIndexHasPrimary()
					}
				}()
			}

			for i := 0; i < 16; i++ {
				wb := d.NewBatch()
				if err := wb.Set([]byte(fmt.Sprintf("k-%04d", i%64)), []byte(fmt.Sprintf("v-%04d", i))); err != nil {
					_ = wb.Close()
					stop.Store(true)
					wg.Wait()
					t.Fatalf("Set %d: %v", i, err)
				}
				if err := wb.WriteSync(); err != nil {
					_ = wb.Close()
					stop.Store(true)
					wg.Wait()
					t.Fatalf("WriteSync %d: %v", i, err)
				}
				_ = wb.Close()

				if _, err := d.vacuumIndexOnlineWithStatsForced(ctx, true); err != nil {
					stop.Store(true)
					wg.Wait()
					t.Fatalf("vacuumIndexOnlineWithStatsForced %d: %v", i, err)
				}
				if d.ghostManager != nil {
					d.ghostManager.scavenge(0)
				}
			}

			stop.Store(true)
			wg.Wait()
		})
	}
}

func TestCompactStorageIndexGenHelpers_ConcurrentCloseRace(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	// Deliberately overlap DB.Close() with ExpectedIndexVacuumSlotCopies and
	// compactStorageIndexChunkSlackReclaimable (including with a retired
	// generation pinned across the Close boundary).
	for iter := 0; iter < 6; iter++ {
		dir := t.TempDir()
		d, err := Open(Options{
			Dir:                    dir,
			KeepRecent:             1,
			ChunkSize:              1 << 20,
			DisableBackgroundPrune: true,
		})
		if err != nil {
			t.Fatalf("iter %d Open: %v", iter, err)
		}
		b := d.NewBatch()
		if err := b.Set([]byte("k-close"), []byte("v-close")); err != nil {
			_ = b.Close()
			_ = d.Close()
			t.Fatalf("iter %d Set: %v", iter, err)
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			_ = d.Close()
			t.Fatalf("iter %d WriteSync: %v", iter, err)
		}
		_ = b.Close()

		// Retire one generation before overlapping readers with Close().
		if _, err := d.vacuumIndexOnlineWithStatsForced(context.Background(), true); err != nil {
			_ = d.Close()
			t.Fatalf("iter %d vacuum: %v", iter, err)
		}

		var stop atomic.Bool
		var wg sync.WaitGroup
		opts := CompactStorageOptions{Mode: CompactStorageFull}
		var report IndexVacuumTriggerReport
		for r := 0; r < 4; r++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for !stop.Load() {
					slots := d.ExpectedIndexVacuumSlotCopies()
					_ = d.compactStorageIndexChunkSlackReclaimable(opts, report, slots)
					_, _ = d.currentIndexHasPrimary()
				}
			}()
		}

		runtime.Gosched()
		if err := d.Close(); err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("iter %d Close: %v", iter, err)
		}
		stop.Store(true)
		wg.Wait()
	}
}
