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

	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                    dir,
		KeepRecent:             1,
		ChunkSize:              64 << 10,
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

	// Seed a few keys so VacuumIndexOnline swaps indexGen repeatedly.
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

	var stop atomic.Bool
	var wg sync.WaitGroup

	// Readers continuously inspect current indexGen via CompactStorage debt helpers
	// while VacuumIndexOnline swaps db.idx and indexGhostManager retires old gens.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			opts := CompactStorageOptions{Mode: CompactStorageFull}
			var report IndexVacuumTriggerReport
			for !stop.Load() {
				slots := d.compactStorageExpectedVacuumSlotCopies()
				_ = d.compactStorageIndexChunkSlackReclaimable(opts, report, slots)
				_, _ = d.currentIndexHasPrimary()
			}
		}()
	}

	ctx := context.Background()
	for i := 0; i < 32; i++ {
		// Mutate a key so VacuumIndexOnline performs a real generation swap.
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
}
