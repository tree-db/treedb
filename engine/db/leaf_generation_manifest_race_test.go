package db

import (
	"bytes"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func TestLeafGenerationPackResolveSourceFileIDsConcurrentActivationRace(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		KeepRecent:                 1,
		ChunkSize:                  64 << 10,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer closeNoErr(t, d)

	leafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{
		MaxSegmentBytes: 16 << 10,
	})
	if err != nil {
		t.Fatalf("NewStandaloneLeafPageLog: %v", err)
	}
	d.SetLeafPageLog(leafLog)
	defer func() {
		d.SetLeafPageLog(nil)
		closeNoErr(t, leafLog)
	}()

	writeLeafGenerationKeys(t, d, "manifest-race-seed", 256, 'a')
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Seal the seeded generation so resolveLeafGenerationPackSourceFileIDs has
	// a valid sealed generation ID to resolve on every iteration.
	sealed, err := d.sealCompactStorageCurrentLeafGeneration(nil)
	if err != nil {
		t.Fatalf("sealCompactStorageCurrentLeafGeneration: %v", err)
	}
	if !sealed {
		t.Fatal("expected seeded leaf generation to seal")
	}

	d.mu.RLock()
	initialManifest := d.leafGenerationManifest
	var sealedGenID uint64
	if initialManifest != nil {
		for _, gen := range initialManifest.Generations {
			if gen.State == leafGenerationStateSealed && len(gen.FileIDs) > 0 {
				sealedGenID = gen.GenerationID
				break
			}
		}
	}
	d.mu.RUnlock()
	if sealedGenID == 0 {
		t.Fatal("expected at least one sealed leaf generation with file IDs")
	}

	var stop atomic.Bool
	errCh := make(chan error, 8)
	var wg sync.WaitGroup

	// Writer runs a fixed bounded workload that triggers
	// rootPublicationVisibleInstallV1.activate() with leaf-segment rotations,
	// installing new db.leafGenerationManifest snapshots under db.mu.Lock()
	// without holding db.writeMu.Lock().
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer stop.Store(true)
		val := bytes.Repeat([]byte("m"), 256)
		for i := 0; i < 32; i++ {
			b := d.NewBatch()
			for j := 0; j < 16; j++ {
				key := fmt.Sprintf("manifest-race-write/%04d/%02d", i, j)
				if err := b.Set([]byte(key), val); err != nil {
					_ = b.Close()
					errCh <- fmt.Errorf("batch set: %w", err)
					return
				}
			}
			if err := b.WriteSync(); err != nil {
				_ = b.Close()
				errCh <- fmt.Errorf("batch WriteSync: %w", err)
				return
			}
			if err := b.Close(); err != nil {
				errCh <- fmt.Errorf("batch Close: %w", err)
				return
			}
		}
	}()

	// Reader concurrently invokes resolveLeafGenerationPackSourceFileIDs until
	// the writer completes its bounded workload (and at least 64 iterations).
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; !stop.Load() || i < 64; i++ {
			fileIDs, matched, err := d.resolveLeafGenerationPackSourceFileIDs([]uint64{sealedGenID})
			if err != nil {
				errCh <- fmt.Errorf("resolveLeafGenerationPackSourceFileIDs iter %d: %w", i, err)
				return
			}
			if matched != 1 || len(fileIDs) == 0 {
				errCh <- fmt.Errorf("iter %d: got matched=%d fileIDs=%v, want matched=1 non-empty", i, matched, fileIDs)
				return
			}
			if i%8 == 7 {
				runtime.Gosched()
			}
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	d.mu.RLock()
	finalManifest := d.leafGenerationManifest
	d.mu.RUnlock()
	if finalManifest == initialManifest {
		t.Fatal("expected concurrent WriteSync activations to install a new db.leafGenerationManifest")
	}
}
