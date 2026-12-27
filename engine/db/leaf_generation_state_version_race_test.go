package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/rootpublication"
)

func TestCurrentLeafGenerationStateConsistency(t *testing.T) {
	manifest := &leafGenerationManifest{
		CurrentGenerationID: 2,
		Generations: []leafGenerationRecord{
			{GenerationID: 1, State: leafGenerationStateSealed, FileIDs: []uint32{101}},
			{GenerationID: 2, State: leafGenerationStateWritable, FileIDs: []uint32{202}},
		},
	}
	d := &DB{
		leafGenerationManifest:     manifest,
		leafGenerationStateVersion: 7,
	}

	// Fallback path when db.state has not been published yet.
	view, version := d.currentLeafGenerationState()
	if view == nil || version != 7 {
		t.Fatalf("fallback currentLeafGenerationState = (%v, %d), want (non-nil, 7)", view, version)
	}

	// Published path reads both fields atomically from db.state.Load().
	published := &DBState{
		LeafGenerations:            view,
		LeafGenerationStateVersion: 11,
	}
	d.state.Store(published)
	gotView, gotVersion := d.currentLeafGenerationState()
	if gotView != view || gotVersion != 11 {
		t.Fatalf("published currentLeafGenerationState = (%p, %d), want (%p, 11)", gotView, gotVersion, view)
	}
}

func TestCaptureRebuiltIndexDurableResourcesConcurrentActivationLeafGenerationStateVersionRace(t *testing.T) {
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

	leafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{})
	if err != nil {
		t.Fatalf("NewStandaloneLeafPageLog: %v", err)
	}
	d.SetLeafPageLog(leafLog)
	defer func() {
		d.SetLeafPageLog(nil)
		closeNoErr(t, leafLog)
	}()

	writeLeafGenerationKeys(t, d, "race-seed", 256, 'a')
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() {
		if err := snap.Close(); err != nil {
			t.Errorf("snap.Close: %v", err)
		}
	}()

	d.mu.RLock()
	slotResources := d.durableRoot.slotResources[d.durableRoot.slot]
	d.mu.RUnlock()
	source, err := rootpublication.CloneStableResourceSetExcludingKinds(slotResources)
	if err != nil {
		t.Fatalf("CloneStableResourceSetExcludingKinds: %v", err)
	}
	defer source.Release()

	meta := page.MetaPageBody{
		CommitSeq:         snap.state.CommitSeq,
		UserRootPageID:    snap.state.RootPageID,
		SystemRootPageID:  snap.state.SystemRootPageID,
		AppliedCommandLSN: snap.state.AppliedCommandLSN,
		MaxEntryRevision:  uint64(snap.state.MaxEntryRevision),
	}
	rebuiltPager := snap.idx.pager

	var stop atomic.Bool
	errCh := make(chan error, 4)
	var wg sync.WaitGroup

	// Writer continuously triggers rootPublicationVisibleInstallV1.activate(),
	// updating db.leafGenerationStateVersion under db.mu.Lock().
	wg.Add(1)
	go func() {
		defer wg.Done()
		val := bytes.Repeat([]byte("w"), 96)
		for i := 0; !stop.Load() && i < 64; i++ {
			b := d.NewBatch()
			for j := 0; j < 8; j++ {
				key := fmt.Sprintf("race-write/%04d/%02d", i, j)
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

	// Scanner concurrently invokes captureRebuiltIndexDurableResourcesWithWorkV1
	// (the exact helper entered by online vacuum's pre-cutover rebuild path).
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer stop.Store(true)
		for i := 0; i < 32; i++ {
			res, work, err := d.captureRebuiltIndexDurableResourcesWithWorkV1(rebuiltPager, meta, source)
			if err != nil {
				errCh <- fmt.Errorf("captureRebuiltIndexDurableResourcesWithWorkV1 iter %d: %w", i, err)
				return
			}
			if !work.ExactCandidateScan {
				res.Release()
				errCh <- fmt.Errorf("iter %d: expected ExactCandidateScan=true", i)
				return
			}
			res.Release()
		}
	}()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestVacuumIndexOnlineConcurrentWritesLeafGenerationStateVersionRace(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		KeepRecent:                 1,
		ChunkSize:                  64 << 10,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer closeNoErr(t, d)

	leafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{})
	if err != nil {
		t.Fatalf("NewStandaloneLeafPageLog: %v", err)
	}
	d.SetLeafPageLog(leafLog)
	defer func() {
		d.SetLeafPageLog(nil)
		closeNoErr(t, leafLog)
	}()

	// Seed multiple commits so VacuumIndexOnline has an older recoverable root
	// to rebuild before cutover while foreground writes continue concurrently.
	writeLeafGenerationKeys(t, d, "vac-seed-a", 256, 'a')
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}
	writeLeafGenerationKeys(t, d, "vac-seed-b", 256, 'b')
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}

	var stop atomic.Bool
	var written atomic.Int64
	errCh := make(chan error, 8)
	var wg sync.WaitGroup

	// Concurrent foreground writers driving rootPublicationVisibleInstallV1.activate()
	// and advancing db.leafGenerationStateVersion while online vacuum runs.
	for worker := 0; worker < 2; worker++ {
		workerID := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			val := bytes.Repeat([]byte{byte('x' + workerID)}, 128)
			for i := 0; !stop.Load(); i++ {
				b := d.NewBatch()
				for j := 0; j < 4; j++ {
					key := fmt.Sprintf("vac-live/%d/%05d/%02d", workerID, i, j)
					if err := b.Set([]byte(key), val); err != nil {
						_ = b.Close()
						errCh <- fmt.Errorf("worker %d set: %w", workerID, err)
						return
					}
				}
				if err := b.WriteSync(); err != nil {
					_ = b.Close()
					errCh <- fmt.Errorf("worker %d WriteSync: %w", workerID, err)
					return
				}
				if err := b.Close(); err != nil {
					errCh <- fmt.Errorf("worker %d close: %w", workerID, err)
					return
				}
				written.Add(1)
				runtime.Gosched()
			}
		}()
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Ensure foreground writers are actively committing before VacuumIndexOnline starts.
	for warmDeadline := time.Now().Add(5 * time.Second); written.Load() == 0 && time.Now().Before(warmDeadline); {
		select {
		case err := <-errCh:
			stop.Store(true)
			wg.Wait()
			t.Fatal(err)
		default:
			time.Sleep(time.Millisecond)
		}
	}

	warmupWrites := written.Load()

	// Run online vacuums concurrently with foreground writers; bounded catch-up
	// aborts under heavy concurrent writes are expected and retried. Keep
	// running until at least 2 vacuum passes succeed AND foreground writers
	// advance past warmupWrites (so fast runners cannot finish all vacuums
	// between two foreground commits).
	succeeded := 0
	for attempt := 0; ctx.Err() == nil && (succeeded < 2 || written.Load() == warmupWrites); attempt++ {
		if attempt >= 200 && succeeded >= 1 && written.Load() > warmupWrites {
			break
		}
		err := d.VacuumIndexOnline(ctx)
		if errors.Is(err, ErrVacuumConcurrentMutation) {
			runtime.Gosched()
			continue
		}
		if err != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("VacuumIndexOnline attempt %d: %v", attempt, err)
		}
		succeeded++
	}

	stop.Store(true)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if written.Load() <= warmupWrites {
		t.Fatalf("expected concurrent foreground writes during VacuumIndexOnline (warmup=%d final=%d)", warmupWrites, written.Load())
	}
	if succeeded == 0 {
		t.Fatal("expected at least one VacuumIndexOnline pass to complete")
	}

	// Verify seed keys survived concurrent writes + online vacuums intact.
	for _, prefix := range []string{"vac-seed-a", "vac-seed-b"} {
		key := []byte(fmt.Sprintf("%s-%04d", prefix, 0))
		if v, err := d.Get(key); err != nil || len(v) == 0 {
			t.Fatalf("Get(%q) after concurrent VacuumIndexOnline: len=%d err=%v", key, len(v), err)
		}
	}
}
