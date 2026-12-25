package db

import (
	"fmt"
	"strconv"
	"testing"
	"time"
)

func TestBackgroundPruneMakesProgress(t *testing.T) {
	dir := t.TempDir()

	d, err := Open(Options{
		Dir:               dir,
		KeepRecent:        1,
		PruneInterval:     5 * time.Millisecond,
		PruneMaxPages:     1_000_000,
		PruneMaxDuration:  25 * time.Millisecond,
		PreferAppendAlloc: true,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = d.Close() }()
	initialStats := d.Stats()
	initialFreePages, err := strconv.ParseUint(initialStats["treedb.freelist.free_pages_total"], 10, 64)
	if err != nil {
		t.Fatalf("parse initial freelist free pages: %v", err)
	}

	const (
		commits = 6
		keys    = 200
	)

	for c := 0; c < commits; c++ {
		b := d.NewBatch()
		for i := 0; i < keys; i++ {
			k := []byte(fmt.Sprintf("k%08d", i))
			v := []byte(fmt.Sprintf("v%08d-%08d", c, i))
			if err := b.Set(k, v); err != nil {
				t.Fatalf("set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("write: %v", err)
		}
		_ = b.Close()
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		stats := d.Stats()
		if stats["treedb.prune.enabled"] == "true" {
			pruned, pruneErr := strconv.ParseUint(stats["treedb.prune.pages_freed"], 10, 64)
			freePages, freeErr := strconv.ParseUint(stats["treedb.freelist.free_pages_total"], 10, 64)
			// Durable-root COW generations seal retired pages into the freelist
			// directly; legacy graveyard work still increments prune.pages_freed.
			if pruneErr == nil && freeErr == nil && (pruned > 0 || freePages > initialFreePages) {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}

	stats := d.Stats()
	t.Fatalf("expected retired-page reclamation progress; prune_enabled=%q prune_pages_freed=%q freelist_free_pages=%q initial_freelist_free_pages=%d", stats["treedb.prune.enabled"], stats["treedb.prune.pages_freed"], stats["treedb.freelist.free_pages_total"], initialFreePages)
}

func TestBackgroundPruneStopsOnClose(t *testing.T) {
	dir := t.TempDir()

	d, err := Open(Options{
		Dir:           dir,
		KeepRecent:    1,
		PruneInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	b := d.NewBatch()
	_ = b.Set([]byte("k"), []byte("v"))
	_ = b.Write()
	_ = b.Close()

	done := make(chan error, 1)
	go func() {
		done <- d.Close()
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Close() did not return; background pruner likely stuck")
	}
}

func TestBackgroundPruneKickVsIdleExitDoesNotStrandRetiredPages(t *testing.T) {
	d, err := Open(Options{
		Dir:           t.TempDir(),
		KeepRecent:    1,
		PruneInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = d.Close() }()

	idx := d.idx.Load()
	if idx == nil || idx.allocator == nil || idx.graveyard == nil {
		t.Fatal("missing active index generation")
	}

	// Stress the boundary where pruneWorker drains one batch and attempts to
	// park at 0 Hz while a subsequent batch is retired and kicked concurrently.
	for round := 0; round < 64; round++ {
		p1, err := idx.allocator.Alloc(1)
		if err != nil {
			t.Fatalf("alloc p1 round=%d: %v", round, err)
		}
		p2, err := idx.allocator.Alloc(1)
		if err != nil {
			t.Fatalf("alloc p2 round=%d: %v", round, err)
		}

		// Advance CommitSeq so seq < currentSeq - keepRecent is immediately eligible.
		cur := d.state.Load()
		nextState := *cur
		nextState.CommitSeq += 4
		d.state.Store(&nextState)

		idx.graveyard.Add(nextState.CommitSeq-3, []uint64{p1})
		d.pruner.Kick()

		doneKick := make(chan struct{})
		go func(seq uint64, pageID uint64) {
			defer close(doneKick)
			idx.graveyard.Add(seq, []uint64{pageID})
			d.pruner.Kick()
		}(nextState.CommitSeq-2, p2)
		<-doneKick

		deadline := time.Now().Add(2 * time.Second)
		for idx.graveyard.Stats().Batches > 0 {
			if time.Now().After(deadline) {
				t.Fatalf("round %d: graveyard stranded %+v", round, idx.graveyard.Stats())
			}
			time.Sleep(time.Millisecond)
		}
	}

	// Verify pruneWorker returns to 0-Hz parked state once graveyard is empty.
	deadline := time.Now().Add(2 * time.Second)
	for {
		d.pruner.mu.Lock()
		running := d.pruner.running
		d.pruner.mu.Unlock()
		if !running {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("expected pruneWorker to park at 0 Hz after draining graveyard")
		}
		time.Sleep(time.Millisecond)
	}
}
