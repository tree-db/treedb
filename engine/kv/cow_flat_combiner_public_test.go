package kv

import (
	"bytes"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func kvStatU64(stats map[string]string, key string) uint64 {
	v, _ := strconv.ParseUint(stats[key], 10, 64)
	return v
}

func TestPublicCOWFlatCombiner_RelaxedConcurrentWithWriteSyncAndCheckpoint(t *testing.T) {
	opts := OptionsFor(ProfileCommandWALRelaxed, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 64 << 20
	opts.ValueLog.PointerThreshold = 1 << 30
	database, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := database.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
	}()

	const (
		relaxedWriters = 32
		iters          = 60
	)
	var (
		wg       sync.WaitGroup
		stopAux  atomic.Bool
		errCh    = make(chan error, relaxedWriters+8)
		doneChan = make(chan struct{})
	)

	// Concurrent WriteSync writers racing against relaxed combiner waves.
	for s := 0; s < 4; s++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			i := 0
			for !stopAux.Load() {
				k := []byte(fmt.Sprintf("sync:%d:%05d", id, i))
				v := []byte(fmt.Sprintf("sv:%d:%05d", id, i))
				bt := database.NewBatch()
				if bt == nil {
					errCh <- ErrClosed
					return
				}
				if err := bt.Set(k, v); err != nil {
					_ = bt.Close()
					errCh <- err
					return
				}
				err := bt.WriteSync()
				_ = bt.Close()
				if err != nil {
					errCh <- err
					return
				}
				i++
			}
		}(s)
	}

	// Concurrent Checkpoint loop acquiring commandWALPublicOperationGate.Lock().
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stopAux.Load() {
			if err := database.Checkpoint(); err != nil {
				errCh <- err
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()

	var (
		groups    uint64
		coalesced uint64
		stats     map[string]string
		attempts  int
	)
	for attempt := 0; attempt < 20; attempt++ {
		attempts = attempt + 1
		var (
			ready sync.WaitGroup
			wwg   sync.WaitGroup
		)
		ready.Add(relaxedWriters)
		start := make(chan struct{})
		for w := 0; w < relaxedWriters; w++ {
			wwg.Add(1)
			go func(id int) {
				defer wwg.Done()
				ready.Done()
				<-start
				for i := 0; i < iters; i++ {
					k := []byte(fmt.Sprintf("rel:%02d:%02d:%04d", attempt, id, i))
					v := []byte(fmt.Sprintf("rv:%02d:%02d:%04d", attempt, id, i))
					bt := database.NewBatch()
					if bt == nil {
						errCh <- ErrClosed
						return
					}
					if err := bt.Set(k, v); err != nil {
						_ = bt.Close()
						errCh <- err
						return
					}
					err := bt.Write()
					_ = bt.Close()
					if err != nil {
						errCh <- err
						return
					}
				}
			}(w)
		}
		ready.Wait()
		close(start)

		waveDone := make(chan struct{})
		go func() {
			wwg.Wait()
			close(waveDone)
		}()
		select {
		case <-waveDone:
		case <-time.After(30 * time.Second):
			stopAux.Store(true)
			t.Fatal("deadlock detected: concurrent relaxed Batch.Write + WriteSync + Checkpoint timed out")
		}
		stats = database.Stats()
		groups = kvStatU64(stats, "treedb.cache.cow.combiner_groups")
		coalesced = kvStatU64(stats, "treedb.cache.cow.combiner_coalesced_commits")
		if groups > 0 && coalesced >= 2 {
			break
		}
	}

	go func() {
		stopAux.Store(true)
		wg.Wait()
		close(doneChan)
	}()

	select {
	case <-doneChan:
	case <-time.After(30 * time.Second):
		t.Fatal("deadlock detected: concurrent relaxed Batch.Write + WriteSync + Checkpoint timed out")
	}
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	t.Logf("public relaxed+sync+checkpoint stats: attempts=%d groups=%d coalesced=%d fallbacks=%s",
		attempts, groups, coalesced, stats["treedb.cache.cow.combiner_fallbacks"])
	if groups == 0 || coalesced < 2 {
		t.Fatalf("expected flat combiner activation: groups=%d coalesced=%d", groups, coalesced)
	}
	for a := 0; a < attempts; a++ {
		for w := 0; w < relaxedWriters; w++ {
			k := []byte(fmt.Sprintf("rel:%02d:%02d:%04d", a, w, iters-1))
			want := []byte(fmt.Sprintf("rv:%02d:%02d:%04d", a, w, iters-1))
			got, err := database.Get(k)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("%s got=%q err=%v want=%q", k, got, err, want)
			}
		}
	}
}

func TestPublicCOWFlatCombiner_UncheckpointedWALReplayOnReopen(t *testing.T) {
	dir := t.TempDir()
	opts := OptionsFor(ProfileCommandWALRelaxed, dir)
	opts.MemtableMode = "cow_btree"
	opts.FlushThreshold = 64 << 20
	opts.ValueLog.PointerThreshold = 1 << 30
	database, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}

	const (
		workers = 32
		iters   = 25
	)
	var (
		groups    uint64
		coalesced uint64
		attempts  int
	)
	for attempt := 0; attempt < 20; attempt++ {
		attempts = attempt + 1
		var (
			ready sync.WaitGroup
			wg    sync.WaitGroup
		)
		ready.Add(workers)
		start := make(chan struct{})
		errCh := make(chan error, workers)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				ready.Done()
				<-start
				for i := 0; i < iters; i++ {
					k := []byte(fmt.Sprintf("uwr:%02d:%02d:%03d", attempt, id, i))
					v := []byte(fmt.Sprintf("val:%02d:%02d:%03d", attempt, id, i))
					bt := database.NewBatch()
					if err := bt.Set(k, v); err != nil {
						_ = bt.Close()
						errCh <- err
						return
					}
					err := bt.Write()
					_ = bt.Close()
					if err != nil {
						errCh <- err
						return
					}
				}
			}(w)
		}
		ready.Wait()
		close(start)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}

		stats := database.Stats()
		groups = kvStatU64(stats, "treedb.cache.cow.combiner_groups")
		coalesced = kvStatU64(stats, "treedb.cache.cow.combiner_coalesced_commits")
		if groups > 0 && coalesced >= 2 {
			break
		}
	}
	t.Logf("uncheckpointed replay stats: attempts=%d groups=%d coalesced=%d", attempts, groups, coalesced)
	if groups == 0 || coalesced < 2 {
		t.Fatalf("expected flat combiner activation: groups=%d coalesced=%d", groups, coalesced)
	}

	// Close WITHOUT calling Checkpoint() first so reopen exercises CommandWAL replay.
	if err := database.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	database2, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer database2.Close()

	for a := 0; a < attempts; a++ {
		for w := 0; w < workers; w++ {
			for i := 0; i < iters; i++ {
				k := []byte(fmt.Sprintf("uwr:%02d:%02d:%03d", a, w, i))
				want := []byte(fmt.Sprintf("val:%02d:%02d:%03d", a, w, i))
				got, err := database2.Get(k)
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("reopen %s got=%q err=%v want=%q", k, got, err, want)
				}
			}
		}
	}
}
